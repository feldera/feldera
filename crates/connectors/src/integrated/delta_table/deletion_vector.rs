//! Deletion-vector (DV) support for the Delta Lake input connector.
//!
//! A deletion vector marks deleted rows by their *physical position within an
//! immutable Parquet file* — not by any key; the file's live rows are the rest.
//! delta-rs applies DVs during snapshot reads, but the follow/cdc path reads
//! each `Add`/`Remove` action's file directly and must apply the action's DV
//! itself. We decode the DV with `delta_kernel`, which owns the on-disk format,
//! and turn it into a Parquet [`RowSelection`] that drops the deleted rows
//! during decode. The deletion is thus fully applied (deleted rows are never
//! emitted), and memory stays bounded to one batch.

use crate::integrated::delta_table::ReadSchema;
use crate::integrated::delta_table::column_mapping::{logical_projection_mask, project_to_logical};
use anyhow::{Result as AnyResult, anyhow};
use arrow::datatypes::{SchemaRef, TimeUnit};
use async_stream::try_stream;
use bytes::Bytes;
use datafusion::catalog::TableProvider;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::common::DataFusionError;
use datafusion::datasource::physical_plan::parquet::Int96Coercer;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::PartitionStream;
use delta_kernel::actions::deletion_vector::{
    DeletionVectorDescriptor as KernelDvDescriptor, DeletionVectorStorageType,
};
use delta_kernel::object_store::{GetOptions, GetRange, ObjectStoreExt};
use delta_kernel::{
    FileMeta, FileSlice, KernelError as DeltaKernelError, KernelResult as DeltaKernelResult,
    StorageHandler,
};
use deltalake::kernel::{DeletionVectorDescriptor, StorageType};
use deltalake::logstore::LogStore;
use deltalake::{DeltaTable, ObjectStore, Path};
use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::{FutureExt, TryFutureExt};
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::async_reader::{
    AsyncFileReader, MetadataSuffixFetch, ParquetRecordBatchStreamBuilder,
};
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use url::Url;

/// Reads a Parquet file out of an object store for [`ParquetRecordBatchStreamBuilder`].
/// parquet 59 deprecates `ParquetObjectReader` and says to implement this trait (arrow-rs #10308).
#[derive(Clone)]
pub(super) struct ObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    path: Path,
    file_size: Option<u64>,
    footer_size_hint: Option<usize>,
}

impl ObjectStoreReader {
    pub(super) fn new(store: Arc<dyn ObjectStore>, path: Path) -> Self {
        Self {
            store,
            path,
            file_size: None,
            footer_size_hint: None,
        }
    }

    /// Read the footer at a known offset rather than with a suffix request.
    pub(super) fn with_file_size(mut self, size: u64) -> Self {
        self.file_size = Some(size);
        self
    }

    /// Fetch this many trailing bytes at once, so one request can cover the whole footer.
    pub(super) fn with_footer_size_hint(mut self, hint: usize) -> Self {
        self.footer_size_hint = Some(hint);
        self
    }
}

fn to_parquet_err(e: delta_kernel::object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(e))
}

impl AsyncFileReader for ObjectStoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.store
            .get_range(&self.path, range)
            .map_err(to_parquet_err)
            .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(to_parquet_err)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let reader = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(self.footer_size_hint);
            let metadata = match self.file_size {
                Some(size) => reader.load_and_finish(self, size).await?,
                None => reader.load_via_suffix_and_finish(self).await?,
            };
            Ok(Arc::new(metadata))
        }
        .boxed()
    }
}

/// Fetch the footer without knowing the file size, via a suffix range request.
impl MetadataSuffixFetch for &mut ObjectStoreReader {
    fn fetch_suffix(&mut self, suffix: usize) -> BoxFuture<'_, ParquetResult<Bytes>> {
        let options = GetOptions {
            range: Some(GetRange::Suffix(suffix as u64)),
            ..Default::default()
        };
        async move {
            let resp = self
                .store
                .get_opts(&self.path, options)
                .await
                .map_err(to_parquet_err)?;
            resp.bytes().await.map_err(to_parquet_err)
        }
        .boxed()
    }
}

/// Convert the delta-rs descriptor into its `delta_kernel` equivalent, which
/// owns the decoding logic. The fields are identical; only the storage-type
/// enum differs.
fn to_kernel_descriptor(dv: &DeletionVectorDescriptor) -> AnyResult<KernelDvDescriptor> {
    Ok(KernelDvDescriptor {
        storage_type: match dv.storage_type {
            StorageType::UuidRelativePath => DeletionVectorStorageType::PersistedRelative,
            StorageType::Inline => DeletionVectorStorageType::Inline,
            StorageType::AbsolutePath => DeletionVectorStorageType::PersistedAbsolute,
            other => anyhow::bail!("unknown deletion vector storage type '{other}'"),
        },
        path_or_inline_dv: dv.path_or_inline_dv.clone(),
        offset: dv.offset,
        size_in_bytes: dv.size_in_bytes,
        cardinality: dv.cardinality,
    })
}

/// A [`StorageHandler`] that answers a repeated read from memory.
///
/// `delta_kernel` reads a whole sidecar object to decode one vector out of it, and a flush
/// packs every vector it writes into one object.  The next flush therefore fetched that one
/// object once per file it touched: O(files) requests and O(files^2) bytes for the same
/// content.  Sharing one of these across a flush's reads makes it one request.
///
/// Reads are cached, so an instance must not outlive the snapshot it reads.  Every other
/// operation passes straight through.
/// What one `read_files` request names: the object, and the byte range if any.
type ReadKey = (Url, Option<(u64, u64)>);

pub(crate) struct CachedReads {
    inner: Arc<dyn StorageHandler>,
    /// Keyed by what `read_files` is asked for, which is the whole object here.
    cache: Mutex<HashMap<ReadKey, Bytes>>,
    /// Bytes held, against [`Self::MAX_CACHED_BYTES`].
    held: AtomicU64,
}

impl CachedReads {
    /// Ceiling on what one instance holds.  A packed object grows with the table's file
    /// count, and caching is an optimization: past this the reads pass through rather than
    /// let a large table turn a flush into a memory spike.
    const MAX_CACHED_BYTES: u64 = 256 * 1024 * 1024;

    pub(crate) fn new(inner: Arc<dyn StorageHandler>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            cache: Mutex::new(HashMap::new()),
            held: AtomicU64::new(0),
        })
    }

    fn key(slice: &FileSlice) -> ReadKey {
        (slice.0.clone(), slice.1.as_ref().map(|r| (r.start, r.end)))
    }
}

impl StorageHandler for CachedReads {
    /// Serves what it has and asks `inner` only for the rest, preserving the requested order.
    fn read_files(
        &self,
        files: Vec<FileSlice>,
    ) -> DeltaKernelResult<Box<dyn Iterator<Item = DeltaKernelResult<Bytes>> + Send>> {
        let mut answers: Vec<Option<Bytes>> = Vec::with_capacity(files.len());
        let mut missing = Vec::new();
        {
            let cache = self.cache.lock().unwrap();
            for slice in &files {
                let hit = cache.get(&Self::key(slice)).cloned();
                if hit.is_none() {
                    missing.push(slice.clone());
                }
                answers.push(hit);
            }
        }

        if !missing.is_empty() {
            let fetched: Vec<Bytes> = self
                .inner
                .read_files(missing.clone())?
                .collect::<DeltaKernelResult<Vec<_>>>()?;
            {
                let mut cache = self.cache.lock().unwrap();
                for (slice, bytes) in missing.iter().zip(&fetched) {
                    // Checked per entry, so one oversized object does not evict what fits.
                    let held = self.held.load(Ordering::Relaxed);
                    if held + bytes.len() as u64 <= Self::MAX_CACHED_BYTES {
                        self.held
                            .store(held + bytes.len() as u64, Ordering::Relaxed);
                        cache.insert(Self::key(slice), bytes.clone());
                    }
                }
            }

            // Back in the order asked for: a miss takes the next fetched answer, and the
            // fetches were made in the order the misses were found.
            let mut fetched = fetched.into_iter();
            for answer in answers.iter_mut() {
                if answer.is_none() {
                    *answer = fetched.next();
                }
            }
        }

        Ok(Box::new(answers.into_iter().map(|bytes| {
            bytes.ok_or_else(|| {
                DeltaKernelError::generic("storage returned fewer files than were requested")
            })
        })))
    }

    fn list_from(
        &self,
        path: &Url,
    ) -> DeltaKernelResult<Box<dyn Iterator<Item = DeltaKernelResult<FileMeta>> + Send>> {
        self.inner.list_from(path)
    }

    fn copy_atomic(&self, src: &Url, dest: &Url) -> DeltaKernelResult<()> {
        self.inner.copy_atomic(src, dest)
    }

    fn put(&self, path: &Url, data: Bytes, overwrite: bool) -> DeltaKernelResult<()> {
        self.inner.put(path, data, overwrite)
    }

    fn head(&self, path: &Url) -> DeltaKernelResult<FileMeta> {
        self.inner.head(path)
    }

    fn delete(&self, path: &Url) -> DeltaKernelResult<()> {
        self.inner.delete(path)
    }
}

/// Decode a deletion vector into the bitmap of deleted row positions.
///
/// `delta_kernel`'s `read` handles all three storage types ("i" inline,
/// "u" relative sidecar, "p" absolute sidecar). It may block on I/O to fetch
/// a sidecar file, so it runs on the blocking pool.
///
/// `storage` reads the sidecar. A caller decoding several vectors should hand the same
/// [`CachedReads`] to each, or they will each fetch the object all of them share.
pub(crate) async fn read_deletion_vector_with(
    dv: &DeletionVectorDescriptor,
    table: &DeltaTable,
    storage: Arc<dyn StorageHandler>,
) -> AnyResult<RoaringTreemap> {
    let log_store = table.log_store();

    // Sidecar paths resolve via `Url::join`, which drops the last path
    // segment unless the base URL ends with '/'.
    let mut table_root = log_store.config().location().clone();
    if !table_root.path().ends_with('/') {
        table_root.set_path(&format!("{}/", table_root.path()));
    }
    let kernel_dv = to_kernel_descriptor(dv)?;
    // Displays as the spec string: "u", "i", or "p".
    let storage_str = dv.storage_type.to_string();
    // An inline DV stores the whole bitmap here; truncate for error messages.
    let path_or_inline = abbreviate(&dv.path_or_inline_dv);

    tokio::task::spawn_blocking(move || kernel_dv.read(storage, &table_root))
        .await
        .map_err(|e| {
            anyhow!(
                "deletion vector decode task failed (storageType='{storage_str}', \
                 pathOrInlineDv='{path_or_inline}'): {e}"
            )
        })?
        .map_err(|e| {
            anyhow!(
                "failed to decode deletion vector (storageType='{storage_str}', \
                 pathOrInlineDv='{path_or_inline}'): {e}"
            )
        })
}

/// Decode one vector, fetching its sidecar afresh.
pub(crate) async fn read_deletion_vector(
    dv: &DeletionVectorDescriptor,
    table: &DeltaTable,
) -> AnyResult<RoaringTreemap> {
    let storage = table.log_store().engine().storage_handler();
    read_deletion_vector_with(dv, table, storage).await
}

/// Shorten `value` to at most 64 characters for use in error messages.
fn abbreviate(value: &str) -> String {
    const MAX_CHARS: usize = 64;
    match value.char_indices().nth(MAX_CHARS) {
        None => value.to_string(),
        Some((cut, _)) => format!("{}…", &value[..cut]),
    }
}

/// One Parquet file to read, and the row positions a [`ReadMode`] picks out of
/// it.
pub(crate) struct MaskedFile {
    pub path: Path,
    /// A `RoaringTreemap` stays compact even for dense sets, and it is dropped
    /// once the file has been streamed, so the footprint is short-lived.
    pub bitmap: RoaringTreemap,
}

/// Build a [`TableProvider`] over `files`, reading from each the rows `mode`
/// picks out of its bitmap (see [`ReadMode`]).
///
/// A bitmap indexes rows by physical position, so each file is read in order
/// through a [`StreamingTable`] (a `ListingTable` could split and reorder it).
/// Row selection happens inside the Parquet decoder, so a file costs one batch
/// of memory while it streams.
///
/// The files are dealt into at most `max_partitions` partitions, and a partition
/// opens its files one after another. That is what bounds the memory: a Parquet
/// reader's own state is per column per open file and no batch size reaches it,
/// so N files read at once cost N times that state. DataFusion drives every
/// partition of a plan concurrently, so partitions are the only lever, and one
/// provider over N files replaces the N single-file providers this used to be
/// unioned from, whose count nothing bounded.
///
/// `logical_schema` is the table's Arrow schema, restricted by the caller to the
/// columns it wants read. Batches are projected to it by field id, falling back
/// to name (missing columns become NULL), and it doubles as the Parquet
/// projection: columns it does not ask for are never decoded. The caller must
/// restrict it itself, because [`StreamingTable`] does not push projections
/// down.
pub(crate) async fn filtered_parquet_table(
    store: Arc<dyn ObjectStore>,
    files: Vec<MaskedFile>,
    logical_schema: ReadSchema,
    mode: ReadMode,
    max_partitions: usize,
) -> AnyResult<Arc<dyn TableProvider>> {
    let schema = Arc::clone(logical_schema.schema());
    let partitions: Vec<Arc<dyn PartitionStream>> = deal(files, max_partitions)
        .into_iter()
        .map(|files| {
            Arc::new(MaskedParquetPartition {
                store: Arc::clone(&store),
                files: Arc::new(files),
                schema: logical_schema.clone(),
                mode,
            }) as Arc<dyn PartitionStream>
        })
        .collect();
    let provider = StreamingTable::try_new(schema, partitions)
        .map_err(|e| anyhow!("failed to build DV-filtered streaming table: {e}"))?;
    Ok(Arc::new(provider))
}

/// Deal `files` round-robin into at most `max_partitions` non-empty groups.
///
/// Round-robin rather than contiguous chunks so that a commit whose files vary
/// in size spreads the large ones across partitions instead of loading one with
/// all of them. An empty input yields one empty group, because a
/// [`StreamingTable`] needs a partition to report the schema from.
fn deal<T>(files: Vec<T>, max_partitions: usize) -> Vec<Vec<T>> {
    let groups = max_partitions.clamp(1, files.len().max(1));
    let mut dealt: Vec<Vec<T>> = (0..groups).map(|_| Vec::new()).collect();
    for (index, file) in files.into_iter().enumerate() {
        dealt[index % groups].push(file);
    }
    dealt
}

/// Which rows [`filtered_parquet_table`] reads, relative to its `bitmap`.
#[derive(Clone, Copy)]
pub(crate) enum ReadMode {
    /// Read only the rows in the bitmap: a deletion-vector delta (the rows a
    /// same-path rewrite masked or un-masked).
    InBitmap,
    /// Read the rows not in the bitmap: apply a deletion vector, so the file's
    /// live rows come through.
    NotInBitmap,
}

impl ReadMode {
    /// Does the read keep the bitmap rows (rather than the rest)?
    fn reads_bitmap_rows(self) -> bool {
        matches!(self, ReadMode::InBitmap)
    }
}

/// [`PartitionStream`] that opens its files one at a time, keeping or dropping
/// the rows each one's bitmap flags (per `mode`) as batches flow through.
///
/// One file is open at a time, so the partition's cost is one Parquet reader
/// whatever it was given.
struct MaskedParquetPartition {
    store: Arc<dyn ObjectStore>,
    files: Arc<Vec<MaskedFile>>,
    /// The Delta logical schema; may differ from a file's own schema under
    /// schema evolution.
    schema: ReadSchema,
    /// Which rows to read, relative to each file's bitmap.
    mode: ReadMode,
}

impl fmt::Debug for MaskedParquetPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MaskedParquetPartition")
            .field("files", &self.files.len())
            .field(
                "bitmap_rows",
                &self.files.iter().map(|f| f.bitmap.len()).sum::<u64>(),
            )
            .finish()
    }
}

/// Append a [`RowSelector`] for `count` rows to `selectors`, selecting or
/// skipping them per `select`, merging into the previous selector when it is
/// the same kind. A zero-length selector is a no-op. `select`/skip is parquet's
/// [`RowSelector`] vocabulary, one level below [`ReadMode`].
fn push_selector(selectors: &mut Vec<RowSelector>, select: bool, count: u64) {
    if count == 0 {
        return;
    }
    let count = count as usize;
    match selectors.last_mut() {
        Some(last) if last.skip != select => last.row_count += count,
        _ if select => selectors.push(RowSelector::select(count)),
        _ => selectors.push(RowSelector::skip(count)),
    }
}

/// Build the [`RowSelection`] over `0..total_rows` that `mode` implies for
/// `bitmap`. Positions past `total_rows` are ignored.
///
/// The result holds one selector per run of like rows, so it is O(runs): small
/// when the bitmap is clustered, O(bitmap) only when bitmap rows alternate with
/// the rest. It is built per file, consumed to start the Parquet stream, then
/// dropped.
fn bitmap_to_selection(bitmap: &RoaringTreemap, total_rows: u64, mode: ReadMode) -> RowSelection {
    // A bitmap row is selected exactly when `mode` reads bitmap rows; the gaps
    // between them are selected in the other case.
    let select_bitmap_rows = mode.reads_bitmap_rows();
    let mut selectors: Vec<RowSelector> = Vec::new();
    let mut cursor: u64 = 0;
    for pos in bitmap.iter().take_while(|&pos| pos < total_rows) {
        push_selector(&mut selectors, !select_bitmap_rows, pos - cursor); // gap before this row
        push_selector(&mut selectors, select_bitmap_rows, 1); // the bitmap row itself
        cursor = pos + 1;
    }
    push_selector(&mut selectors, !select_bitmap_rows, total_rows - cursor); // trailing gap
    RowSelection::from(selectors)
}

/// `PartitionStream` is DataFusion's lazy single-partition row source;
/// `StreamingTable` drives one per partition, calling `execute` to start the
/// batch stream. Ours opens the Parquet file and masks deleted rows on the fly.
impl PartitionStream for MaskedParquetPartition {
    fn schema(&self) -> &SchemaRef {
        self.schema.schema()
    }

    fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let store = Arc::clone(&self.store);
        let files = Arc::clone(&self.files);
        let logical_schema = Arc::clone(self.schema.schema());
        let mode = self.mode;

        let stream = try_stream! {
            // Sequentially: only one file's reader is alive at a time, which is
            // what keeps a partition's memory independent of how many files it
            // was given.
            for file in files.iter() {
                let path = &file.path;
                let probe = ParquetRecordBatchStreamBuilder::new(
                        ObjectStoreReader::new(Arc::clone(&store), path.clone()))
                    .await
                    .map_err(|e| DataFusionError::External(
                        format!("failed to open Parquet file '{path}': {e}").into()))?;
                // INT96 as microseconds, like `delta_parquet_format`; nanoseconds wrap 9999-12-31 to 1816.
                let file_schema = Int96Coercer::new(
                        probe.parquet_schema(), probe.schema(), &TimeUnit::Microsecond)
                    .coerce()
                    .unwrap_or_else(|| probe.schema().as_ref().clone());
                // Decode string and binary columns straight into view arrays, the
                // same types `physical_read_schema` declares. Without this the
                // decoder builds 32-bit-offset arrays, which cap one batch at 2 GiB
                // per column, and `project_to_logical` then pays to cast them.
                // Rebuilding the reader metadata reuses the footer read above.
                let metadata = ArrowReaderMetadata::try_new(
                        Arc::clone(probe.metadata()),
                        ArrowReaderOptions::new()
                            .with_schema(Arc::clone(ReadSchema::new(&file_schema).schema())))
                    .map_err(|e| DataFusionError::External(
                        format!("failed to read Parquet file '{path}' as view types: {e}").into()))?;
                // `num_rows()` is `i64` because Parquet's metadata is signed
                // throughout; it is non-negative for any file whose footer parsed
                // (which it did, just above).
                let total_rows = metadata.metadata().file_metadata().num_rows() as u64;
                let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(
                    ObjectStoreReader::new(Arc::clone(&store), path.clone()),
                    metadata,
                );
                // Decode only the columns the logical schema names.
                let mask = logical_projection_mask(&builder, &logical_schema);
                // Pick rows inside the decoder: skip the flagged rows (apply a DV) or
                // keep only them (read a DV delta).
                let selection = bitmap_to_selection(&file.bitmap, total_rows, mode);
                let mut parquet_stream = builder
                    .with_projection(mask)
                    .with_row_selection(selection)
                    .build()
                    .map_err(|e| DataFusionError::External(
                        format!("failed to build Parquet stream for '{path}': {e}").into()))?;

                while let Some(batch) = parquet_stream.next().await {
                    let batch = batch.map_err(|e| DataFusionError::External(
                        format!("error reading Parquet file '{path}': {e}").into()))?;
                    if batch.num_rows() > 0 {
                        yield project_to_logical(&batch, &logical_schema, path.as_ref())?;
                    }
                }
            }
        };

        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(self.schema.schema()),
            stream,
        ))
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::integrated::delta_table::column_mapping::with_id;
    use arrow::array::{Array, Int32Array, Int64Array, StringArray, StringViewArray};
    use arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use arrow::record_batch::RecordBatch;
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::prelude::SessionContext;
    use deltalake::{DeltaTableBuilder, ensure_table_uri};
    use parquet::basic::{Compression, Encoding};
    use parquet::column::page::{CompressedPage, Page, PageWriteSpec, PageWriter};
    use parquet::column::writer::{get_column_writer, get_typed_column_writer_mut};
    use parquet::data_type::Int64Type;
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
    use parquet::schema::parser::parse_message_type;
    use proptest::prelude::*;
    use tempfile::TempDir;

    /// Expand a [`RowSelection`] into the row positions it selects.
    fn selected_rows(selection: &RowSelection) -> Vec<u64> {
        let mut rows = Vec::new();
        let mut pos: u64 = 0;
        for selector in selection.iter() {
            if !selector.skip {
                rows.extend(pos..pos + selector.row_count as u64);
            }
            pos += selector.row_count as u64;
        }
        rows
    }

    /// Rows in `0..total_rows` that are not in `deleted`.
    fn expected_rows(deleted: &[u64], total_rows: u64) -> Vec<u64> {
        (0..total_rows)
            .filter(|row| !deleted.contains(row))
            .collect()
    }

    fn check(deleted: &[u64], total_rows: u64) {
        let bitmap = RoaringTreemap::from_iter(deleted.iter().copied());
        let selection = bitmap_to_selection(&bitmap, total_rows, ReadMode::NotInBitmap);
        assert_eq!(
            selected_rows(&selection),
            expected_rows(deleted, total_rows)
        );
    }

    #[test]
    fn empty_bitmap_selects_everything() {
        check(&[], 0);
        check(&[], 10);
    }

    #[test]
    fn leading_and_trailing_deletes() {
        check(&[0], 5);
        check(&[4], 5);
        check(&[0, 4], 5);
    }

    #[test]
    fn contiguous_run_merges_into_one_skip() {
        check(&[2, 3, 4], 10);
        let bitmap = RoaringTreemap::from_iter([2u64, 3, 4]);
        let selection = bitmap_to_selection(&bitmap, 10, ReadMode::NotInBitmap);
        // select(2), skip(3), select(5)
        assert_eq!(selection.iter().count(), 3);
    }

    #[test]
    fn all_rows_deleted_selects_nothing() {
        check(&[0, 1, 2], 3);
    }

    #[test]
    fn positions_past_eof_are_ignored() {
        check(&[1, 7, 100], 5);
        check(&[5], 5);
    }

    proptest! {
        /// The selection must pick exactly the complement of the bitmap.
        #[test]
        fn selection_is_complement_of_bitmap(
            deleted in proptest::collection::btree_set(0u64..200, 0..50),
            total_rows in 0u64..200,
        ) {
            let deleted: Vec<u64> = deleted.into_iter().collect();
            check(&deleted, total_rows);
        }
    }

    /// Rows in `0..total_rows` that *are* in `kept`.
    fn expected_kept_rows(kept: &[u64], total_rows: u64) -> Vec<u64> {
        (0..total_rows).filter(|row| kept.contains(row)).collect()
    }

    fn check_keep(kept: &[u64], total_rows: u64) {
        let bitmap = RoaringTreemap::from_iter(kept.iter().copied());
        let selection = bitmap_to_selection(&bitmap, total_rows, ReadMode::InBitmap);
        assert_eq!(
            selected_rows(&selection),
            expected_kept_rows(kept, total_rows)
        );
    }

    #[test]
    fn keep_selection_edge_cases() {
        check_keep(&[], 0);
        check_keep(&[], 10); // keep nothing
        check_keep(&[0], 5); // leading
        check_keep(&[4], 5); // trailing
        check_keep(&[1, 2, 3], 10); // contiguous run
        check_keep(&[0, 1, 2], 3); // keep everything
        check_keep(&[1, 7, 100], 5); // positions past EOF ignored
    }

    proptest! {
        /// The keep-selection picks exactly the bitmap, and is the complement of
        /// the skip-selection over the same bitmap.
        #[test]
        fn keep_selection_is_the_bitmap(
            kept in proptest::collection::btree_set(0u64..200, 0..50),
            total_rows in 0u64..200,
        ) {
            let kept: Vec<u64> = kept.into_iter().collect();
            check_keep(&kept, total_rows);

            let bitmap = RoaringTreemap::from_iter(kept.iter().copied());
            let keep = selected_rows(&bitmap_to_selection(&bitmap, total_rows, ReadMode::InBitmap));
            let skip = selected_rows(&bitmap_to_selection(&bitmap, total_rows, ReadMode::NotInBitmap));
            let mut union: Vec<u64> = keep.iter().chain(skip.iter()).copied().collect();
            union.sort_unstable();
            prop_assert!(keep.iter().all(|r| !skip.contains(r)));
            prop_assert_eq!(union, (0..total_rows).collect::<Vec<_>>());
        }
    }

    /// Every delta-rs storage type maps to its `delta_kernel` counterpart and
    /// the remaining descriptor fields are copied verbatim. The decode itself
    /// is `delta_kernel`'s, but this conversion is ours, so it is tested here:
    /// the `"i"`/`"p"` arms are otherwise never hit by the Spark fixtures,
    /// which only produce `"u"`.
    #[test]
    fn to_kernel_descriptor_maps_all_storage_types() {
        use deltalake::kernel::{DeletionVectorDescriptor, StorageType};

        let cases = [
            (
                StorageType::UuidRelativePath,
                DeletionVectorStorageType::PersistedRelative,
            ),
            (StorageType::Inline, DeletionVectorStorageType::Inline),
            (
                StorageType::AbsolutePath,
                DeletionVectorStorageType::PersistedAbsolute,
            ),
        ];

        for (storage_type, expected) in cases {
            let dv = DeletionVectorDescriptor {
                storage_type,
                path_or_inline_dv: "vBn[lQ{`".to_string(),
                offset: Some(1),
                size_in_bytes: 34,
                cardinality: 2,
            };
            let kernel = to_kernel_descriptor(&dv).unwrap();

            assert_eq!(kernel.storage_type, expected);
            assert_eq!(kernel.path_or_inline_dv, dv.path_or_inline_dv);
            assert_eq!(kernel.offset, dv.offset);
            assert_eq!(kernel.size_in_bytes, dv.size_in_bytes);
            assert_eq!(kernel.cardinality, dv.cardinality);
        }
    }

    // DV *decoding* is `delta_kernel`'s code and is tested upstream for all
    // three storage types ("u"/"i"/"p"), so there are no decode tests here;
    // [`read_deletion_vector`] adds only descriptor conversion and URL fixup,
    // which the Spark-driven Python e2e tests exercise. What follows tests
    // the masked Parquet reader, which is entirely ours.

    /// A `DeltaTable` rooted at `dir`, built without loading a log: the test
    /// needs only the table's local object store, so the directory does not
    /// have to hold a Delta table at all.
    fn unloaded_table(dir: &std::path::Path) -> DeltaTable {
        DeltaTableBuilder::from_url(ensure_table_uri(dir.to_str().unwrap()).unwrap())
            .unwrap()
            .build()
            .unwrap()
    }

    /// The files are spread over at most `max_partitions` groups, and every
    /// file lands in exactly one. The cap is the point: a plan runs all its
    /// partitions at once, so it is the number of Parquet readers open
    /// together.
    #[test]
    fn dealing_caps_the_groups_and_keeps_every_file() {
        for (files, max_partitions, groups) in [
            (212, 8, 8),
            (212, 1, 1),
            (3, 8, 3),
            (1, 8, 1),
            // A caller that asks for none still gets one, since a partition is
            // what reports the schema.
            (5, 0, 1),
        ] {
            let dealt = deal((0..files).collect::<Vec<_>>(), max_partitions);
            assert_eq!(dealt.len(), groups, "{files} files over {max_partitions}");
            assert!(
                dealt.iter().all(|group| !group.is_empty()),
                "no group may be empty; got {dealt:?}"
            );
            let mut seen: Vec<usize> = dealt.into_iter().flatten().collect();
            seen.sort();
            assert_eq!(
                seen,
                (0..files).collect::<Vec<_>>(),
                "every file must be read exactly once"
            );
        }
    }

    /// An empty read still produces a partition, because a `StreamingTable`
    /// takes its schema from one.
    #[test]
    fn dealing_nothing_yields_one_empty_group() {
        assert_eq!(deal(Vec::<usize>::new(), 8), vec![Vec::<usize>::new()]);
    }

    /// Round-robin, so a commit whose files vary in size spreads the large ones
    /// rather than loading one partition with all of them.
    #[test]
    fn dealing_is_round_robin() {
        assert_eq!(
            deal((0..7).collect::<Vec<_>>(), 3),
            vec![vec![0, 3, 6], vec![1, 4], vec![2, 5]]
        );
    }

    /// Many files through one provider: the partitions are capped, each file's
    /// bitmap still applies to that file alone, and every kept row comes back.
    ///
    /// The cap is what bounds memory, since a plan drives all its partitions
    /// concurrently and a Parquet reader's per-column state is per open file.
    #[tokio::test]
    async fn many_files_read_through_one_capped_provider() {
        const FILES: usize = 7;
        const ROWS_PER_FILE: i64 = 10;
        const MAX_PARTITIONS: usize = 2;
        let dir = TempDir::new().unwrap();

        let file_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let mut files = Vec::new();
        for file in 0..FILES {
            let first = file as i64 * ROWS_PER_FILE;
            let batch = RecordBatch::try_new(
                Arc::clone(&file_schema),
                vec![Arc::new(Int64Array::from_iter_values(
                    first..first + ROWS_PER_FILE,
                ))],
            )
            .unwrap();
            let name = format!("part-{file}.parquet");
            let handle = std::fs::File::create(dir.path().join(&name)).unwrap();
            let mut writer =
                parquet::arrow::ArrowWriter::try_new(handle, Arc::clone(&file_schema), None)
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            // Drop the first row of every file, so a bitmap that leaked to
            // another file would show up as a wrong row count.
            files.push(MaskedFile {
                path: Path::from(name),
                bitmap: RoaringTreemap::from_iter([0u64]),
            });
        }

        let declared = ReadSchema::new(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            files,
            declared,
            ReadMode::NotInBitmap,
            MAX_PARTITIONS,
        )
        .await
        .unwrap();

        assert_eq!(
            provider
                .scan(&SessionContext::new().state(), None, &[], None)
                .await
                .unwrap()
                .output_partitioning()
                .partition_count(),
            MAX_PARTITIONS,
            "{FILES} files must read through at most {MAX_PARTITIONS} readers"
        );

        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut got: Vec<i64> = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            got.extend(ids.iter().map(|v| v.unwrap()));
        }
        got.sort();
        let expected: Vec<i64> = (0..FILES as i64)
            .flat_map(|file| {
                let first = file * ROWS_PER_FILE;
                first + 1..first + ROWS_PER_FILE
            })
            .collect();
        assert_eq!(
            got, expected,
            "every file must lose exactly its own first row"
        );
    }

    /// Spark's INT96 9999-12-31 reads as in the snapshot and the listing read, not wrapped to 1816.
    #[tokio::test]
    async fn int96_past_2262_reads_in_microseconds() {
        let dir = TempDir::new().unwrap();
        // From delta-rs crates/test/tests/data/table_with_edge_timestamps (Spark, INT96).
        std::fs::copy(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/testdata/spark_int96_9999_12_31.parquet"
            ),
            dir.path().join("part-0.parquet"),
        )
        .unwrap();
        let ts = ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
        let declared = ReadSchema::new(&ArrowSchema::new(vec![ArrowField::new(
            "BIG_DATE", ts, true,
        )]));
        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            vec![MaskedFile {
                path: Path::from("part-0.parquet"),
                bitmap: RoaringTreemap::new(),
            }],
            declared,
            ReadMode::NotInBitmap,
            1,
        )
        .await
        .unwrap();
        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();

        let big_date = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .unwrap()
            .value(0);
        let expected = feldera_datetime::Date::new(9999, 12, 31)
            .unwrap()
            .midnight()
            .epoch_micros();
        assert_eq!(big_date, expected);
    }

    /// One change data file read whole through the object store using [`filtered_parquet_table`]:
    /// every row comes back, `_change_type` survives alongside the table's own columns, and
    /// `__is_cdc`, which the declared schema leaves out, is dropped.
    ///
    /// This is the route a `uc://` change feed read takes. The bitmap is empty because a
    /// change data file carries no deletion vector.
    /// `__is_cdc` is a column Delta Spark writes and the table schema does not
    /// declare.
    #[tokio::test]
    async fn change_data_file_reads_whole_through_object_store() {
        let dir = TempDir::new().unwrap();

        // As Delta Spark writes it: table columns, then the two it adds.
        let file_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("name", ArrowDataType::Utf8, false),
            ArrowField::new("_change_type", ArrowDataType::Utf8, false),
            ArrowField::new("__is_cdc", ArrowDataType::Boolean, false),
        ]));
        let change_types = ["update_preimage", "update_postimage", "delete", "insert"];
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from_iter_values(0..4i64)),
                Arc::new(StringArray::from_iter_values(
                    (0..4).map(|i| format!("row_{i}")),
                )),
                Arc::new(StringArray::from_iter_values(change_types)),
                Arc::new(arrow::array::BooleanArray::from(vec![true; 4])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join("cdc.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, file_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // What `change_data_read_schema` builds: the table's columns plus
        // `_change_type`, and nothing else.
        let declared = ReadSchema::new(&ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("name", ArrowDataType::Utf8, false),
            ArrowField::new("_change_type", ArrowDataType::Utf8, true),
        ]));

        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            vec![MaskedFile {
                path: Path::from("cdc.parquet"),
                bitmap: RoaringTreemap::new(),
            }],
            declared.clone(),
            ReadMode::NotInBitmap,
            1,
        )
        .await
        .unwrap();
        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut got: Vec<(i64, String)> = Vec::new();
        for batch in &batches {
            assert_eq!(
                batch.schema().as_ref(),
                declared.schema().as_ref(),
                "`__is_cdc` must be pruned: the declared schema drives the read"
            );
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let kinds = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            for row in 0..batch.num_rows() {
                got.push((ids.value(row), kinds.value(row).to_string()));
            }
        }
        got.sort();

        let expected: Vec<(i64, String)> = change_types
            .iter()
            .enumerate()
            .map(|(i, kind)| (i as i64, (*kind).to_string()))
            .collect();
        assert_eq!(
            got, expected,
            "an empty bitmap must read every row, with its change type intact"
        );
    }

    /// End-to-end check of [`filtered_parquet_table`] with [`ReadMode::NotInBitmap`]
    /// against a real Parquet file: DV-flagged rows are skipped inside the
    /// decoder, and the logical schema drives the read. A file column it omits is
    /// pruned, a column it widens is cast (`Int32` to `Int64`), and a column the
    /// file lacks comes back NULL (schema evolution).
    #[tokio::test]
    async fn masked_reader_applies_dv_and_logical_schema() {
        const TOTAL_ROWS: usize = 200;
        let dir = TempDir::new().unwrap();

        // File schema: `id` (narrower than the logical type) plus a `payload`
        // column the logical schema omits.
        let file_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("payload", ArrowDataType::Utf8, false),
        ]));
        let ids = Int32Array::from_iter_values(0..TOTAL_ROWS as i32);
        let payloads = StringArray::from_iter_values((0..TOTAL_ROWS).map(|i| format!("row_{i}")));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![Arc::new(ids), Arc::new(payloads)],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join("data.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, file_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let logical = ReadSchema::new(&ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, true),
            ArrowField::new("added_later", ArrowDataType::Utf8, true),
        ]));
        let deleted = RoaringTreemap::from_iter((0..TOTAL_ROWS as u64).filter(|i| i % 2 == 0));

        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            vec![MaskedFile {
                path: Path::from("data.parquet"),
                bitmap: deleted,
            }],
            logical.clone(),
            ReadMode::NotInBitmap,
            1,
        )
        .await
        .unwrap();
        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut got: Vec<i64> = Vec::new();
        for batch in &batches {
            assert_eq!(
                batch.schema().as_ref(),
                logical.schema().as_ref(),
                "batch schema must equal the declared logical schema"
            );
            let id = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            got.extend(id.iter().map(|v| v.unwrap()));
            assert_eq!(
                batch.column(1).null_count(),
                batch.num_rows(),
                "the column absent from the file must be all NULL"
            );
        }
        got.sort();
        let expected: Vec<i64> = (0..TOTAL_ROWS as i64).filter(|i| i % 2 != 0).collect();
        assert_eq!(got, expected, "masked rows mismatch");
    }

    /// A deletion vector and `columnMapping.mode = 'id'` meet on the same file:
    /// the bitmap picks the rows, the field ids pick the columns.
    #[tokio::test]
    async fn masked_reader_matches_columns_by_field_id() {
        let dir = TempDir::new().unwrap();

        // As a Uniform file has them: logical names, Parquet field ids.
        let file_schema = Arc::new(ArrowSchema::new(vec![
            with_id(
                ArrowField::new("id", ArrowDataType::Int64, false),
                "PARQUET:field_id",
                "7",
            ),
            with_id(
                ArrowField::new("label", ArrowDataType::Utf8, false),
                "PARQUET:field_id",
                "8",
            ),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d"])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join("data.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, file_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // As the log has them: physical names, column mapping ids, and the
        // columns in the opposite order.
        let logical = ReadSchema::new(&ArrowSchema::new(vec![
            with_id(
                ArrowField::new("col-8", ArrowDataType::Utf8, true),
                "delta.columnMapping.id",
                "8",
            ),
            with_id(
                ArrowField::new("col-7", ArrowDataType::Int64, true),
                "delta.columnMapping.id",
                "7",
            ),
        ]));

        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            vec![MaskedFile {
                path: Path::from("data.parquet"),
                bitmap: RoaringTreemap::from_iter([0u64, 2]),
            }],
            logical.clone(),
            ReadMode::NotInBitmap,
            1,
        )
        .await
        .unwrap();
        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows: Vec<(String, i64)> = Vec::new();
        for batch in &batches {
            assert_eq!(batch.schema().as_ref(), logical.schema().as_ref());
            let labels = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            rows.extend((0..batch.num_rows()).map(|i| (labels.value(i).to_string(), ids.value(i))));
        }
        assert_eq!(
            rows,
            vec![("b".to_string(), 1), ("d".to_string(), 3)],
            "the deleted rows must be gone and each column read under its own id"
        );
    }

    /// End-to-end check of [`filtered_parquet_table`] with [`ReadMode::InBitmap`]:
    /// the inverse of the masked reader. Given a bitmap of row positions (a
    /// deletion-vector delta), it reads *only* those rows and applies the logical
    /// schema, so a K-row change costs K rows. Uses the same file/schema shape as
    /// the masked-reader test.
    #[tokio::test]
    async fn selected_reader_reads_only_the_bitmap_rows() {
        const TOTAL_ROWS: usize = 200;
        let dir = TempDir::new().unwrap();

        let file_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("payload", ArrowDataType::Utf8, false),
        ]));
        let ids = Int32Array::from_iter_values(0..TOTAL_ROWS as i32);
        let payloads = StringArray::from_iter_values((0..TOTAL_ROWS).map(|i| format!("row_{i}")));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![Arc::new(ids), Arc::new(payloads)],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join("data.parquet")).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, file_schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let logical = ReadSchema::new(&ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, true),
            ArrowField::new("added_later", ArrowDataType::Utf8, true),
        ]));
        // A sparse, clustered set spanning both ends, so runs and gaps are exercised.
        let wanted: Vec<u64> = [0u64, 1, 2, 50, 51, 199].into_iter().collect();
        let selected = RoaringTreemap::from_iter(wanted.iter().copied());

        let store = unloaded_table(dir.path()).log_store().object_store();
        let provider = filtered_parquet_table(
            store,
            vec![MaskedFile {
                path: Path::from("data.parquet"),
                bitmap: selected,
            }],
            logical.clone(),
            ReadMode::InBitmap,
            1,
        )
        .await
        .unwrap();
        let batches = SessionContext::new()
            .read_table(provider)
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut got: Vec<i64> = Vec::new();
        for batch in &batches {
            assert_eq!(batch.schema().as_ref(), logical.schema().as_ref());
            let id = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            got.extend(id.iter().map(|v| v.unwrap()));
            assert_eq!(
                batch.column(1).null_count(),
                batch.num_rows(),
                "the column absent from the file must be all NULL"
            );
        }
        got.sort();
        let expected: Vec<i64> = wanted.iter().map(|&r| r as i64).collect();
        assert_eq!(got, expected, "must read exactly the bitmap rows");
    }

    /// One `INT64` column, `id`, holding `0..312` in a single
    /// `DELTA_BINARY_PACKED` page whose miniblocks hold 256 values each. The
    /// values ascend by one, so every miniblock is packed at bit width 0.
    /// Databricks Photon wrote the file for a table created with
    /// `TBLPROPERTIES ('delta.parquet.format.version' = '2.12.0')`. The
    /// `parquet` crate's own writer puts at most 64 values in a miniblock, so
    /// the file is checked in.
    const WIDE_MINIBLOCK_PARQUET: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/testdata/photon_256_value_miniblocks.parquet"
    ));

    /// Reads `file` in `dir` through [`filtered_parquet_table`] with a bitmap
    /// of `bitmap_rows`, once in each [`ReadMode`], and checks that each read
    /// returns the values of exactly the rows it should.
    ///
    /// # Arguments
    ///
    /// * `dir` - the directory that holds `file`.
    /// * `file` - a Parquet file with one required `INT64` column, `id`, in
    ///   256-value `DELTA_BINARY_PACKED` miniblocks.
    /// * `total_rows` - the number of rows in `file`.
    /// * `bitmap_rows` - the rows in the bitmap. The runs of rows in and out of
    ///   it must average 32 rows or more: with shorter runs, parquet's default
    ///   `RowSelectionPolicy` decodes the unselected rows between selected ones
    ///   and filters them out instead of skipping them.
    /// * `value` - the `id` that `file` holds in a given row.
    async fn check_masked_reads(
        dir: &std::path::Path,
        file: &str,
        total_rows: i64,
        bitmap_rows: &[i64],
        value: impl Fn(i64) -> i64,
    ) {
        let other_rows: Vec<i64> = (0..total_rows)
            .filter(|row| !bitmap_rows.contains(row))
            .collect();
        let declared = ReadSchema::new(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let store = unloaded_table(dir).log_store().object_store();

        for (read, mode, rows) in [
            ("the other rows", ReadMode::NotInBitmap, &other_rows[..]),
            ("the bitmap rows", ReadMode::InBitmap, bitmap_rows),
        ] {
            let provider = filtered_parquet_table(
                Arc::clone(&store),
                vec![MaskedFile {
                    path: Path::from(file),
                    bitmap: RoaringTreemap::from_iter(bitmap_rows.iter().map(|&row| row as u64)),
                }],
                declared.clone(),
                mode,
                1,
            )
            .await
            .unwrap();
            let batches = SessionContext::new()
                .read_table(provider)
                .unwrap()
                .collect()
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "failed to read {read} of {file}, whose miniblocks hold 256 values; \
                         parquet 58.3 to 59.3.1 cannot skip rows inside them, so check \
                         that Cargo.lock has parquet 59.3.2 or later: {e}"
                    )
                });

            let mut got: Vec<i64> = Vec::new();
            for batch in &batches {
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                got.extend(ids.values().iter().copied());
            }
            got.sort();
            let expected: Vec<i64> = rows.iter().map(|&row| value(row)).collect();
            assert_eq!(got, expected, "wrong values when reading {read} of {file}");
        }
    }

    /// [`filtered_parquet_table`] skips rows inside the 256-value miniblocks of
    /// [`WIDE_MINIBLOCK_PARQUET`], both to apply a deletion vector and to read a
    /// deletion-vector delta. parquet 58.3 to 59.3.1 fail these reads with
    /// "cannot skip miniblock of size 256".
    #[tokio::test]
    async fn masked_reader_skips_rows_inside_wide_miniblocks() {
        const TOTAL_ROWS: i64 = 312;
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("photon.parquet"), WIDE_MINIBLOCK_PARQUET).unwrap();

        // Row 0 is the page's first value, and the first miniblock holds rows
        // 1 to 256. The runs start the file, sit inside the first miniblock,
        // cross into the second, and end the file.
        let bitmap_rows: Vec<i64> = [0..1, 10..20, 250..260, 311..312]
            .into_iter()
            .flatten()
            .collect();
        check_masked_reads(
            dir.path(),
            "photon.parquet",
            TOTAL_ROWS,
            &bitmap_rows,
            |row| row,
        )
        .await;
    }

    /// The number of values in each block of the pages that
    /// [`encode_wide_miniblocks`] writes.
    const VALUES_PER_BLOCK: usize = 1024;

    /// The number of miniblocks in each block of those pages.
    const MINIBLOCKS_PER_BLOCK: usize = 4;

    /// 256 values, wider than the 64 that the `parquet` crate's writer uses.
    const VALUES_PER_MINIBLOCK: usize = VALUES_PER_BLOCK / MINIBLOCKS_PER_BLOCK;

    /// Appends `value` to `out` as ULEB128.
    fn put_uleb128(mut value: u64, out: &mut Vec<u8>) {
        while value >= 0x80 {
            out.push(value as u8 | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    /// Appends `value` to `out` as zigzag-encoded ULEB128.
    fn put_zigzag(value: i64, out: &mut Vec<u8>) {
        put_uleb128(((value << 1) ^ (value >> 63)) as u64, out);
    }

    /// Encodes `values` as the data of a `DELTA_BINARY_PACKED` page whose blocks
    /// hold [`VALUES_PER_BLOCK`] values in [`MINIBLOCKS_PER_BLOCK`] miniblocks.
    ///
    /// Each miniblock is packed at the smallest bit width that holds all its
    /// deltas less the block's minimum delta. The last miniblock is padded with
    /// zeros.
    ///
    /// # Arguments
    ///
    /// * `values` - the values to encode.
    ///
    /// # Returns
    ///
    /// The page's data.
    fn encode_wide_miniblocks(values: &[i64]) -> Vec<u8> {
        let mut out = Vec::new();
        put_uleb128(VALUES_PER_BLOCK as u64, &mut out);
        put_uleb128(MINIBLOCKS_PER_BLOCK as u64, &mut out);
        put_uleb128(values.len() as u64, &mut out);
        put_zigzag(values.first().copied().unwrap_or_default(), &mut out);

        let deltas: Vec<i64> = values
            .windows(2)
            .map(|pair| pair[1].wrapping_sub(pair[0]))
            .collect();
        for block in deltas.chunks(VALUES_PER_BLOCK) {
            let min_delta = *block.iter().min().unwrap();
            put_zigzag(min_delta, &mut out);
            let miniblocks: Vec<Vec<u64>> = block
                .chunks(VALUES_PER_MINIBLOCK)
                .map(|deltas| {
                    deltas
                        .iter()
                        .map(|delta| delta.wrapping_sub(min_delta) as u64)
                        .collect()
                })
                .collect();
            // A block lists a width for every miniblock, even one it does not
            // need, but stores no data for such a miniblock.
            let widths: Vec<u32> = (0..MINIBLOCKS_PER_BLOCK)
                .map(|index| {
                    miniblocks.get(index).map_or(0, |miniblock| {
                        miniblock
                            .iter()
                            .map(|value| u64::BITS - value.leading_zeros())
                            .max()
                            .unwrap()
                    })
                })
                .collect();
            out.extend(widths.iter().map(|&width| width as u8));
            for (miniblock, &width) in miniblocks.iter().zip(&widths) {
                // Pack the values from the least significant bit of each byte.
                let mut bits: u128 = 0;
                let mut pending: u32 = 0;
                for index in 0..VALUES_PER_MINIBLOCK {
                    bits |=
                        u128::from(miniblock.get(index).copied().unwrap_or_default()) << pending;
                    pending += width;
                    while pending >= 8 {
                        out.push(bits as u8);
                        bits >>= 8;
                        pending -= 8;
                    }
                }
            }
        }
        out
    }

    /// A [`PageWriter`] that replaces the values of the one V1 data page it is
    /// given with [`encode_wide_miniblocks`] of the same values.
    ///
    /// It panics on a page of any other type, such as a V2 data page, which it
    /// would otherwise write with the writer's 64-value miniblocks; the test
    /// would then pass on a parquet that cannot skip rows inside wider ones.
    struct WideMiniblockPages<'a> {
        /// Writes the pages into the column chunk.
        inner: SerializedPageWriter<'a, Vec<u8>>,
        /// All of the column's values, which the data page must hold.
        values: &'a [i64],
    }

    impl PageWriter for WideMiniblockPages<'_> {
        fn write_page(&mut self, page: CompressedPage) -> ParquetResult<PageWriteSpec> {
            let Page::DataPage {
                num_values,
                def_level_encoding,
                rep_level_encoding,
                statistics,
                ..
            } = page.compressed_page().clone()
            else {
                panic!(
                    "expected a V1 data page, got {}; write the file with \
                     WriterVersion::PARQUET_1_0 and no dictionary",
                    page.page_type()
                );
            };
            assert_eq!(
                num_values as usize,
                self.values.len(),
                "every value must be in one data page"
            );
            let buf = Bytes::from(encode_wide_miniblocks(self.values));
            let uncompressed_size = buf.len();
            self.inner.write_page(CompressedPage::new(
                Page::DataPage {
                    buf,
                    num_values,
                    encoding: Encoding::DELTA_BINARY_PACKED,
                    def_level_encoding,
                    rep_level_encoding,
                    statistics,
                },
                uncompressed_size,
            ))
        }

        fn close(&mut self) -> ParquetResult<()> {
            self.inner.close()
        }
    }

    /// Writes `values` to a Parquet file at `path`, as one required `INT64`
    /// column, `id`, in one `DELTA_BINARY_PACKED` page whose miniblocks hold
    /// [`VALUES_PER_MINIBLOCK`] values.
    ///
    /// The `parquet` crate's column writer encodes the column chunk and computes
    /// its metadata, and [`WideMiniblockPages`] re-encodes the page's values on
    /// their way into the chunk.
    ///
    /// # Arguments
    ///
    /// * `path` - the file to create.
    /// * `values` - the column's values, few enough to fit in one data page.
    fn write_wide_miniblock_parquet(path: &std::path::Path, values: &[i64]) {
        let schema = Arc::new(parse_message_type("message schema { REQUIRED INT64 id; }").unwrap());
        // Only V1 data pages, which `WideMiniblockPages` requires, and
        // uncompressed, so that the data of a page is its encoded values.
        let props = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_dictionary_enabled(false)
                .set_encoding(Encoding::DELTA_BINARY_PACKED)
                .set_compression(Compression::UNCOMPRESSED)
                .build(),
        );
        let mut file = SerializedFileWriter::new(
            std::fs::File::create(path).unwrap(),
            schema,
            Arc::clone(&props),
        )
        .unwrap();

        let mut chunk = TrackedWrite::new(Vec::new());
        let pages = WideMiniblockPages {
            inner: SerializedPageWriter::new(&mut chunk),
            values,
        };
        let mut column = get_column_writer(file.schema_descr().column(0), props, Box::new(pages));
        get_typed_column_writer_mut::<Int64Type>(&mut column)
            .write_batch(values, None, None)
            .unwrap();
        let closed = column.close().unwrap();

        let mut row_group = file.next_row_group().unwrap();
        row_group
            .append_column(&Bytes::from(chunk.into_inner().unwrap()), closed)
            .unwrap();
        row_group.close().unwrap();
        file.close().unwrap();
    }

    /// [`filtered_parquet_table`] skips rows inside 256-value
    /// `DELTA_BINARY_PACKED` miniblocks packed at non-zero bit widths, both to
    /// apply a deletion vector and to read a deletion-vector delta. parquet 58.3
    /// to 59.3.1 fail these reads with "cannot skip miniblock of size 256", and
    /// 58.2 panics on a skip of more than 64 rows inside one miniblock.
    #[tokio::test]
    async fn masked_reader_skips_rows_inside_bit_packed_wide_miniblocks() {
        const TOTAL_ROWS: i64 = 1500;
        let dir = TempDir::new().unwrap();
        // Row r holds r * r, so the deltas grow, and the four miniblocks of the
        // first block need 9, 10, 11, and 11 bits.
        let square = |row: i64| row * row;
        let squares: Vec<i64> = (0..TOTAL_ROWS).map(square).collect();
        write_wide_miniblock_parquet(&dir.path().join("squares.parquet"), &squares);

        // The file reads whole, so a failure below is in skipping rows.
        check_masked_reads(dir.path(), "squares.parquet", TOTAL_ROWS, &[], square).await;

        // Row 0 is the page's first value, and each block holds the next 1024
        // rows. The runs start the file, sit inside the first miniblock, cross
        // into the second, cross from the third into the fourth, cross into the
        // second block, and end the file. Reading the bitmap rows skips the 230
        // rows between the second and third runs, all inside the first
        // miniblock.
        let bitmap_rows: Vec<i64> = [0..1, 10..20, 250..260, 600..900, 1020..1030, 1499..1500]
            .into_iter()
            .flatten()
            .collect();
        check_masked_reads(
            dir.path(),
            "squares.parquet",
            TOTAL_ROWS,
            &bitmap_rows,
            square,
        )
        .await;
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod cached_reads_test {
    use super::*;

    /// Answers each url with its own path as bytes, and records what it was asked for.
    #[derive(Debug)]
    struct Spy {
        asked: Mutex<Vec<String>>,
        /// Bytes to answer with, per url.
        size: usize,
    }

    impl Spy {
        fn new(size: usize) -> Arc<Self> {
            Arc::new(Self {
                asked: Mutex::new(Vec::new()),
                size,
            })
        }

        fn asked(&self) -> Vec<String> {
            self.asked.lock().unwrap().clone()
        }
    }

    impl StorageHandler for Spy {
        fn read_files(
            &self,
            files: Vec<FileSlice>,
        ) -> DeltaKernelResult<Box<dyn Iterator<Item = DeltaKernelResult<Bytes>> + Send>> {
            let mut asked = self.asked.lock().unwrap();
            let answers: Vec<Bytes> = files
                .iter()
                .map(|(url, _)| {
                    asked.push(url.path().to_string());
                    // Identifiable and of the requested size, so a mix-up is visible.
                    let tag = url.path().bytes().last().unwrap_or(b'?');
                    Bytes::from(vec![tag; self.size])
                })
                .collect();
            Ok(Box::new(answers.into_iter().map(Ok)))
        }

        fn list_from(
            &self,
            _path: &Url,
        ) -> DeltaKernelResult<Box<dyn Iterator<Item = DeltaKernelResult<FileMeta>> + Send>>
        {
            unimplemented!("not used by these tests")
        }
        fn copy_atomic(&self, _src: &Url, _dest: &Url) -> DeltaKernelResult<()> {
            unimplemented!("not used by these tests")
        }
        fn put(&self, _path: &Url, _data: Bytes, _overwrite: bool) -> DeltaKernelResult<()> {
            unimplemented!("not used by these tests")
        }
        fn head(&self, _path: &Url) -> DeltaKernelResult<FileMeta> {
            unimplemented!("not used by these tests")
        }
        fn delete(&self, _path: &Url) -> DeltaKernelResult<()> {
            unimplemented!("not used by these tests")
        }
    }

    fn slice(name: &str) -> FileSlice {
        (Url::parse(&format!("memory:///{name}")).unwrap(), None)
    }

    fn read(cache: &CachedReads, names: &[&str]) -> Vec<u8> {
        cache
            .read_files(names.iter().map(|n| slice(n)).collect())
            .unwrap()
            .map(|b| b.unwrap()[0])
            .collect()
    }

    #[test]
    fn a_repeated_read_is_answered_from_memory() {
        let spy = Spy::new(8);
        let cache = CachedReads::new(spy.clone());

        assert_eq!(read(&cache, &["a"]), vec![b'a']);
        assert_eq!(read(&cache, &["a"]), vec![b'a']);
        assert_eq!(
            spy.asked(),
            vec!["/a"],
            "the second read must not reach storage"
        );
    }

    /// A batch of hits and misses must come back in the order it was asked for.
    ///
    /// Getting this wrong hands one file's bitmap to another file, which supersedes live rows
    /// and resurrects dead ones -- silently, since the row count stays right.
    #[test]
    fn a_mixed_batch_keeps_its_order() {
        let spy = Spy::new(8);
        let cache = CachedReads::new(spy.clone());

        // Warm 'b' and 'd' only.
        read(&cache, &["b", "d"]);
        spy.asked.lock().unwrap().clear();

        assert_eq!(
            read(&cache, &["a", "b", "c", "d", "e"]),
            vec![b'a', b'b', b'c', b'd', b'e']
        );
        assert_eq!(
            spy.asked(),
            vec!["/a", "/c", "/e"],
            "only the misses go to storage"
        );
    }

    #[test]
    fn an_oversized_object_is_not_held() {
        let spy = Spy::new(CachedReads::MAX_CACHED_BYTES as usize + 1);
        let cache = CachedReads::new(spy.clone());

        read(&cache, &["a"]);
        read(&cache, &["a"]);
        assert_eq!(
            spy.asked(),
            vec!["/a", "/a"],
            "an object past the cap must pass through rather than be held"
        );
    }
}
