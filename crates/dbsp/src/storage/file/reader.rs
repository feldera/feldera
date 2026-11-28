//! Layer file reader.
//!
//! [`Reader`] is the top-level interface for reading layer files.

use super::filter::{
    bloom_false_positive_rate, bloom_filter_max_modules, modules_for_rate, modules_to_load,
    rate_can_evict,
};
use super::format::MODULAR_BLOOM_FILTER_BLOCK_MAGIC;
use super::format::{
    BloomFilterBlock, Compression, FileTrailer, ModularBloomFilterHeader, RoaringBitmapFilterBlock,
};
use super::{AnyFactories, BatchKeyFilter, Deserializer, Factories};
use crate::Runtime;
use crate::dynamic::{DynVec, WeightTrait};
use crate::storage::buffer_cache::CacheAccess;
use crate::storage::tracking_bloom_filter::BloomFilterModuleHandle;
use crate::storage::{
    backend::StorageError,
    buffer_cache::{BufferCache, FBuf},
    file::format::{
        BLOOM_FILTER_BLOCK_MAGIC, BatchMetadata, DataBlockHeader, FILE_TRAILER_SIZE,
        FileTrailerColumn, INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN, IndexBlockHeader,
        MIN_SUPPORTED_VERSION, NodeType, ROARING_BITMAP_FILTER_BLOCK_MAGIC, Varint,
        bloom_filter_data_offset,
    },
    file::item::ArchivedItem,
};
use crate::trace::cursor::AccessHint;
use crate::{
    dynamic::{DataTrait, DeserializeDyn, DynData},
    storage::{
        backend::{BlockLocation, FileReader, InvalidBlockLocation, StorageBackend},
        buffer_cache::{AtomicCacheStats, CacheStats},
    },
};
use binrw::{
    BinRead,
    io::{self},
};
use crc32c::crc32c;
use dyn_clone::clone_box;
use feldera_buffer_cache::CacheEntry;
use feldera_modular_bloom::{ModuleDensity, ModuleLayout};
use feldera_storage::StoragePath;
use feldera_storage::file::FileId;
use size_of::SizeOf;
use snap::raw::{Decoder, decompress_len};
use std::mem::replace;
use std::ops::Index;
use std::time::{Duration, Instant};
use std::{
    cmp::{
        Ordering::{self, *},
        max, min,
    },
    collections::HashSet,
    fmt::{Debug, Formatter, Result as FmtResult},
    marker::PhantomData,
    mem::size_of,
    ops::{Bound, Range, RangeBounds},
    sync::{Arc, Condvar, Mutex},
};
use thiserror::Error as ThisError;
use tracing::info;

mod bulk_rows;
pub use bulk_rows::BulkRows;

mod seek_key;
#[cfg(feature = "native-abi")]
pub use seek_key::ArchivedSeekKey;
#[cfg(not(feature = "native-abi"))]
use seek_key::ArchivedSeekKey;

mod fetch_zset;
pub use fetch_zset::FetchZSet;

mod fetch_indexed_zset;
pub use fetch_indexed_zset::FetchIndexedZSet;

#[cfg(feature = "native-abi")]
mod archived_rows;
#[cfg(feature = "native-abi")]
pub use archived_rows::{ArchivedLayerReader, ArchivedLayerRow, ArchivedRows};

/// Any kind of error encountered reading a layer file.
#[derive(ThisError, Debug)]
pub enum Error {
    /// Errors that indicate a problem with the layer file contents.
    #[error("Corrupt layer file: {0}")]
    Corruption(#[from] CorruptionError),

    /// Errors reading the layer file.
    #[error("Error accessing storage: {0}")]
    Storage(#[from] StorageError),

    /// File has unexpected number of columns.
    #[error("File has {actual} column(s) but should have {expected}.")]
    WrongNumberOfColumns {
        /// Number of columns in file.
        actual: usize,
        /// Expected number of columns in file.
        expected: usize,
    },

    /// The invocation is not supported.
    #[error("The requested operation is not supported.")]
    Unsupported,
}

/// Errors that indicate a problem with the layer file contents.
#[derive(ThisError, Clone, Debug)]
pub enum CorruptionError {
    /// File size must be a positive multiple of 512.
    #[error("File size {0} must be a positive multiple of 512")]
    InvalidFileSize(
        /// Actual file size.
        u64,
    ),

    /// Block has invalid checksum.
    #[error(
        "Block ({location}) with magic {magic:?} has invalid checksum {checksum:#x} (expected {computed_checksum:#x})"
    )]
    InvalidChecksum {
        /// Block location
        location: BlockLocation,
        /// Block magic,
        magic: [u8; 4],
        /// Checksum in block.
        checksum: u32,
        /// Checksum that block should have.
        computed_checksum: u32,
    },

    /// Invalid version number in file trailer.
    #[error(
        "File has unsupported storage format version {version}; supported versions are {min_supported_version} and newer"
    )]
    InvalidVersion {
        /// Version in file.
        version: u32,
        /// Minimum supported version.
        min_supported_version: u32,
    },

    /// Invalid version number in file trailer.
    #[error("File uses unsupported incompatible features {0:#x}")]
    UnsupportedIncompatibleFeatures(
        /// Unsupported incompatible features
        u64,
    ),

    /// A layer file's value layout does not match the factories opening it.
    #[error(
        "File value column is {} but the factories opening it expect {}",
        if *found { "stamped" } else { "plain" },
        if *expected { "stamped" } else { "plain" }
    )]
    ValueStampMismatch {
        /// Whether the factories describe a stamped value column.
        expected: bool,
        /// Whether the file's value column is stamped.
        found: bool,
    },

    /// The file is corrupted: the hidden-value-column feature bit and the
    /// metadata flag disagree.
    #[error(
        "File is corrupted: the hidden-value-column feature bit is {bit} but the value stamp is {stamp}"
    )]
    InconsistentValueStamp {
        /// Whether [`INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN`] is set.
        bit: bool,
        /// Whether the metadata records a stamped value column.
        stamp: bool,
    },

    /// [`mod@binrw`] reported a format violation.
    #[error("Binary read/write error reading {block_type} block ({location}): {inner}")]
    Binrw {
        /// Block location.
        location: BlockLocation,

        /// Block type.
        block_type: &'static str,

        /// Underlying error.
        inner: String,
    },

    /// Array overflows block bounds.
    #[error(
        "{count}-element array of {each}-byte elements starting at offset {offset} within block overflows {block_size}-byte block"
    )]
    InvalidArray {
        /// Block size.
        block_size: usize,
        /// Starting byte offset in block.
        offset: usize,
        /// Number of array elements.
        count: usize,
        /// Array element size.
        each: usize,
    },

    /// Strides overflow block bounds.
    #[error(
        "{count} strides of {stride} bytes each starting at offset {start} overflows {block_size}-byte block"
    )]
    InvalidStride {
        /// Block size.
        block_size: usize,
        /// Starting byte offset in block.
        start: usize,
        /// Size of each stride in bytes.
        stride: usize,
        /// Number of strides.
        count: usize,
    },

    /// Index is too deep.
    #[error("Index nesting depth {depth} exceeds maximum ({max_depth}).")]
    TooDeep {
        /// Depth.
        depth: usize,
        /// Maximum depth.
        max_depth: usize,
    },

    /// File has no columns.
    #[error("File has no columns.")]
    NoColumns,

    /// Index block has no children.
    #[error("Index block ({0}) is empty")]
    EmptyIndex(BlockLocation),

    /// Data block contains unexpected rows.
    #[error("Data block ({location}) contains rows {rows:?} but {expected_rows:?} were expected.")]
    DataBlockWrongRows {
        /// Block location.
        location: BlockLocation,
        /// Rows actually in block.
        rows: Range<u64>,
        /// Expected rows in block.
        expected_rows: Range<u64>,
    },

    /// Index block requires unexpected number of rows.
    #[error("Index block ({location}) contains {n_rows} rows but {expected_rows} were expected.")]
    IndexBlockWrongNumberOfRows {
        /// Block location.
        location: BlockLocation,
        /// Number of rows in block.
        n_rows: u64,
        /// Expected number of rows in block.
        expected_rows: u64,
    },

    /// Index row totals aren't strictly increasing.
    #[error("Index block ({location}) has nonmonotonic row totals ({prev} then {next}).")]
    NonmonotonicIndex {
        /// Block location.
        location: BlockLocation,
        /// Previous row total.
        prev: u64,
        /// Next row total (which should be bigger than `prev`).
        next: u64,
    },

    /// Each column must have at least at many rows as the previous, that is, we
    /// should have `prev_n_rows <= this_n_rows`.
    #[error(
        "Column {column} has fewer rows ({this_n_rows}) than the previous column ({prev_n_rows})."
    )]
    DecreasingRowCount {
        /// 0-based column index.
        column: usize,
        /// Number of rows in `column`.
        this_n_rows: u64,
        /// Number of rows in `column - 1`.
        prev_n_rows: u64,
    },

    /// Row should be present but isn't.
    #[error("Unexpectedly missing row {0} in column 1 (or later)")]
    MissingRow(
        /// Row number of missing row.
        u64,
    ),

    /// Invalid child in index block.  At least one of `child_offset` or
    /// `child_size` is invalid.
    #[error(
        "Index block ({location}) has child {index} with invalid offset {child_offset} or size {child_size}."
    )]
    InvalidChild {
        /// Block location.
        location: BlockLocation,
        /// Index of child within block.
        index: usize,
        /// Child offset.
        child_offset: u64,
        /// Child size.
        child_size: usize,
    },

    /// Invalid node pointer in file trailer block.
    #[error(
        "File trailer column specification has invalid node offset {node_offset} or size {node_size}."
    )]
    InvalidColumnRoot {
        /// Block offset in bytes.
        node_offset: u64,
        /// Block size in bytes.
        node_size: u32,
    },

    /// Invalid row group in data block.
    #[error("Row group {index} in data block ({location}) has invalid row range {start}..{end}.")]
    InvalidRowGroup {
        /// Block location.
        location: BlockLocation,
        /// Row group index inside block.
        index: usize,
        /// Row number of start of range.
        start: u64,
        /// Row number of end of range (exclusive).
        end: u64,
    },

    /// A data block in a nonterminal column has no child-row offsets.
    #[error(
        "Data block ({0}) is missing its row group offsets. Restore the file from a valid checkpoint."
    )]
    MissingRowGroups(BlockLocation),

    /// Bad block type.
    #[error("Block ({0}) is wrong type of block.")]
    BadBlockType(BlockLocation),

    /// Bad compressed length.
    #[error(
        "Compressed block ({location}) claims compressed length {compressed_len} but at most {max_compressed_len} would fit."
    )]
    BadCompressedLen {
        /// Block location.
        location: BlockLocation,
        /// Compressed length.
        compressed_len: usize,
        /// Maximum compressed length.
        max_compressed_len: usize,
    },

    /// Unexpected decompressed length.
    #[error(
        "Compressed block ({location}) decompressed to {length} bytes instead of the expected {expected_length} bytes"
    )]
    UnexpectedDecompressionLength {
        /// Block location.
        location: BlockLocation,
        /// Actual length.
        length: usize,
        /// Expected length.
        expected_length: usize,
    },

    /// Snappy decompression failed.
    #[error("Compressed block ({location}) failed Snappy decompression: {error}.")]
    Snappy {
        /// Block location.
        location: BlockLocation,
        /// Snappy error.
        error: snap::Error,
    },

    /// LZ4 decompression failed.
    #[error("Compressed block ({location}) failed LZ4 decompression: {error}.")]
    Lz4 {
        /// Block location.
        location: BlockLocation,
        /// LZ4 error, rendered because `DecompressError` is not `Clone`.
        error: String,
    },

    /// Zstd decompression failed.
    #[error("Compressed block ({location}) failed Zstd decompression: {error}.")]
    Zstd {
        /// Block location.
        location: BlockLocation,
        /// Zstd error.
        error: String,
    },

    /// A block's framed decompressed length is missing or implausible.
    #[error(
        "Compressed block ({location}) declares decompressed length {length}, which exceeds the {max_length}-byte limit."
    )]
    BadDecompressedLen {
        /// Block location.
        location: BlockLocation,
        /// Declared decompressed length.
        length: usize,
        /// Largest length that could be valid.
        max_length: usize,
    },

    /// Multiple paths to block.
    #[error("Multiple paths to block ({0}).")]
    MultiplePaths(BlockLocation),

    /// Invalid filter block location.
    #[error("Invalid file block location ({0}).")]
    InvalidFilterLocation(InvalidBlockLocation),

    /// Filter block payload could not be decoded.
    #[error("Invalid {kind} filter encoding in block ({location}): {inner}")]
    InvalidFilterEncoding {
        /// Block location.
        location: BlockLocation,
        /// Filter kind.
        kind: &'static str,
        /// Underlying parse error.
        inner: String,
    },

    /// Filter block magic is unknown.
    #[error("Unknown filter block magic {magic:?} in block ({location}).")]
    UnknownFilterBlockMagic {
        /// Block location.
        location: BlockLocation,
        /// Unknown magic.
        magic: [u8; 4],
    },
}

/// Reader for an array of [Varint]s in a storage file.
#[derive(Clone)]
struct VarintReader {
    varint: Varint,
    start: usize,
    count: usize,
}

impl VarintReader {
    fn new(buf: &FBuf, varint: Varint, start: usize, count: usize) -> Result<Self, Error> {
        let block_size = buf.len();
        match varint
            .len()
            .checked_mul(count)
            .and_then(|len| len.checked_add(start))
        {
            Some(end) if end <= block_size => Ok(Self {
                varint,
                start,
                count,
            }),
            _ => Err(CorruptionError::InvalidArray {
                block_size,
                offset: start,
                count,
                each: varint.len(),
            }
            .into()),
        }
    }
    fn new_opt(
        buf: &FBuf,
        varint: Option<Varint>,
        start: usize,
        count: usize,
    ) -> Result<Option<Self>, Error> {
        varint
            .map(|varint| VarintReader::new(buf, varint, start, count))
            .transpose()
    }
    fn get(&self, src: &FBuf, index: usize) -> u64 {
        debug_assert!(index < self.count);
        self.varint.get(src, self.start + self.varint.len() * index)
    }
}

/// Reader for the "stride" representation of a value map in a data block.
///
/// See [DataBlockHeader::value_map_varint] for details.
#[derive(Clone)]
struct StrideReader {
    start: usize,
    stride: usize,
    count: usize,
}

impl StrideReader {
    fn new(raw: &FBuf, start: usize, stride: usize, count: usize) -> Result<Self, Error> {
        let block_size = raw.len();
        if count > 0
            && let Some(last) = stride
                .checked_mul(count - 1)
                .and_then(|len| len.checked_add(start))
            && last < block_size
        {
            return Ok(Self {
                start,
                stride,
                count,
            });
        }
        Err(CorruptionError::InvalidStride {
            block_size,
            start,
            stride,
            count,
        }
        .into())
    }
    fn get(&self, index: usize) -> usize {
        debug_assert!(index < self.count);
        self.start + index * self.stride
    }
}

/// Reader for the value map in a data block.
///
/// See [DataBlockHeader::value_map_varint] for details.
#[derive(Clone)]
enum ValueMapReader {
    VarintMap(VarintReader),
    StrideMap(StrideReader),
}

impl ValueMapReader {
    fn new(raw: &FBuf, varint: Option<Varint>, offset: u32, n_values: u32) -> Result<Self, Error> {
        let offset = offset as usize;
        let n_values = n_values as usize;
        if let Some(varint) = varint {
            Ok(Self::VarintMap(VarintReader::new(
                raw, varint, offset, n_values,
            )?))
        } else {
            let stride_map = VarintReader::new(raw, Varint::B32, offset, 2)?;
            let start = stride_map.get(raw, 0) as usize;
            let stride = stride_map.get(raw, 1) as usize;
            Ok(Self::StrideMap(StrideReader::new(
                raw, start, stride, n_values,
            )?))
        }
    }
    fn len(&self) -> usize {
        match self {
            ValueMapReader::VarintMap(varint_reader) => varint_reader.count,
            ValueMapReader::StrideMap(stride_reader) => stride_reader.count,
        }
    }
    fn get(&self, raw: &FBuf, index: usize) -> usize {
        match self {
            ValueMapReader::VarintMap(varint_reader) => varint_reader.get(raw, index) as usize,
            ValueMapReader::StrideMap(stride_reader) => stride_reader.get(index),
        }
    }
}

/// Reader for a data block in a storage file.
pub(super) struct DataBlock {
    location: BlockLocation,
    raw: Arc<FBuf>,
    value_map: ValueMapReader,
    row_groups: Option<VarintReader>,
    first_row: u64,
    version: u32,
}

impl CacheEntry for DataBlock {
    fn cost(&self) -> usize {
        size_of::<Self>() + self.raw.capacity()
    }
}

impl DataBlock {
    pub(super) fn from_raw(
        raw: Arc<FBuf>,
        location: BlockLocation,
        first_row: u64,
        version: u32,
    ) -> Result<Self, Error> {
        let header =
            DataBlockHeader::read_le(&mut io::Cursor::new(raw.as_slice())).map_err(|e| {
                Error::Corruption(CorruptionError::Binrw {
                    location,
                    block_type: "data",
                    inner: e.to_string(),
                })
            })?;
        Ok(Self {
            location,
            value_map: ValueMapReader::new(
                &raw,
                header.value_map_varint,
                header.value_map_ofs,
                header.n_values,
            )?,
            row_groups: VarintReader::new_opt(
                &raw,
                header.row_group_varint,
                header.row_groups_ofs as usize,
                header.n_values as usize + 1,
            )?,
            raw,
            first_row,
            version,
        })
    }

    pub(super) fn from_raw_with_cache(
        raw: Arc<FBuf>,
        node: &TreeNode,
        cache: &BufferCache,
        file_id: FileId,
        version: u32,
    ) -> Result<Arc<Self>, Error> {
        let block = Arc::new(Self::from_raw(
            raw,
            node.location,
            node.rows.start,
            version,
        )?);
        cache.insert(file_id, node.location.offset, block.clone());
        Ok(block)
    }

    fn from_cache_entry(
        cache_entry: Arc<dyn CacheEntry>,
        location: BlockLocation,
    ) -> Result<Arc<Self>, Error> {
        cache_entry
            .downcast()
            .ok_or(Error::Corruption(CorruptionError::BadBlockType(location)))
    }

    fn new(file: &ImmutableFileRef, node: &TreeNode) -> Result<Arc<Self>, Error> {
        let cache = file.cache();
        let offset = node.location.offset;
        // When the first look missed, if it did.  A hit is much the commonest
        // case and records no duration, so it should not pay for reading the
        // clock; what follows a miss -- a read, or a wait for one already in
        // flight -- is what the duration is there to measure.
        let mut first_miss: Option<Instant> = None;
        let entry = loop {
            if let Some(entry) = cache.get(&*file.file_handle, node.location) {
                let entry = Self::from_cache_entry(entry, node.location)?;
                match first_miss {
                    None => file.stats.record_hit(node.location),
                    // The block was in flight when this thread wanted it, and
                    // the wait for that read is what has been timed.
                    Some(since) => {
                        file.stats
                            .record(CacheAccess::Wait, since.elapsed(), node.location)
                    }
                }
                break entry;
            }
            let since = *first_miss.get_or_insert_with(Instant::now);

            let claim = file.in_flight.claim(offset).then(|| Claim {
                in_flight: file.in_flight.clone(),
                offset,
            });
            // Unclaimed means a read-ahead has it.  Wait for that read, then
            // look again; only a wait that runs out of patience reads the
            // block itself, unclaimed, so nothing can wait on it in turn.
            if claim.is_none() {
                match file.in_flight.wait_for(offset) {
                    Waited::Nothing | Waited::Landed => continue,
                    Waited::TimedOut => {}
                }
            } else {
                // A read-ahead puts its block in the cache before it gives up
                // its claim, so one that finished between the look above and
                // the claim left the block there.  Look again rather than read
                // the block a second time; the look at the top of the loop
                // counts it as a wait.
                if cache.get(&*file.file_handle, node.location).is_some() {
                    continue;
                }
            }
            let block = file.read_block(node.location)?;
            let entry = Self::from_raw_with_cache(
                block,
                node,
                &cache,
                file.file_handle.file_id(),
                file.version,
            )?;
            drop(claim);
            file.stats
                .record(CacheAccess::Miss, since.elapsed(), node.location);
            break entry;
        };

        if entry.rows() != node.rows {
            return Err(CorruptionError::DataBlockWrongRows {
                location: node.location,
                rows: entry.rows(),
                expected_rows: node.rows.clone(),
            }
            .into());
        }

        Ok(entry)
    }

    fn n_values(&self) -> usize {
        self.value_map.len()
    }

    fn rows(&self) -> Range<u64> {
        self.first_row..(self.first_row + self.n_values() as u64)
    }

    fn row_group(&self, index: usize) -> Result<Range<u64>, Error> {
        let row_groups = self
            .row_groups
            .as_ref()
            .ok_or(CorruptionError::MissingRowGroups(self.location))?;
        let start = row_groups.get(&self.raw, index);
        let end = row_groups.get(&self.raw, index + 1);
        if start < end {
            Ok(start..end)
        } else {
            Err(CorruptionError::InvalidRowGroup {
                location: self.location,
                index,
                start,
                end,
            }
            .into())
        }
    }

    fn row_group_for_row(&self, row: u64) -> Result<Range<u64>, Error> {
        let index = (row - self.first_row) as usize;
        self.row_group(index)
    }

    fn seek_key(&self, index: usize) -> ArchivedSeekKey<'_> {
        ArchivedSeekKey {
            block: &self.raw,
            offset: self.value_map.get(&self.raw, index),
            is_index_bound: false,
        }
    }

    unsafe fn archived_item<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        index: usize,
    ) -> &dyn ArchivedItem<'_, K, A> {
        // SAFETY: The caller supplies the item type and an index in the block's offset map.
        unsafe {
            factories
                .item_factory
                .archived_value(&self.raw, self.value_map.get(&self.raw, index))
        }
    }
    unsafe fn archived_item_for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        row: u64,
    ) -> &dyn ArchivedItem<'_, K, A> {
        // SAFETY: The caller supplies a row in this block and the matching item factory.
        unsafe {
            let index = (row - self.first_row) as usize;

            self.archived_item(factories, index)
        }
    }

    unsafe fn item<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        index: usize,
        item: (&mut K, &mut A),
    ) {
        // SAFETY: The caller supplies the factory and destinations for the item at this index.
        unsafe {
            let archived_item = self.archived_item(factories, index);
            let mut deserializer = Deserializer::new(self.version);
            DeserializeDyn::deserialize_with(archived_item.fst(), item.0, &mut deserializer);
            let mut deserializer = Deserializer::new(self.version);
            DeserializeDyn::deserialize_with(archived_item.snd(), item.1, &mut deserializer);
        }
    }
    unsafe fn item_for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        row: u64,
        item: (&mut K, &mut A),
    ) {
        // SAFETY: The caller supplies a row in this block and matching key and auxiliary types.
        unsafe {
            let index = (row - self.first_row) as usize;
            self.item(factories, index, item)
        }
    }
    unsafe fn key<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        index: usize,
        key: &mut K,
    ) {
        // SAFETY: The caller supplies an index in this block and the matching key and item types.
        unsafe {
            let item = self.archived_item(factories, index);
            let mut deserializer = Deserializer::new(self.version);
            DeserializeDyn::deserialize_with(item.fst(), key, &mut deserializer)
        }
    }
    unsafe fn key_range<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        min: &mut K,
        max: &mut K,
    ) {
        // SAFETY: A data block contains at least one item. Both destinations have its key type.
        unsafe {
            self.key(factories, 0, min);
            self.key(factories, self.n_values() - 1, max);
        }
    }
    unsafe fn aux<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        index: usize,
        aux: &mut A,
    ) {
        // SAFETY: The caller supplies an index in this block and the matching auxiliary and item types.
        unsafe {
            let item = self.archived_item(factories, index);
            let mut deserializer = Deserializer::new(self.version);
            DeserializeDyn::deserialize_with(item.snd(), aux, &mut deserializer)
        }
    }
    unsafe fn key_for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        row: u64,
        key: &mut K,
    ) {
        // SAFETY: The caller supplies a row in this block and the matching key type.
        unsafe {
            let index = (row - self.first_row) as usize;
            self.key(factories, index, key)
        }
    }
    unsafe fn aux_for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        row: u64,
        aux: &mut A,
    ) {
        // SAFETY: The caller supplies a row in this block and the matching auxiliary type.
        unsafe {
            let index = (row - self.first_row) as usize;
            self.aux(factories, index, aux)
        }
    }

    /// Returns the index of the child of this data block that contains a row in
    /// the range `target_rows` and for whose key `compare` returns `bias` or
    /// [Equal].  If `bias` is [Less], the child is the first such child; if
    /// `bias` is [Greater], the child is the last such child.  Returns `None`
    /// if there is no match.
    ///
    /// The comparator sees each key's archived location.
    fn find_best_match<C>(
        &self,
        target_rows: &Range<u64>,
        compare: &mut C,
        bias: Ordering,
    ) -> Result<Option<usize>, Error>
    where
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        let block_rows = self.rows();
        if block_rows.start >= target_rows.end || block_rows.end <= target_rows.start {
            return Ok(None);
        }
        let mut best = None;
        let mut start = (max(block_rows.start, target_rows.start) - self.first_row) as usize;
        let mut end = (min(block_rows.end, target_rows.end) - self.first_row) as usize;
        while start < end {
            let mid = start.midpoint(end);
            let cmp = compare(self.seek_key(mid))?;
            match cmp {
                Less => end = mid,
                Equal => return Ok(Some(mid)),
                Greater => start = mid + 1,
            }
            if cmp == bias {
                best = Some(mid);
            }
        }
        Ok(best)
    }

    /// Searches this data block for `target`.  If it is found, deserializes
    /// its key into `key` and returns its index.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe: the block's bytes are
    /// read as archived `(K, A)` items, which they are when the file was
    /// written for those types.
    unsafe fn find<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        target: &K,
        key: &mut K,
    ) -> Option<usize> {
        // SAFETY: Each midpoint is a valid item index. The caller supplies the matching archive types.
        unsafe {
            let mut start = 0;
            let mut end = self.n_values();
            while start < end {
                let mid = start.midpoint(end);
                match self.archived_item(factories, mid).fst().cmp_target(target) {
                    Less => start = mid + 1,
                    Equal => {
                        self.key(factories, mid, key);
                        return Some(mid);
                    }
                    Greater => end = mid,
                };
            }
            None
        }
    }
}

fn range_compare<T>(range: &Range<T>, target: T) -> Ordering
where
    T: Ord,
{
    if target < range.start {
        Greater
    } else if target >= range.end {
        Less
    } else {
        Equal
    }
}

/// Metadata for reading an index or data node.
#[derive(Clone, Debug, SizeOf)]
pub(super) struct TreeNode {
    pub location: BlockLocation,
    pub node_type: NodeType,
    #[size_of(skip)]
    pub rows: Range<u64>,
}

impl TreeNode {
    fn read(&self, file: &ImmutableFileRef) -> Result<TreeBlock, Error> {
        match self.node_type {
            NodeType::Data => Ok(TreeBlock::Data(DataBlock::new(file, self)?)),
            NodeType::Index => Ok(TreeBlock::Index(IndexBlock::new(file, self)?)),
        }
    }

    fn key_range<K, A>(
        &self,
        file: &ImmutableFileRef,
        factories: &Factories<K, A>,
    ) -> Result<(Box<K>, Box<K>), Error>
    where
        K: DataTrait + ?Sized,
        A: DataTrait + ?Sized,
    {
        let key_factory = factories.key_factory;
        let mut min = key_factory.default_box();
        let mut max = key_factory.default_box();

        match self.read(file)? {
            // SAFETY: Unsafe because of serialization
            TreeBlock::Data(data_block) => unsafe {
                data_block.key_range(factories, min.as_mut(), max.as_mut());
            },
            // SAFETY: Unsafe because of serialization
            TreeBlock::Index(index_block) => unsafe {
                index_block.key_range(min.as_mut(), max.as_mut());
            },
        }

        Ok((min, max))
    }
}

enum TreeBlock {
    Data(Arc<DataBlock>),
    Index(Arc<IndexBlock>),
}

impl TreeBlock {
    fn from_cache(
        node: &TreeNode,
        cache: &BufferCache,
        file: &dyn FileReader,
    ) -> Result<Option<Self>, Error> {
        match cache.get(file, node.location) {
            Some(cache_entry) => match node.node_type {
                NodeType::Data => Ok(Some(Self::Data(DataBlock::from_cache_entry(
                    cache_entry,
                    node.location,
                )?))),
                NodeType::Index => Ok(Some(Self::Index(IndexBlock::from_cache_entry(
                    cache_entry,
                    node.location,
                )?))),
            },
            None => Ok(None),
        }
    }

    pub(super) fn from_raw_with_cache(
        raw: Arc<FBuf>,
        node: &TreeNode,
        cache: &BufferCache,
        file_id: FileId,
        version: u32,
    ) -> Result<Self, Error> {
        match node.node_type {
            NodeType::Data => Ok(Self::Data(DataBlock::from_raw_with_cache(
                raw, node, cache, file_id, version,
            )?)),
            NodeType::Index => Ok(Self::Index(IndexBlock::from_raw_with_cache(
                raw, node, cache, file_id, version,
            )?)),
        }
    }

    fn lookup_row(&self, row: u64) -> Result<Option<TreeNode>, Error> {
        match self {
            Self::Data(data_block) => {
                if data_block.rows().contains(&row) {
                    return Ok(None);
                }
            }
            Self::Index(index_block) => {
                if index_block.rows().contains(&row) {
                    return Ok(Some(index_block.get_child_by_row(row)?));
                }
            }
        }
        Err(CorruptionError::MissingRow(row).into())
    }
}

/// Reader for an index block in a storage file.
pub(super) struct IndexBlock {
    location: BlockLocation,
    raw: Arc<FBuf>,
    child_type: NodeType,
    bounds: VarintReader,
    row_totals: VarintReader,
    child_offsets: VarintReader,
    child_sizes: VarintReader,
    first_row: u64,
    version: u32,
}

impl CacheEntry for IndexBlock {
    fn cost(&self) -> usize {
        size_of::<Self>() + self.raw.capacity()
    }
}

impl IndexBlock {
    pub(super) fn from_raw(
        raw: Arc<FBuf>,
        location: BlockLocation,
        first_row: u64,
        version: u32,
    ) -> Result<Self, Error> {
        let header =
            IndexBlockHeader::read_le(&mut io::Cursor::new(raw.as_slice())).map_err(|e| {
                Error::Corruption(CorruptionError::Binrw {
                    location,
                    block_type: "index",
                    inner: e.to_string(),
                })
            })?;
        if header.n_children == 0 {
            return Err(CorruptionError::EmptyIndex(location).into());
        }

        let row_totals = VarintReader::new(
            &raw,
            header.row_total_varint,
            header.row_totals_offset as usize,
            header.n_children as usize,
        )?;
        for i in 1..header.n_children as usize {
            let prev = row_totals.get(&raw, i - 1);
            let next = row_totals.get(&raw, i);
            if prev >= next {
                return Err(CorruptionError::NonmonotonicIndex {
                    location,
                    prev,
                    next,
                }
                .into());
            }
        }

        Ok(Self {
            location,
            child_type: header.child_type,
            bounds: VarintReader::new(
                &raw,
                header.bound_map_varint,
                header.bound_map_offset as usize,
                header.n_children as usize * 2,
            )?,
            row_totals,
            child_offsets: VarintReader::new(
                &raw,
                header.child_offset_varint,
                header.child_offsets_offset as usize,
                header.n_children as usize,
            )?,
            child_sizes: VarintReader::new(
                &raw,
                header.child_size_varint,
                header.child_sizes_offset as usize,
                header.n_children as usize,
            )?,
            raw,
            first_row,
            version,
        })
    }

    pub(super) fn from_raw_with_cache(
        raw: Arc<FBuf>,
        node: &TreeNode,
        cache: &BufferCache,
        file_id: FileId,
        version: u32,
    ) -> Result<Arc<Self>, Error> {
        let block = Arc::new(Self::from_raw(
            raw,
            node.location,
            node.rows.start,
            version,
        )?);
        cache.insert(file_id, node.location.offset, block.clone());
        Ok(block)
    }

    fn from_cache_entry(
        cache_entry: Arc<dyn CacheEntry>,
        location: BlockLocation,
    ) -> Result<Arc<Self>, Error> {
        cache_entry
            .downcast()
            .ok_or(Error::Corruption(CorruptionError::BadBlockType(location)))
    }

    fn new(file: &ImmutableFileRef, node: &TreeNode) -> Result<Arc<Self>, Error> {
        let cache = file.cache();
        let first_row = node.rows.start;
        let entry = match cache.get(&*file.file_handle, node.location) {
            Some(entry) => {
                file.stats.record_hit(node.location);
                let entry = Self::from_cache_entry(entry, node.location)?;
                if entry.first_row != first_row {
                    return Err(Error::Corruption(CorruptionError::MultiplePaths(
                        node.location,
                    )));
                }
                entry
            }
            None => {
                let start = Instant::now();
                let block = file.read_block(node.location)?;
                let entry = Self::from_raw_with_cache(
                    block,
                    node,
                    &cache,
                    file.file_handle.file_id(),
                    file.version,
                )?;
                file.stats.record_miss(start.elapsed(), node.location);
                entry
            }
        };

        let expected_rows = node.rows.end - node.rows.start;
        let n_rows = entry.row_totals.get(&entry.raw, entry.row_totals.count - 1);
        if n_rows != expected_rows {
            return Err(CorruptionError::IndexBlockWrongNumberOfRows {
                location: node.location,
                n_rows,
                expected_rows,
            }
            .into());
        }

        Ok(entry)
    }

    /// Returns the range of rows covered by this index block.
    fn rows(&self) -> Range<u64> {
        self.first_row..self.first_row + self.row_totals.get(&self.raw, self.row_totals.count - 1)
    }

    fn get_child_location(&self, index: usize) -> Result<BlockLocation, Error> {
        let offset = self.child_offsets.get(&self.raw, index) << 9;
        let size = self.child_sizes.get(&self.raw, index) << 9;
        BlockLocation::new(offset, size as usize).map_err(|error: InvalidBlockLocation| {
            Error::Corruption(CorruptionError::InvalidChild {
                location: self.location,
                index,
                child_offset: error.offset,
                child_size: error.size,
            })
        })
    }

    fn get_child(&self, index: usize) -> Result<TreeNode, Error> {
        Ok(TreeNode {
            location: self.get_child_location(index)?,
            node_type: self.child_type,
            rows: self.get_rows(index),
        })
    }

    fn get_child_by_row(&self, row: u64) -> Result<TreeNode, Error> {
        self.get_child(self.find_row(row)?)
    }

    fn get_rows(&self, index: usize) -> Range<u64> {
        let low = if index == 0 {
            0
        } else {
            self.row_totals.get(&self.raw, index - 1)
        };
        let high = self.row_totals.get(&self.raw, index);
        (self.first_row + low)..(self.first_row + high)
    }

    fn get_row_bound(&self, index: usize) -> u64 {
        if index == 0 {
            0
        } else if index % 2 == 1 {
            self.row_totals.get(&self.raw, index / 2) - 1
        } else {
            self.row_totals.get(&self.raw, index / 2 - 1)
        }
    }

    fn find_row(&self, row: u64) -> Result<usize, Error> {
        let mut indexes = 0..self.n_children();
        while !indexes.is_empty() {
            let mid = indexes.start.midpoint(indexes.end);
            let rows = self.get_rows(mid);
            if row < rows.start {
                indexes.end = mid;
            } else if row >= rows.end {
                indexes.start = mid + 1;
            } else {
                return Ok(mid);
            }
        }
        Err(CorruptionError::MissingRow(row).into())
    }

    unsafe fn get_bound<K: DataTrait + ?Sized>(&self, index: usize, bound: &mut K) {
        // SAFETY: The caller supplies a valid bound index and the archived key type.
        unsafe {
            let offset = self.bounds.get(&self.raw, index) as usize;
            let mut deserializer = Deserializer::new(self.version);
            bound.deserialize_from_bytes_with(&self.raw, offset, &mut deserializer)
        }
    }

    fn seek_key(&self, index: usize) -> ArchivedSeekKey<'_> {
        ArchivedSeekKey {
            block: &self.raw,
            offset: self.bounds.get(&self.raw, index) as usize,
            is_index_bound: true,
        }
    }

    unsafe fn key_range<K: DataTrait + ?Sized>(&self, min: &mut K, max: &mut K) {
        // SAFETY: Each index block has at least one child with two bounds of the given key type.
        unsafe {
            self.get_bound(0, min);
            self.max_bound(max);
        }
    }

    unsafe fn max_bound<K: DataTrait + ?Sized>(&self, bound: &mut K) {
        // SAFETY: The last bound belongs to this block and the caller supplies its key type.
        unsafe { self.get_bound(self.last_bound_index(), bound) }
    }

    /// Returns the index of the child of this index block that contains a row
    /// in the range `target_rows` and which may contain a key for which
    /// `compare` returns `bias` or [Equal], or `None` if there is no such
    /// child.  `compare` sees each bound in its archived form.
    fn find_best_match<C>(
        &self,
        target_rows: &Range<u64>,
        compare: &mut C,
        bias: Ordering,
    ) -> Result<Option<usize>, Error>
    where
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        let mut start = 0;
        let mut end = self.n_children() * 2;
        let mut result = None;
        while start < end {
            let mid = start.midpoint(end);
            let row = self.get_row_bound(mid) + self.first_row;
            let cmp = match range_compare(target_rows, row) {
                Equal => {
                    let cmp = compare(self.seek_key(mid))?;
                    if cmp == Equal {
                        return Ok(Some(mid / 2));
                    }
                    cmp
                }
                cmp => cmp,
            };
            if cmp == Less {
                end = mid
            } else {
                start = mid + 1
            };
            if bias == cmp {
                result = Some(mid / 2);
            }
        }

        Ok(result)
    }

    /// Finds the child `child_index` that contains
    /// `targets[target_indexes.start]`.  If found, some of the following
    /// indexes within `target_indexes` might also be in the same child; this
    /// function counts them as `n_targets` (which is at least 1, counting the
    /// initial target).  Returns `Some((child_index, n_targets))`.
    ///
    /// `tmp_key` and `start` are temporary storage.
    unsafe fn find_next<K: DataTrait + ?Sized, I>(
        &self,
        targets: &I,
        mut target_indexes: Range<usize>,
        tmp_key: &mut K,
        start: &mut usize,
    ) -> Option<(usize, usize)>
    where
        I: Index<usize, Output = K> + ?Sized,
    {
        // SAFETY: The midpoint selects an existing child. Both bounds have the scratch key's type.
        unsafe {
            let start_index = target_indexes.next().unwrap();
            let mut end = self.n_children();
            while *start < end {
                let mid = start.midpoint(end);
                self.get_bound(mid * 2, tmp_key);
                if &targets[start_index] < tmp_key {
                    end = mid;
                } else {
                    *start = mid + 1;
                    self.get_bound(mid * 2 + 1, tmp_key);
                    if &targets[start_index] <= tmp_key {
                        let n = 1 + target_indexes
                            .take_while(|i| &targets[*i] <= tmp_key)
                            .count();
                        return Some((mid, n));
                    }
                }
            }
            None
        }
    }

    fn n_children(&self) -> usize {
        self.child_offsets.count
    }

    fn last_bound_index(&self) -> usize {
        self.n_children() * 2 - 1
    }
}

impl Debug for IndexBlock {
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        write!(
            f,
            "IndexBlock {{ first_row: {}, child_type: {:?}, children = {{",
            self.first_row, self.child_type
        )?;
        for i in 0..self.n_children() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(
                f,
                " [{i}] = {{ rows: {:?}, location: {:?} }}",
                self.get_rows(i),
                self.get_child_location(i),
            )?;
        }
        write!(f, " }}")
    }
}

impl CacheEntry for FileTrailer {
    fn cost(&self) -> usize {
        size_of::<FileTrailer>()
    }
}

impl FileTrailer {
    fn from_raw(raw: Arc<FBuf>, location: BlockLocation) -> Result<Self, Error> {
        Self::read_le(&mut io::Cursor::new(raw.as_slice())).map_err(|e| {
            Error::Corruption(CorruptionError::Binrw {
                location,
                block_type: "trailer",
                inner: e.to_string(),
            })
        })
    }
    fn new(
        cache: fn() -> Option<Arc<BufferCache>>,
        file_handle: &dyn FileReader,
        location: BlockLocation,
        stats: &AtomicCacheStats,
    ) -> Result<Arc<FileTrailer>, Error> {
        let start = Instant::now();
        let cache = cache().expect("Should have a buffer cache");
        let (access, entry) = match cache.get(file_handle, location) {
            Some(entry) => {
                let entry = entry
                    .downcast()
                    .ok_or(Error::Corruption(CorruptionError::BadBlockType(location)))?;
                (CacheAccess::Hit, entry)
            }
            None => {
                let block = file_handle.read_block(location)?;
                let entry = Arc::new(Self::from_raw(block, location)?);
                cache.insert(file_handle.file_id(), location.offset, entry.clone());
                (CacheAccess::Miss, entry)
            }
        };
        stats.record(access, start.elapsed(), location);
        Ok(entry)
    }
}

/// A column in a storage file.
#[derive(Debug, SizeOf)]
struct Column {
    root: Option<TreeNode>,
    n_rows: u64,
}

impl Column {
    fn new(info: &FileTrailerColumn) -> Result<Self, Error> {
        let FileTrailerColumn {
            node_offset,
            node_size,
            node_type,
            n_rows,
        } = *info;
        let root = if n_rows != 0 {
            let location = match BlockLocation::new(node_offset, node_size as usize) {
                Ok(location) => location,
                Err(_) => {
                    return Err(Error::Corruption(CorruptionError::InvalidColumnRoot {
                        node_offset,
                        node_size,
                    }));
                }
            };
            Some(TreeNode {
                location,
                node_type,
                rows: 0..n_rows,
            })
        } else {
            None
        };
        Ok(Self { root, n_rows })
    }
}

/// Blocks asked for ahead of need that have not yet reached the cache.
///
/// A cursor that catches up with its own read-ahead waits here for the block
/// rather than reading it a second time, and a synchronous read claims its
/// block here first, so that a read-ahead issued a moment later skips it.
/// Either way a block crosses the device once.
#[derive(Default)]
struct InFlight {
    offsets: Mutex<HashSet<u64>>,
    landed: Condvar,
}

/// What [`InFlight::wait_for`] found.
enum Waited {
    /// No read of the block was under way.
    Nothing,
    /// The read under way finished.
    Landed,
    /// The read under way did not finish in time.  The caller reads the block
    /// itself, so a read-ahead that never completes costs a duplicate read
    /// rather than a hang.
    TimedOut,
}

impl InFlight {
    /// Claims `offset` for the caller to read.
    ///
    /// # Arguments
    ///
    /// * `offset` - the block offset the caller means to read.
    ///
    /// # Returns
    ///
    /// True if the caller now owns the read, and false if another read of the
    /// same offset is already under way, in which case the caller should leave
    /// it alone.
    fn claim(&self, offset: u64) -> bool {
        self.offsets.lock().unwrap().insert(offset)
    }

    /// Marks the read of the block at `offset` as finished, and wakes every
    /// thread waiting for a block.
    ///
    /// The read has either put the block in the cache or failed.  A woken
    /// waiter looks in the cache again and reads the block itself if it is not
    /// there.  Waiters for different blocks share one condition variable, so
    /// all of them wake and each checks its own block.
    ///
    /// # Arguments
    ///
    /// * `offset` - the offset of the block whose read finished.
    fn release(&self, offset: u64) {
        self.offsets.lock().unwrap().remove(&offset);
        self.landed.notify_all();
    }

    fn wait_for(&self, offset: u64) -> Waited {
        const PATIENCE: Duration = Duration::from_secs(5);

        let mut offsets = self.offsets.lock().unwrap();
        if !offsets.contains(&offset) {
            return Waited::Nothing;
        }
        let deadline = Instant::now() + PATIENCE;
        while offsets.contains(&offset) {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                return Waited::TimedOut;
            };
            offsets = self.landed.wait_timeout(offsets, left).unwrap().0;
        }
        Waited::Landed
    }
}

/// A claim on a block being read, released when dropped, so that an error or a
/// panic on the reading path cannot leave the block claimed forever.
struct Claim {
    in_flight: Arc<InFlight>,
    offset: u64,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.in_flight.release(self.offset);
    }
}

/// Encapsulates storage and a file handle.
#[derive(SizeOf)]
struct ImmutableFileRef {
    cache: fn() -> Option<Arc<BufferCache>>,
    #[size_of(skip)]
    file_handle: Arc<dyn FileReader>,
    compression: Option<Compression>,
    stats: AtomicCacheStats,
    version: u32,
    #[size_of(skip)]
    in_flight: Arc<InFlight>,
}

impl Debug for ImmutableFileRef {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "ImmutableFileRef({:?})", self.file_handle)
    }
}
impl Drop for ImmutableFileRef {
    fn drop(&mut self) {
        if Arc::strong_count(&self.file_handle) == 1
            && let Some(cache) = (self.cache)()
        {
            cache.evict(&*self.file_handle);
        }
    }
}

impl ImmutableFileRef {
    fn new(
        cache: fn() -> Option<Arc<BufferCache>>,
        file_handle: Arc<dyn FileReader>,
        compression: Option<Compression>,
        stats: AtomicCacheStats,
        version: u32,
    ) -> Self {
        Self {
            cache,
            file_handle,
            compression,
            stats,
            version,
            in_flight: Arc::default(),
        }
    }

    fn cache(&self) -> Arc<BufferCache> {
        (self.cache)().expect("Should have a buffer cache")
    }

    #[cfg(test)]
    pub fn evict(&self) {
        self.cache().evict(&*self.file_handle);
    }

    pub fn read_block(&self, location: BlockLocation) -> Result<Arc<FBuf>, Error> {
        decompress(
            self.compression,
            location,
            self.file_handle.read_block(location)?,
        )
    }
}

/// Upper bound on a block's decompressed size, used to reject a corrupt length
/// prefix before it is turned into an allocation.
const MAX_DECOMPRESSED_LEN: usize = 1 << 30;

fn decompress(
    compression: Option<Compression>,
    location: BlockLocation,
    raw: Arc<FBuf>,
) -> Result<Arc<FBuf>, Error> {
    let raw = if let Some(compression) = compression {
        let compressed_len = u32::from_le_bytes(raw[..4].try_into().unwrap()) as usize;
        let Some(compressed) = raw[4..].get(..compressed_len) else {
            return Err(CorruptionError::BadCompressedLen {
                location,
                compressed_len,
                max_compressed_len: raw.len() - 4,
            }
            .into());
        };
        let framed = |location| -> Result<(usize, &[u8]), Error> {
            let Some(len_bytes) = compressed.get(..4) else {
                return Err(CorruptionError::BadDecompressedLen {
                    location,
                    length: 0,
                    max_length: MAX_DECOMPRESSED_LEN,
                }
                .into());
            };
            let length = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
            if length > MAX_DECOMPRESSED_LEN {
                return Err(CorruptionError::BadDecompressedLen {
                    location,
                    length,
                    max_length: MAX_DECOMPRESSED_LEN,
                }
                .into());
            }
            Ok((length, &compressed[4..]))
        };

        match compression {
            Compression::Snappy => {
                let decompressed_len = decompress_len(compressed).map_err(|error| {
                    Error::Corruption(CorruptionError::Snappy { location, error })
                })?;
                let mut decompressed = FBuf::with_capacity(decompressed_len);
                decompressed.resize(decompressed_len, 0);
                match Decoder::new().decompress(compressed, decompressed.as_mut_slice()) {
                    Ok(n) if n == decompressed_len => {}
                    Ok(n) => {
                        return Err(CorruptionError::UnexpectedDecompressionLength {
                            location,
                            length: n,
                            expected_length: decompressed_len,
                        }
                        .into());
                    }
                    Err(error) => return Err(CorruptionError::Snappy { location, error }.into()),
                }
                Arc::new(decompressed)
            }
            Compression::Lz4 => {
                let (decompressed_len, payload) = framed(location)?;
                let mut decompressed = FBuf::with_capacity(decompressed_len);
                decompressed.resize(decompressed_len, 0);
                match lz4_flex::block::decompress_into(payload, decompressed.as_mut_slice()) {
                    Ok(n) if n == decompressed_len => {}
                    Ok(n) => {
                        return Err(CorruptionError::UnexpectedDecompressionLength {
                            location,
                            length: n,
                            expected_length: decompressed_len,
                        }
                        .into());
                    }
                    Err(error) => {
                        return Err(CorruptionError::Lz4 {
                            location,
                            error: error.to_string(),
                        }
                        .into());
                    }
                }
                Arc::new(decompressed)
            }
            Compression::Zstd => {
                let (decompressed_len, payload) = framed(location)?;
                let mut decompressed = FBuf::with_capacity(decompressed_len);
                decompressed.resize(decompressed_len, 0);
                match zstd::bulk::decompress_to_buffer(payload, decompressed.as_mut_slice()) {
                    Ok(n) if n == decompressed_len => {}
                    Ok(n) => {
                        return Err(CorruptionError::UnexpectedDecompressionLength {
                            location,
                            length: n,
                            expected_length: decompressed_len,
                        }
                        .into());
                    }
                    Err(error) => {
                        return Err(CorruptionError::Zstd {
                            location,
                            error: error.to_string(),
                        }
                        .into());
                    }
                }
                Arc::new(decompressed)
            }
        }
    } else {
        raw
    };
    let computed_checksum = crc32c(&raw[4..]);
    let checksum = u32::from_le_bytes(raw[..4].try_into().unwrap());
    if checksum != computed_checksum {
        return Err(CorruptionError::InvalidChecksum {
            location,
            magic: raw[4..8].try_into().unwrap(),
            checksum,
            computed_checksum,
        }
        .into());
    }
    Ok(raw)
}

fn parse_filter_block<T: for<'a> BinRead<Args<'a> = ()>>(
    block: &FBuf,
    location: BlockLocation,
    block_type: &'static str,
) -> Result<T, Error> {
    T::read_le(&mut io::Cursor::new(block.as_slice())).map_err(|e| {
        Error::Corruption(CorruptionError::Binrw {
            location,
            block_type,
            inner: e.to_string(),
        })
    })
}

/// Reads the first `size` bytes of the block at `location`.
///
/// `size` is rounded up to the 512-byte granularity the storage layer reads at,
/// and clamped to the block, so the result may be longer than asked for and is
/// never longer than the block.
fn read_block_prefix(
    file_handle: &dyn FileReader,
    location: BlockLocation,
    size: usize,
) -> Result<Arc<FBuf>, Error> {
    read_block_range(file_handle, location, 0, size).map(|(bytes, _)| bytes)
}

/// Reads bytes `start..end` of the block at `location`.
///
/// The storage layer reads whole 512-byte sectors, so this reads the sectors
/// that cover the range, clamped to the block, and returns them with the
/// offset of `start` within them.
fn read_block_range(
    file_handle: &dyn FileReader,
    location: BlockLocation,
    start: usize,
    end: usize,
) -> Result<(Arc<FBuf>, usize), Error> {
    let first = start / 512 * 512;
    let last = end.next_multiple_of(512).min(location.size);
    let sectors = if first == 0 && last == location.size {
        location
    } else {
        BlockLocation::new(location.offset + first as u64, last - first)
            .expect("512-aligned by construction")
    };
    Ok((file_handle.read_block(sectors)?, start - first))
}

/// Decodes little-endian 64-bit words.
fn le_words(bytes: &[u8]) -> impl ExactSizeIterator<Item = u64> + '_ {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|word| u64::from_le_bytes(*word))
}

/// The whole block, reusing `head` when it already holds all of it.
fn whole_block(
    file_handle: &dyn FileReader,
    location: BlockLocation,
    head: &Arc<FBuf>,
) -> Result<Arc<FBuf>, Error> {
    if head.len() >= location.size {
        return Ok(head.clone());
    }
    Ok(file_handle.read_block(location)?)
}

/// Reads module `index` of the Bloom filter block at `location`, whose module
/// 0 starts `data_offset` bytes into the block.
///
/// This is how a filter that dropped modules under memory pressure gets them
/// back. It reads only the sectors that hold the module.
pub(crate) fn read_bloom_filter_module(
    file: &dyn FileReader,
    location: BlockLocation,
    data_offset: usize,
    words_per_module: u32,
    index: u32,
) -> Result<Arc<[u64]>, Error> {
    let module_bytes = words_per_module as usize * 8;
    let start = data_offset + index as usize * module_bytes;
    let end = start + module_bytes;
    if end > location.size {
        return Err(Error::Corruption(CorruptionError::InvalidFilterEncoding {
            location,
            kind: "bloom filter module",
            inner: format!(
                "module {index} ends at byte {end}, past the {}-byte block",
                location.size
            ),
        }));
    }
    let (bytes, skip) = read_block_range(file, location, start, end)?;
    Ok(le_words(&bytes[skip..skip + module_bytes]).collect())
}

/// Lets a Bloom filter read its modules back from `file` later.
fn attach_module_handle(
    filter: &mut Option<BatchKeyFilter>,
    file: &Arc<dyn FileReader>,
    location: Option<BlockLocation>,
) {
    if let (Some(BatchKeyFilter::Bloom(bloom)), Some(location)) = (filter.as_mut(), location) {
        let data_offset = bloom_filter_data_offset(bloom.layout().total_modules());
        bloom.set_module_handle(BloomFilterModuleHandle::File {
            file: Arc::downgrade(file),
            location,
            data_offset,
        });
    }
}

/// Reads a membership filter block.
///
/// Returns `None` when the current false positive rate asks for no Bloom filter
/// at all, in which case the block is read but nothing is kept resident.
fn read_filter_block(
    file_handle: &dyn FileReader,
    location: BlockLocation,
    first_key: Option<&DynData>,
) -> Result<Option<BatchKeyFilter>, Error> {
    // Reading the header before the modules only pays off when the configured
    // rate can drop some of them. When it cannot, that first read would be
    // spent learning there is nothing to skip, and every byte gets read
    // anyway, so take the block in one call instead.
    let rate = bloom_false_positive_rate();
    let max_modules = bloom_filter_max_modules();
    let head_bytes = if rate_can_evict(rate)
        || max_modules.is_some_and(|max_modules| max_modules < modules_for_rate(rate))
    {
        512
    } else {
        location.size
    };
    let head = read_block_prefix(file_handle, location, head_bytes)?;
    if head.len() < 8 {
        return Err(Error::Corruption(CorruptionError::InvalidFilterEncoding {
            location,
            kind: "unknown",
            inner: format!("block too short: {} bytes", head.len()),
        }));
    }

    let mut magic = [0u8; 4];
    magic.copy_from_slice(&head[4..8]);

    match magic {
        BLOOM_FILTER_BLOCK_MAGIC => {
            // A legacy block is one module and records no bits set, so the
            // module limit cannot apply before the read. It is read whole,
            // and the manager trims it when it enrolls.
            let block = whole_block(file_handle, location, &head)?;
            let block: BloomFilterBlock = parse_filter_block(&block, location, "bloom filter")?;
            Ok(BatchKeyFilter::deserialize_bloom(
                block.num_hashes,
                block.data,
                rate,
            ))
        }
        MODULAR_BLOOM_FILTER_BLOCK_MAGIC => {
            let bad = |e: String| {
                Error::Corruption(CorruptionError::InvalidFilterEncoding {
                    location,
                    kind: "modular bloom",
                    inner: e,
                })
            };

            // The header records the layout and the bits set in every module,
            // so the rate any prefix of them would give is known before a
            // single module is read. It fits the sector in hand at every module
            // count the writer emits; a file claiming more needs the block.
            let front: ModularBloomFilterHeader =
                match parse_filter_block(&head, location, "modular bloom filter") {
                    Ok(front) => front,
                    Err(_) => {
                        let block = whole_block(file_handle, location, &head)?;
                        parse_filter_block(&block, location, "modular bloom filter")?
                    }
                };
            let layout = ModuleLayout::new(
                front.total_modules,
                u32::try_from(front.words_per_module).map_err(|_| {
                    bad(format!(
                        "words_per_module {} exceeds the u32 a module is sized in",
                        front.words_per_module
                    ))
                })?,
                front.hashes_per_module,
            )
            .map_err(|e| bad(e.to_string()))?;
            let density = ModuleDensity::new(front.set_bits);

            // Under memory pressure, the manager would trim the filter as
            // soon as it enrolls, so read only what it keeps.
            let Some(resident) = modules_to_load(&layout, &density, rate, max_modules) else {
                return Ok(None);
            };

            // Read the header plus the modules residency asks for, and stop.
            let front_len = ModularBloomFilterHeader::len_for(front.total_modules);
            let wanted = front_len + resident as usize * layout.bytes_per_module();
            let bytes = if wanted <= head.len() {
                head
            } else {
                read_block_prefix(file_handle, location, wanted)?
            };
            if bytes.len() < wanted {
                return Err(bad(format!(
                    "block holds {} bytes, {resident} modules need {wanted}",
                    bytes.len()
                )));
            }

            let modules = bytes[front_len..wanted]
                .chunks_exact(layout.bytes_per_module())
                .map(|module| le_words(module).collect());
            Ok(BatchKeyFilter::from_modular(layout, modules, density))
        }
        ROARING_BITMAP_FILTER_BLOCK_MAGIC => {
            let block = whole_block(file_handle, location, &head)?;
            let block: RoaringBitmapFilterBlock =
                parse_filter_block(&block, location, "roaring bitmap filter")?;
            let first_key = first_key.ok_or_else(|| {
                Error::Corruption(CorruptionError::InvalidFilterEncoding {
                    location,
                    kind: "roaring bitmap",
                    inner: "roaring bitmap filter requires the batch's first key".to_string(),
                })
            })?;
            BatchKeyFilter::deserialize_roaring_u32(&block.data, first_key)
                .map(Some)
                .map_err(|e| {
                    Error::Corruption(CorruptionError::InvalidFilterEncoding {
                        location,
                        kind: "roaring bitmap",
                        inner: e.to_string(),
                    })
                })
        }
        magic => Err(Error::Corruption(
            CorruptionError::UnknownFilterBlockMagic { location, magic },
        )),
    }
}

/// Layer file column specification.
///
/// A column specification must take the form `K0, A0, N0`, where `(K0, A0)` is
/// the first column's key and auxiliary data types.  If there is only one
/// column, `N0` is `()`; otherwise, it is `(K1, A1, N1)`, where `(K1, A1)` is
/// the second column's key and auxiliary data types.  If there are only two
/// columns, `N1` is `()`, otherwise it is `(K2, A2, N2)`; and so on.  Thus:
///
/// * For one column, `T` is `(K0, A0, ())`.
///
/// * For two columns, `T` is `(K0, A0, (K1, A1, ()))`.
///
/// * For three columns, `T` is `(K0, A0, (K1, A1, (K2, A2, ())))`.
pub trait ColumnSpec {
    /// Returns the number of columns in this `ColumnSpec`.
    fn n_columns() -> usize;
}

impl ColumnSpec for () {
    fn n_columns() -> usize {
        0
    }
}

impl<K, A, N> ColumnSpec for (&'static K, &'static A, N)
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    N: ColumnSpec,
{
    fn n_columns() -> usize {
        1 + N::n_columns()
    }
}

/// Layer file reader.
///
/// `T` in `Reader<T>` must be a [`ColumnSpec`] that specifies the key and
/// auxiliary data types for all of the columns in the file to be read.
///
/// Use [Reader::rows] to read data.
#[derive(Debug)]
pub struct Reader<T> {
    layer: LayerFile,
    factories: Vec<AnyFactories>,

    /// `fn() -> T` is `Send` and `Sync` regardless of `T`.
    _phantom: PhantomData<fn() -> T>,
}

#[derive(Debug)]
struct LayerFile {
    file: ImmutableFileRef,
    columns: Vec<Column>,
    membership_filter_location: Option<BlockLocation>,
    metadata: BatchMetadata,
}

impl<T> SizeOf for Reader<T>
where
    T: ColumnSpec,
{
    fn size_of_children(&self, context: &mut size_of::Context) {
        self.layer.file.size_of_with_context(context);
        self.layer.columns.size_of_with_context(context);
        context
            .add_vectorlike(
                self.factories.len(),
                self.factories.capacity(),
                size_of::<AnyFactories>(),
            )
            .add_distinct_allocation();
    }
}

/// Reads and validates a layer file's trailer.
///
/// Reading the trailer does not require any factories, so a caller can learn a
/// file's layout from [`read_metadata`] before it picks the factories that
/// decode the file.
///
/// # Arguments
///
/// * `cache` - the buffer cache to use.
/// * `file` - the open file, read from its end.
/// * `stats` - counts the cache accesses this read makes.
///
/// # Returns
///
/// The trailer, or an error if the file is too short, was written by a later version,
/// needs a feature this reader lacks, or records a layout inconsistently.
fn read_trailer(
    cache: fn() -> Option<Arc<BufferCache>>,
    file: &dyn FileReader,
    stats: &AtomicCacheStats,
) -> Result<Arc<FileTrailer>, Error> {
    let file_size = file.get_size()?;
    if file_size < FILE_TRAILER_SIZE as u64 || (file_size % 512) != 0 {
        return Err(CorruptionError::InvalidFileSize(file_size).into());
    }

    let file_trailer = FileTrailer::new(
        cache,
        file,
        BlockLocation::new(file_size - FILE_TRAILER_SIZE as u64, FILE_TRAILER_SIZE).unwrap(),
        stats,
    )?;

    if file_trailer.version < MIN_SUPPORTED_VERSION {
        return Err(CorruptionError::InvalidVersion {
            version: file_trailer.version,
            min_supported_version: MIN_SUPPORTED_VERSION,
        }
        .into());
    }

    if let Some(features) = file_trailer.unsupported_compatible_features() {
        info!(
            "{}: storage file uses unsupported compatible features {features:#x}",
            file.path(),
        );
    }

    if let Some(features) = file_trailer.unknown_incompatible_features() {
        return Err(CorruptionError::UnsupportedIncompatibleFeatures(features).into());
    }

    // The bit and the flag are written together, so if they disagree, the file
    // is corrupted.  In particular, we want to avoid treating a stamped value
    // column as a plain one when the bit is set but the flag is clear.
    let stamp = file_trailer.metadata.value_stamp.is_stamped();
    let bit = file_trailer.has_incompatible_feature(INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN);
    if stamp != bit {
        return Err(CorruptionError::InconsistentValueStamp { bit, stamp }.into());
    }

    Ok(file_trailer)
}

/// Reads only a layer file's metadata.
///
/// # Arguments
///
/// * `cache` - the buffer cache to use.
/// * `storage_backend` - where the file lives.
/// * `path` - the file to read.
///
/// # Returns
///
/// The file's metadata, or an error if its trailer cannot be read.
pub fn read_metadata(
    cache: fn() -> Option<Arc<BufferCache>>,
    storage_backend: &dyn StorageBackend,
    path: &StoragePath,
) -> Result<BatchMetadata, Error> {
    let file = storage_backend.open(path)?;
    let stats = AtomicCacheStats::default();
    Ok(read_trailer(cache, &*file, &stats)?.metadata.clone())
}

impl LayerFile {
    fn attach_filter(&self, filter: &mut Option<BatchKeyFilter>) {
        attach_module_handle(
            filter,
            &self.file.file_handle,
            self.membership_filter_location,
        );
    }

    fn open(
        cache: fn() -> Option<Arc<BufferCache>>,
        file: Arc<dyn FileReader>,
        expected_columns: usize,
    ) -> Result<Self, Error> {
        let stats = AtomicCacheStats::default();
        let file_trailer = read_trailer(cache, &*file, &stats)?;
        let columns: Vec<_> = file_trailer
            .columns
            .iter()
            .map(Column::new)
            .collect::<Result<_, _>>()?;
        if columns.is_empty() {
            return Err(CorruptionError::NoColumns.into());
        }
        if columns.len() != expected_columns {
            return Err(Error::WrongNumberOfColumns {
                actual: columns.len(),
                expected: expected_columns,
            });
        }
        for i in 1..columns.len() {
            let prev_n_rows = columns[i - 1].n_rows;
            let this_n_rows = columns[i].n_rows;
            if this_n_rows < prev_n_rows {
                return Err(CorruptionError::DecreasingRowCount {
                    column: i,
                    prev_n_rows,
                    this_n_rows,
                }
                .into());
            }
        }
        let membership_filter_location = if file_trailer.has_filter64() {
            Some(
                BlockLocation::new(
                    file_trailer.filter_offset64,
                    file_trailer.filter_size64 as usize,
                )
                .map_err(|error: InvalidBlockLocation| {
                    Error::Corruption(CorruptionError::InvalidFilterLocation(error))
                })?,
            )
        } else if file_trailer.filter_offset != 0 {
            Some(
                BlockLocation::new(
                    file_trailer.filter_offset,
                    file_trailer.filter_size as usize,
                )
                .map_err(|error: InvalidBlockLocation| {
                    Error::Corruption(CorruptionError::InvalidFilterLocation(error))
                })?,
            )
        } else {
            None
        };
        Ok(Self {
            file: ImmutableFileRef::new(
                cache,
                file,
                file_trailer.compression,
                stats,
                file_trailer.version,
            ),
            columns,
            membership_filter_location,
            metadata: file_trailer.metadata.clone(),
        })
    }
}

impl<T> Reader<T>
where
    T: ColumnSpec,
{
    /// Creates and returns a new `Reader` for `file`.
    pub(crate) fn new(
        factories: &[&AnyFactories],
        cache: fn() -> Option<Arc<BufferCache>>,
        file: Arc<dyn FileReader>,
    ) -> Result<Self, Error> {
        let (reader, _membership_filter) = Self::new_with_filter(factories, cache, file, None)?;
        Ok(reader)
    }

    pub(crate) fn new_with_filter(
        factories: &[&AnyFactories],
        cache: fn() -> Option<Arc<BufferCache>>,
        file: Arc<dyn FileReader>,
        mut membership_filter: Option<BatchKeyFilter>,
    ) -> Result<(Self, Option<BatchKeyFilter>), Error> {
        assert_eq!(factories.len(), T::n_columns());
        let layer = LayerFile::open(cache, file, T::n_columns())?;
        layer.attach_filter(&mut membership_filter);
        let factories = factories.iter().map(|factory| (*factory).clone()).collect();
        Ok((
            Self {
                layer,
                factories,
                _phantom: PhantomData,
            },
            membership_filter,
        ))
    }

    /// Marks the file of the reader as being part of a checkpoint.
    pub fn mark_for_checkpoint(&self) {
        self.layer.file.file_handle.mark_for_checkpoint();
    }

    /// Instantiates a reader given an existing path.
    pub fn open(
        factories: &[&AnyFactories],
        cache: fn() -> Option<Arc<BufferCache>>,
        storage_backend: &dyn StorageBackend,
        path: &StoragePath,
    ) -> Result<Self, Error> {
        Self::new(factories, cache, storage_backend.open(path)?)
    }

    /// The number of columns in the layer file.
    ///
    /// This is a fixed value for any given `Reader`.
    pub fn n_columns(&self) -> usize {
        T::n_columns()
    }

    /// The number of rows in the given `column`.
    ///
    /// For column 0, this is the number of rows that may be visited with
    /// [`rows`](Self::rows).  In other columns, it is the number of rows that
    /// may be visited in total by calling `next_column()` on each of the rows
    /// in the previous column.
    pub fn n_rows(&self, column: usize) -> u64 {
        self.layer.columns[column].n_rows
    }

    /// Returns the storage path for the underlying object.
    pub fn path(&self) -> &StoragePath {
        self.layer.file.file_handle.path()
    }

    /// Returns the size of the underlying file in bytes.
    pub fn byte_size(&self) -> Result<u64, Error> {
        Ok(self.layer.file.file_handle.get_size()?)
    }

    /// Evict this file from the cache.
    #[cfg(test)]
    pub fn evict(&self) {
        self.layer.file.evict();
    }

    /// Returns the cache statistics for this file.  The statistics are specific
    /// to this file's cache behavior for reads.
    pub fn cache_stats(&self) -> CacheStats {
        self.layer.file.stats.read()
    }

    /// Returns the `FileReader` embedded in this `Reader`.
    pub fn file_handle(&self) -> &Arc<dyn FileReader> {
        &self.layer.file.file_handle
    }

    /// Returns additional metadata added to the file by the writer.
    pub fn metadata(&self) -> &BatchMetadata {
        &self.layer.metadata
    }
}

impl<K, A, N> Reader<(&'static K, &'static A, N)>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    (&'static K, &'static A, N): ColumnSpec,
{
    /// Reads and deserializes the per-batch membership filter, if present.
    ///
    /// A roaring filter also needs the batch's first key to locate the base
    /// of its offsets, so the returned filter can be queried directly.
    pub fn membership_filter(&self) -> Result<Option<BatchKeyFilter>, Error> {
        let key_range = self.key_range()?;
        let first_key = key_range.as_ref().map(|(min, _)| min.as_ref().as_data());
        let mut filter = self
            .layer
            .membership_filter_location
            .map(|location| read_filter_block(&*self.layer.file.file_handle, location, first_key))
            .transpose()?
            .flatten();
        self.layer.attach_filter(&mut filter);
        Ok(filter)
    }

    pub(crate) fn open_with_filter(
        factories: &[&AnyFactories],
        cache: fn() -> Option<Arc<BufferCache>>,
        storage_backend: &dyn StorageBackend,
        path: &StoragePath,
    ) -> Result<(Self, Option<BatchKeyFilter>), Error> {
        let reader = Self::open(factories, cache, storage_backend, path)?;
        let membership_filter = reader.membership_filter()?;
        Ok((reader, membership_filter))
    }

    /// Returns the min and max keys stored in column 0.
    ///
    /// The bounds are loaded from the root node when first requested and can
    /// then be cached by higher-level batch types.
    pub fn key_range(&self) -> Result<Option<(Box<K>, Box<K>)>, Error> {
        let Some(root) = self.layer.columns[0].root.as_ref() else {
            return Ok(None);
        };

        let factories = self.factories[0].factories::<K, A>();
        Ok(Some(root.key_range(&self.layer.file, &factories)?))
    }

    /// Returns a [`RowGroup`] for all of the rows in column 0.
    pub fn rows(&self) -> RowGroup<'_, K, A, N, (&'static K, &'static A, N)> {
        RowGroup::new(self, 0, 0..self.layer.columns[0].n_rows)
    }

    /// Returns a [`BulkRows`] for column 0.
    pub fn bulk_rows(&self) -> Result<BulkRows<'_, K, A, N, (&'static K, &'static A, N)>, Error> {
        BulkRows::new(self, 0)
    }
}

impl<K, A> Reader<(&'static K, &'static A, ())>
where
    K: DataTrait + ?Sized,
    A: WeightTrait + ?Sized,
{
    /// Returns a [`FetchZSet`], which will subset this reader to just the rows
    /// in colunn 0 whose keys are in `keys` (which must be sorted) and return
    /// it as a Z-set, treating auxiliary values as weights.
    pub(crate) fn fetch_zset<'a, 'b>(
        &'a self,
        keys: FilteredKeys<'b, K>,
    ) -> Result<FetchZSet<'a, 'b, K, A>, Error> {
        FetchZSet::new(self, keys)
    }
}

impl<K0, A0, K1, A1> Reader<(&'static K0, &'static A0, (&'static K1, &'static A1, ()))>
where
    K0: DataTrait + ?Sized,
    A0: DataTrait + ?Sized,
    K1: DataTrait + ?Sized,
    A1: WeightTrait + ?Sized,
{
    /// Returns a [`FetchIndexedZSet`], which will build an indexed Z-set from
    /// this reader containing just the rows whose keys are in `keys` (which
    /// must be sorted).
    pub(crate) fn fetch_indexed_zset<'a, 'b>(
        &'a self,
        keys: FilteredKeys<'b, K0>,
    ) -> Result<FetchIndexedZSet<'a, 'b, K0, A0, K1, A1>, Error> {
        FetchIndexedZSet::new(self, keys)
    }
}

/// A `DynVec`, possibly filtered by a higher-level exact-seek filter chain.
pub(crate) struct FilteredKeys<'a, K>
where
    K: DataTrait + ?Sized,
{
    queried_keys: &'a DynVec<K>,
    filter_pass_keys: Option<Vec<usize>>,
}

impl<'a, K> FilteredKeys<'a, K>
where
    K: DataTrait + ?Sized,
{
    pub(crate) fn all(queried_keys: &'a DynVec<K>) -> Self {
        Self {
            queried_keys,
            filter_pass_keys: None,
        }
    }

    pub(crate) fn with_filter_pass_keys(
        queried_keys: &'a DynVec<K>,
        filter_pass_keys: Option<Vec<usize>>,
    ) -> Self {
        Self {
            queried_keys,
            filter_pass_keys,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match &self.filter_pass_keys {
            Some(filter_pass_keys) => filter_pass_keys.len(),
            None => self.queried_keys.len(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<K> Index<usize> for FilteredKeys<'_, K>
where
    K: DataTrait + ?Sized,
{
    type Output = K;

    fn index(&self, index: usize) -> &Self::Output {
        match &self.filter_pass_keys {
            Some(filter_pass_keys) => &self.queried_keys[filter_pass_keys[index]],
            None => &self.queried_keys[index],
        }
    }
}

/// A sorted, indexed group of unique rows in a [`Reader`].
///
/// Column 0 in a layer file has a single [`RowGroup`] that includes all of the
/// rows in column 0.  This row group, obtained with [`Reader::rows`], is empty
/// if the layer file is empty.
///
/// Row groups for other columns are obtained by first obtaining a [`Cursor`]
/// for a row in column 0 and calling [`Cursor::next_column`] to get its row
/// group in column 1, and then repeating as many times as necessary to get to
/// the desired column.
pub struct RowGroup<'a, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    reader: &'a Reader<T>,
    factories: Factories<K, A>,
    column: usize,
    rows: Range<u64>,
    read_ahead: ReadAhead,
    _phantom: PhantomData<fn(&K, &A, N)>,
}

/// How far a cursor reads ahead of its position, in data blocks.
///
/// Zero unless the cursor declared a sequential walk; see [`AccessHint`].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct ReadAhead {
    blocks: usize,
}

impl ReadAhead {
    const OFF: Self = Self { blocks: 0 };

    fn for_hint(hint: AccessHint) -> Self {
        match hint {
            AccessHint::Unknown => Self::OFF,
            AccessHint::Sequential => Self {
                blocks: Runtime::with_dev_tweaks(|tweaks| tweaks.layer_file_read_ahead_blocks())
                    as usize,
            },
        }
    }
}

impl<K, A, N, T> Clone for RowGroup<'_, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            reader: self.reader,
            factories: self.factories.clone(),
            column: self.column,
            rows: self.rows.clone(),
            read_ahead: self.read_ahead,
            _phantom: PhantomData,
        }
    }
}

impl<K, A, N, T> Debug for RowGroup<'_, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        write!(f, "RowGroup(column={}, rows={:?})", self.column, self.rows)
    }
}

impl<'a, K, A, N, T> RowGroup<'a, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    T: ColumnSpec,
{
    fn new(reader: &'a Reader<T>, column: usize, rows: Range<u64>) -> Self {
        Self {
            reader,
            factories: reader.factories[column].factories(),
            column,
            rows,
            read_ahead: ReadAhead::OFF,
            _phantom: PhantomData,
        }
    }

    /// Tells the cursors made from this row group how they will be moved, so
    /// that a sequential walk reads its blocks ahead of itself.  Cursors made
    /// from this row group's later columns inherit it.
    ///
    /// # Arguments
    ///
    /// * `hint` - how the cursors will be moved; see [`AccessHint`].
    pub fn with_hint(mut self, hint: AccessHint) -> Self {
        self.read_ahead = ReadAhead::for_hint(hint);
        self
    }

    fn with_read_ahead(mut self, read_ahead: ReadAhead) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    fn find_path(
        &self,
        compare: &mut impl FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
        bias: Ordering,
    ) -> Result<Option<Path>, Error> {
        Path::best_match(
            &self.reader.layer.file,
            self.reader.layer.columns[self.column].root.as_ref(),
            &self.rows,
            compare,
            bias,
        )
    }

    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    unsafe fn cursor(&self, position: Position) -> Cursor<'a, K, A, N, T> {
        let mut key = self.factories.key_factory.default_box();
        // SAFETY: The position belongs to this column and its factory allocated the destination key.
        unsafe { position.key(&self.factories, &mut key) };
        Cursor {
            row_group: self.clone(),
            key,
            position,
            scratch: None,
        }
    }

    /// Returns `true` if the row group contains no rows.
    ///
    /// The row group for column 0 is empty if and only if the layer file is
    /// empty.  A row group obtained from [`Cursor::next_column`] is never
    /// empty.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Returns the number of rows in the row group.
    pub fn len(&self) -> u64 {
        self.rows.end - self.rows.start
    }

    /// Find the first row whose key matches the comparator.
    ///
    /// The comparator follows [Cursor::advance_to_first_ge]'s ordering contract.
    /// The result holds the row number, owned block and archived item offset.
    #[cfg(feature = "native-abi")]
    pub fn locate_first_with(
        &self,
        mut compare: impl FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    ) -> Result<Option<(u64, Arc<FBuf>, usize)>, Error> {
        Ok(self.find_path(&mut compare, Less)?.map(|path| {
            let item = path
                .data
                .seek_key((path.row - path.data.first_row) as usize);
            (path.row, item.block.clone(), item.offset)
        }))
    }

    /// Returns a cursor for just before the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn before(&self) -> Cursor<'a, K, A, N, T> {
        unsafe { self.cursor(Position::Before) }
    }

    /// Return a cursor for just after the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn after(&self) -> Cursor<'a, K, A, N, T> {
        unsafe { self.cursor(Position::After { hint: None }) }
    }

    /// Return a cursor for the first row in the row group, or just after the
    /// row group if it is empty.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn first(&self) -> Result<Cursor<'a, K, A, N, T>, Error> {
        let position = if self.is_empty() {
            Position::After { hint: None }
        } else {
            Position::for_row(self, self.rows.start)?
        };
        Ok(unsafe { self.cursor(position) })
    }

    /// Return a cursor for the first row in the row group, or just after the
    /// row group if it is empty, using `hint` as an internal starting point for
    /// searching the B-tree. For best performance, use a `hint` near the first
    /// row in the row group (but the result will be correct regardless of
    /// `hint`).
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn first_with_hint(
        &self,
        hint: &Cursor<'a, K, A, N, T>,
    ) -> Result<Cursor<'a, K, A, N, T>, Error> {
        let position = if self.is_empty() {
            Position::After { hint: None }
        } else {
            Position::for_row_from_hint(self, &hint.position, self.rows.start)?
        };
        Ok(unsafe { self.cursor(position) })
    }

    /// Return a cursor for the last row in the row group, or just after the
    /// row group if it is empty.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn last(&self) -> Result<Cursor<'a, K, A, N, T>, Error> {
        let position = if self.is_empty() {
            Position::After { hint: None }
        } else {
            Position::for_row(self, self.rows.end - 1)?
        };
        Ok(unsafe { self.cursor(position) })
    }

    /// If `row` is less than the number of rows in the row group, returns a
    /// cursor for that row; otherwise, returns a cursor for just after the row
    /// group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub fn nth(&self, row: u64) -> Result<Cursor<'a, K, A, N, T>, Error> {
        let position = if row < self.len() {
            Position::for_row(self, self.rows.start + row)?
        } else {
            Position::After { hint: None }
        };
        Ok(unsafe { self.cursor(position) })
    }

    /// Returns a row group for a subset of the rows in this one.
    pub fn subset<B>(&self, range: B) -> Self
    where
        B: RangeBounds<u64>,
    {
        let start = match range.start_bound() {
            Bound::Included(&index) => index,
            Bound::Excluded(&index) => index + 1,
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&index) => index + 1,
            Bound::Excluded(&index) => index,
            Bound::Unbounded => self.len(),
        };
        let subset = start..end;

        let start = self.rows.start + subset.start;
        let end = start + (subset.end - subset.start);
        Self {
            rows: start..end,
            factories: self.factories.clone(),
            ..*self
        }
    }
}

/// Trait for equality comparisons that might fail due to an I/O error.
pub trait FallibleEq {
    /// Compares `self` to `other` and returns whether they are equal, with
    /// the possibility of failure due to an I/O error.
    fn equals(&self, other: &Self) -> Result<bool, Error>;
}

impl<K, A, N> FallibleEq for Reader<(&'static K, &'static A, N)>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    (&'static K, &'static A, N): ColumnSpec,
    for<'a> RowGroup<'a, K, A, N, (&'static K, &'static A, N)>: FallibleEq,
{
    fn equals(&self, other: &Self) -> Result<bool, Error> {
        self.rows().equals(&other.rows())
    }
}

impl<'a, K, A, T> FallibleEq for RowGroup<'a, K, A, (), T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    T: ColumnSpec,
{
    fn equals(&self, other: &Self) -> Result<bool, Error> {
        if self.len() != other.len() {
            return Ok(false);
        }
        let mut sc: Cursor<'a, _, _, _, _> = unsafe { self.clone().first() }?;
        let mut oc: Cursor<'a, _, _, _, _> = unsafe { other.clone().first() }?;

        while sc.has_value() {
            if unsafe { sc.archived_item() != oc.archived_item() } {
                return Ok(false);
            }
            unsafe { sc.move_next() }?;
            unsafe { oc.move_next() }?;
        }
        Ok(true)
    }
}

impl<'a, K, A, NK, NA, NN, T> FallibleEq for RowGroup<'a, K, A, (&'static NK, &'static NA, NN), T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    NK: DataTrait + ?Sized,
    NA: DataTrait + ?Sized,
    T: ColumnSpec,
    RowGroup<'a, NK, NA, NN, T>: FallibleEq,
{
    fn equals(&self, other: &Self) -> Result<bool, Error> {
        if self.len() != other.len() {
            return Ok(false);
        }
        let mut sc = unsafe { self.clone().first() }?;
        let mut oc = unsafe { other.clone().first() }?;
        while sc.has_value() {
            if unsafe { sc.archived_item() != oc.archived_item() } {
                return Ok(false);
            }
            if !sc.next_column()?.equals(&oc.next_column()?)? {
                return Ok(false);
            }
            unsafe { sc.move_next() }?;
            unsafe { oc.move_next() }?;
        }
        Ok(true)
    }
}

/// A cursor for a layer file.
///
/// A cursor traverses a [`RowGroup`].  It can be positioned on a particular row
/// or before or after the row group.  (If the row group is empty, then the
/// cursor can only be before or after the row group.)
pub struct Cursor<'a, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    row_group: RowGroup<'a, K, A, N, T>,
    position: Position,

    /// When `position.has_value()`, this is the deserialized key at that row.
    /// Otherwise, it can have any value.
    key: Box<K>,

    /// Where a predicate seek deserializes each probed key.  Allocated by the
    /// first such seek and kept for the next, so that a seek per input record
    /// does not cost an allocation per record.
    scratch: Option<Box<K>>,
}

impl<K, A, N, T> Clone for Cursor<'_, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    fn clone(&self) -> Self {
        Self {
            row_group: self.row_group.clone(),
            key: clone_box(&self.key),
            position: self.position.clone(),
            // A cache, so the clone allocates its own when it needs one.
            scratch: None,
        }
    }
}

impl<K, A, N, T> Debug for Cursor<'_, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
{
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        write!(f, "Cursor({:?}, {:?})", self.row_group, self.position)
    }
}

impl<'a, K, A, N, T> Cursor<'a, K, A, N, T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    T: ColumnSpec,
{
    /// Moves to the next row in the row group.  If the cursor was previously
    /// before the row group, it moves to the first row; if it was on the last
    /// row, it moves after the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn move_next(&mut self) -> Result<(), Error> {
        self.position.next(&self.row_group)?;
        unsafe { self.position.key(&self.row_group.factories, &mut self.key) };
        Ok(())
    }

    /// Moves to the previous row in the row group.  If the cursor was
    /// previously after the row group, it moves to the last row; if it was
    /// on the first row, it moves before the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn move_prev(&mut self) -> Result<(), Error> {
        self.position.prev(&self.row_group)?;
        unsafe { self.position.key(&self.row_group.factories, &mut self.key) };
        Ok(())
    }

    /// Moves to the first row in the row group.  If the row group is empty,
    /// this has no effect.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn move_first(&mut self) -> Result<(), Error> {
        self.position
            .move_to_row(&self.row_group, self.row_group.rows.start)?;
        unsafe { self.position.key(&self.row_group.factories, &mut self.key) };
        Ok(())
    }

    /// Moves to the last row in the row group.  If the row group is empty,
    /// this has no effect.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn move_last(&mut self) -> Result<(), Error> {
        if !self.row_group.is_empty() {
            self.position
                .move_to_row(&self.row_group, self.row_group.rows.end - 1)?;
            unsafe { self.position.key(&self.row_group.factories, &mut self.key) };
        } else {
            self.position = Position::After { hint: None };
        }
        Ok(())
    }

    /// Moves to row `row`.  If `row >= self.len()`, moves after the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn move_to_row(&mut self, row: u64) -> Result<(), Error> {
        if row < self.row_group.rows.end - self.row_group.rows.start {
            self.position
                .move_to_row(&self.row_group, self.row_group.rows.start + row)?;
            unsafe { self.position.key(&self.row_group.factories, &mut self.key) };
        } else {
            self.position.move_after();
        }
        Ok(())
    }

    /// Returns the key in the current row, or `None` if the cursor is before or
    /// after the row group.
    pub fn key(&self) -> Option<&K> {
        self.has_value().then_some(&*self.key)
    }

    /// Returns the auxiliary data in the current row, or `None` if the cursor
    /// is before or after the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn aux<'b>(&self, aux: &'b mut A) -> Option<&'b mut A> {
        unsafe { self.position.aux(&self.row_group.factories, aux) }
    }

    /// Returns the key and auxiliary data in the current row, or `None` if the
    /// cursor is before or after the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn item<'b>(&self, item: (&'b mut K, &'b mut A)) -> Option<(&'b mut K, &'b mut A)> {
        unsafe { self.position.item(&self.row_group.factories, item) }
    }

    /// Returns archived representation of the key and auxiliary data in the
    /// current row, or `None` if the cursor is before or after the row
    /// group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn archived_item(&self) -> Option<&dyn ArchivedItem<'_, K, A>> {
        // SAFETY: The position uses this row group's factory for the archived item.
        unsafe { self.position.archived_item(&self.row_group.factories) }
    }

    /// Retain the backing block and archived item offset for storage experiments.
    #[cfg(feature = "native-abi")]
    pub fn archived_item_block(&self) -> Option<(Arc<FBuf>, usize)> {
        let path = self.position.path()?;
        let data = &path.data;
        let index = (path.row - data.first_row) as usize;
        Some((data.raw.clone(), data.value_map.get(&data.raw, index)))
    }

    /// Retain the index blocks and archived key offsets along the current path.
    ///
    /// Each entry bounds the child containing the current row. The key offsets
    /// are relative to the retained block.
    #[cfg(feature = "native-abi")]
    pub fn archived_index_bound_blocks(&self) -> Result<Vec<ArchivedIndexBounds>, Error> {
        let Some(path) = self.position.path() else {
            return Ok(Vec::new());
        };
        path.indexes
            .iter()
            .map(|index| {
                let child = index.find_row(path.row)?;
                let key_offsets =
                    [2 * child, 2 * child + 1].map(|bound| index.bounds.get(&index.raw, bound));
                Ok(ArchivedIndexBounds {
                    block: index.raw.clone(),
                    rows: index.get_rows(child),
                    key_offsets: key_offsets.map(|offset| offset as usize),
                })
            })
            .collect()
    }

    /// Returns `true` if the cursor is on a row.
    pub fn has_value(&self) -> bool {
        self.position.has_value()
    }

    /// Returns the number of rows in the cursor's row group.
    pub fn len(&self) -> u64 {
        self.row_group.len()
    }

    /// Returns true if this cursor's row group has no rows.
    pub fn is_empty(&self) -> bool {
        self.row_group.is_empty()
    }

    /// Returns the row number of the current row, as an absolute number
    /// relative to the top of the column rather than the top of the row group.
    /// If the cursor is before the row group or on the first row, returns the
    /// row number of the first row in the row group; if the cursor is after the
    /// row group, returns the row number of the row just after the row group.
    pub fn absolute_position(&self) -> u64 {
        self.position.absolute_position(&self.row_group)
    }

    /// Returns the number of times [`move_next`](Self::move_next) may be called
    /// before the cursor is after the row group.
    pub fn remaining_rows(&self) -> u64 {
        self.position.remaining_rows(&self.row_group)
    }

    /// Moves the cursor forward past rows for which `predicate` returns false,
    /// where `predicate` is a function such that if it is true for a given key,
    /// it is also true for all larger keys.
    ///
    /// This function does not move the cursor if `predicate` is true for the
    /// current row or a previous row.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn seek_forward_until<P>(&mut self, predicate: P) -> Result<(), Error>
    where
        P: Fn(&K) -> bool + Clone,
    {
        // The predicate takes an unarchived key, so every probe deserializes
        // into the cursor's scratch key.  The closure borrows the scratch
        // while the search borrows the position and the key, so the fields
        // are taken apart here rather than going through
        // `Self::advance_to_first_ge`.
        let Self {
            row_group,
            position,
            key,
            scratch,
        } = self;
        let scratch = scratch.get_or_insert_with(|| row_group.factories.key_factory.default_box());
        // SAFETY: the caller's obligation (see `# Safety`) is the one that
        // `Position::advance_to_first_ge` has; the closure itself only calls
        // safe methods on the archived key it is handed.
        unsafe {
            position.advance_to_first_ge(
                row_group,
                &mut |archived: &K::Archived| {
                    archived.deserialize(&mut **scratch);
                    if predicate(&**scratch) { Less } else { Greater }
                },
                &mut **key,
            )
        }
    }

    /// Moves the cursor forward past rows whose keys are less than `target`.
    /// This function does not move the cursor if the current row's key is
    /// greater than or equal to `target`.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn advance_to_value_or_larger(&mut self, target: &K) -> Result<(), Error> {
        // SAFETY: the caller's obligation (see `# Safety`) is the one that
        // `advance_to_first_ge` has.
        unsafe { self.advance_to_first_ge(&mut |archived| archived.cmp_target(target).reverse()) }
    }

    /// Moves the cursor to the first key at least as large as the target.
    ///
    /// `compare` compares the target to each archived key. As keys increase,
    /// its results must progress from [`Greater`] through [`Equal`] to [`Less`].
    /// The cursor stays at its current row if that key already matches.
    ///
    /// # Error handling
    ///
    /// If this returns an error, then the cursor's position might be lost. If
    /// so, then its position is advanced past the end of the row group.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn advance_to_first_ge<C>(&mut self, compare: &mut C) -> Result<(), Error>
    where
        C: FnMut(&K::Archived) -> Ordering,
    {
        // SAFETY: The cursor owns the key for its position and the caller supplies matching archives.
        unsafe {
            self.position
                .advance_to_first_ge(&self.row_group, compare, &mut *self.key)
        }
    }

    /// Seek forward using the stored location of each probed key.
    ///
    /// The comparator receives the same keys as [Self::advance_to_first_ge].
    /// The cursor uses its existing factories to deserialize the selected key.
    ///
    /// # Safety
    ///
    /// The cursor's factories must match the archive types in the file.
    #[cfg(feature = "native-abi")]
    pub unsafe fn advance_to_first_ge_with_locations(
        &mut self,
        mut compare: impl FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    ) -> Result<(), Error> {
        // SAFETY: the caller guarantees the selected key can be deserialized.
        unsafe {
            self.position.advance_to_first_ge_with_locations(
                &self.row_group,
                &mut compare,
                &mut *self.key,
            )
        }
    }

    /// Moves the cursor backward past rows for which `predicate` returns false,
    /// where `predicate` is a function such that if it is true for a given key,
    /// it is also true for all lesser keys.
    ///
    /// This function does not move the cursor if `predicate` is true for the
    /// current row or a previous row.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn seek_backward_until<P>(&mut self, predicate: P) -> Result<(), Error>
    where
        P: Fn(&K) -> bool + Clone,
    {
        // See `seek_forward_until` for the scratch key and the split.
        let Self {
            row_group,
            position,
            key,
            scratch,
        } = self;
        let scratch = scratch.get_or_insert_with(|| row_group.factories.key_factory.default_box());
        // SAFETY: as in `seek_forward_until`: the caller's obligation is the
        // one that `Position::rewind_to_last_le` has, and the closure is
        // safe code.
        unsafe {
            position.rewind_to_last_le(
                row_group,
                &mut |archived: &K::Archived| {
                    archived.deserialize(&mut **scratch);
                    if !predicate(&**scratch) {
                        Less
                    } else {
                        Greater
                    }
                },
                &mut **key,
            )
        }
    }

    /// Moves the cursor backward past rows whose keys are greater than
    /// `target`.  This function does not move the cursor if the current row's
    /// key is less than or equal to `target`.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn rewind_to_value_or_smaller(&mut self, target: &K) -> Result<(), Error>
    where
        K: Ord,
    {
        // SAFETY: the caller's obligation (see `# Safety`) is the one that
        // `rewind_to_last_le` has.
        unsafe { self.rewind_to_last_le(&mut |archived| archived.cmp_target(target).reverse()) }
    }

    /// Moves the cursor to the last key at most as large as the target.
    ///
    /// `compare` compares the target to each archived key using the same
    /// order as [Self::advance_to_first_ge]. The cursor stays at its current
    /// row if that key already matches.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn rewind_to_last_le<C>(&mut self, compare: &mut C) -> Result<(), Error>
    where
        C: FnMut(&K::Archived) -> Ordering,
    {
        unsafe {
            self.position
                .rewind_to_last_le(&self.row_group, compare, &mut *self.key)
        }
    }
}

impl<'a, K, A, NK, NA, NN, T> Cursor<'a, K, A, (&'static NK, &'static NA, NN), T>
where
    K: DataTrait + ?Sized,
    A: DataTrait + ?Sized,
    NK: DataTrait + ?Sized,
    NA: DataTrait + ?Sized,
    T: ColumnSpec,
{
    /// Obtains the row group in the next column associated with the current
    /// row.  If the cursor is on a row, the returned row group will contain at
    /// least one row.  If the cursor is before or after the row group, the
    /// returned row group will be empty.
    ///
    /// This method does not do I/O, but it can report [Error::Corruption].
    pub fn next_column<'b>(&'b self) -> Result<RowGroup<'a, NK, NA, NN, T>, Error> {
        Ok(RowGroup::new(
            self.row_group.reader,
            self.row_group.column + 1,
            self.position.row_group()?,
        )
        .with_read_ahead(self.row_group.read_ahead))
    }
}

/// Owned bytes and offsets of the first and last keys for an index child.
#[cfg(feature = "native-abi")]
pub struct ArchivedIndexBounds {
    /// Backing storage for both keys.
    pub block: Arc<FBuf>,
    /// Absolute rows covered by the index child.
    pub rows: Range<u64>,
    /// Offsets of the first and last key, in that order.
    pub key_offsets: [usize; 2],
}

/// A path from the root of a column to a data block.
struct Path {
    row: u64,
    indexes: Vec<Arc<IndexBlock>>,
    data: Arc<DataBlock>,
}

impl PartialEq for Path {
    fn eq(&self, other: &Self) -> bool {
        self.row == other.row
    }
}

impl Eq for Path {}

impl PartialOrd for Path {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Path {
    fn cmp(&self, other: &Self) -> Ordering {
        self.row.cmp(&other.row)
    }
}

impl Clone for Path {
    fn clone(&self) -> Self {
        Self {
            row: self.row,
            indexes: self.indexes.clone(),
            data: self.data.clone(),
        }
    }
}

/// Asks storage for the data blocks after `child` in `index`, as many as the
/// row group's read-ahead depth, so that a cursor walking forward finds them in
/// the cache when it gets there.  Blocks the cache already holds, or that
/// another read already has in flight, are skipped.
///
/// Each block is its own request rather than one request for all of them:
/// the backend serves the blocks of one request one after another on a single
/// thread, and the point is to have the round trips overlap.
///
/// The completion builds the same cache entry the synchronous path builds,
/// on the thread that did the read, so decompression moves off the worker.
/// An error there is dropped; the synchronous path surfaces it if it is real.
///
/// # Arguments
///
/// * `file` - the source and its read statistics.
/// * `read_ahead` - the number of blocks to read ahead.
/// * `index` - the index block whose children to read.
/// * `child` - the child the cursor is entering; the blocks after it are the ones read.
fn read_ahead(file: &ImmutableFileRef, read_ahead: ReadAhead, index: &IndexBlock, child: usize) {
    let cache = file.cache();
    let last = (child + read_ahead.blocks).min(index.n_children().saturating_sub(1));
    for next in child + 1..=last {
        let Ok(node) = index.get_child(next) else {
            return;
        };
        if cache.get(&*file.file_handle, node.location).is_some()
            || !file.in_flight.claim(node.location.offset)
        {
            continue;
        }
        let claim = Claim {
            in_flight: file.in_flight.clone(),
            offset: node.location.offset,
        };
        // A read-ahead puts its block in the cache before it gives up its
        // claim, so one that finished between the look above and the claim
        // left the block there.
        if cache.get(&*file.file_handle, node.location).is_some() {
            continue;
        }
        file.stats
            .record(CacheAccess::Prefetch, Duration::ZERO, node.location);
        let cache = cache.clone();
        let (file_id, version, compression) =
            (file.file_handle.file_id(), file.version, file.compression);
        file.file_handle.read_async(
            vec![node.location],
            Box::new(move |mut results| {
                let _claim = claim;
                let Some(Ok(raw)) = results.pop() else {
                    return;
                };
                let Ok(block) = decompress(compression, node.location, raw) else {
                    return;
                };
                let _ = DataBlock::from_raw_with_cache(block, &node, &cache, file_id, version);
            }),
        );
    }
}

fn push_index_block(
    indexes: &mut Vec<Arc<IndexBlock>>,
    index_block: Arc<IndexBlock>,
) -> Result<(), Error> {
    const MAX_DEPTH: usize = 64;
    if indexes.len() > MAX_DEPTH {
        // A depth of 64 (very deep) with a branching factor of 2 (very
        // small) would allow for over `2**64` items.  A deeper file is a
        // bug or a memory exhaustion attack.
        return Err(CorruptionError::TooDeep {
            depth: indexes.len(),
            max_depth: MAX_DEPTH,
        }
        .into());
    }

    indexes.push(index_block);
    Ok(())
}

impl Path {
    fn for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        row_group: &RowGroup<'_, K, A, N, T>,
        row: u64,
    ) -> Result<Self, Error>
    where
        T: ColumnSpec,
    {
        Self::for_row_from_ancestor(
            &row_group.reader.layer.file,
            row_group.read_ahead,
            Vec::new(),
            row_group.reader.layer.columns[row_group.column]
                .root
                .clone()
                .unwrap(),
            row,
        )
    }
    fn for_row_from_ancestor(
        file: &ImmutableFileRef,
        read_ahead_hint: ReadAhead,
        mut indexes: Vec<Arc<IndexBlock>>,
        mut node: TreeNode,
        row: u64,
    ) -> Result<Self, Error> {
        loop {
            let block = node.read(file)?;
            let next = block.lookup_row(row)?;
            match block {
                TreeBlock::Data(data) => {
                    return Ok(Self { row, indexes, data });
                }
                TreeBlock::Index(index) => {
                    if read_ahead_hint.blocks > 0 && matches!(index.child_type, NodeType::Data) {
                        read_ahead(file, read_ahead_hint, &index, index.find_row(row)?);
                    }
                    push_index_block(&mut indexes, index)?;
                }
            };
            node = next.unwrap();
        }
    }
    fn for_row_from_hint<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        row_group: &RowGroup<'_, K, A, N, T>,
        hint: Option<&Self>,
        row: u64,
    ) -> Result<Self, Error>
    where
        T: ColumnSpec,
    {
        let Some(hint) = hint else {
            return Self::for_row(row_group, row);
        };
        hint.for_row_near(&row_group.reader.layer.file, row_group.read_ahead, row)
    }

    fn for_row_near(
        &self,
        file: &ImmutableFileRef,
        read_ahead_hint: ReadAhead,
        row: u64,
    ) -> Result<Self, Error> {
        if self.data.rows().contains(&row) {
            return Ok(Self {
                row,
                ..self.clone()
            });
        }
        for (idx, index_block) in self.indexes.iter().enumerate().rev() {
            if index_block.rows().contains(&row) {
                let child = index_block.find_row(row)?;
                let node = index_block.get_child(child)?;
                // The next data block of a walk is found right here, in the
                // parent the hint already holds, so this is where a
                // sequential cursor learns what it will want after it.
                if read_ahead_hint.blocks > 0 && matches!(node.node_type, NodeType::Data) {
                    read_ahead(file, read_ahead_hint, index_block, child);
                }
                return Self::for_row_from_ancestor(
                    file,
                    read_ahead_hint,
                    self.indexes[0..=idx].to_vec(),
                    node,
                    row,
                );
            }
        }
        Err(CorruptionError::MissingRow(row).into())
    }
    unsafe fn key<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        key: &mut K,
    ) {
        // SAFETY: The path's data block contains its row. The caller supplies the matching key type.
        unsafe { self.data.key_for_row(factories, self.row, key) }
    }
    unsafe fn aux<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        aux: &mut A,
    ) {
        // SAFETY: The path's data block contains its row. The caller supplies the matching auxiliary type.
        unsafe { self.data.aux_for_row(factories, self.row, aux) }
    }
    unsafe fn item<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        item: (&mut K, &mut A),
    ) {
        // SAFETY: The path's data block contains its row. The caller supplies the matching item types.
        unsafe { self.data.item_for_row(factories, self.row, item) }
    }
    unsafe fn archived_item<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
    ) -> &dyn ArchivedItem<'_, K, A> {
        // SAFETY: The path's data block contains its row. The caller supplies the matching item factory.
        unsafe { self.data.archived_item_for_row(factories, self.row) }
    }

    fn row_group(&self) -> Result<Range<u64>, Error> {
        self.data.row_group_for_row(self.row)
    }

    fn move_to_row(
        &mut self,
        file: &ImmutableFileRef,
        read_ahead: ReadAhead,
        row: u64,
    ) -> Result<(), Error> {
        if self.data.rows().contains(&row) {
            self.row = row;
        } else {
            *self = self.for_row_near(file, read_ahead, row)?;
        }
        Ok(())
    }

    /// Returns the path to a row in `row_group` for which `compare` returns
    /// `bias` or [Equal], or `None` if there is no such child.  If `bias` is
    /// [Less], the return value is the first such child; if `bias` is
    /// [Greater], the return value is the last such child.
    ///
    fn best_match<C>(
        file: &ImmutableFileRef,
        root: Option<&TreeNode>,
        rows: &Range<u64>,
        compare: &mut C,
        bias: Ordering,
    ) -> Result<Option<Self>, Error>
    where
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        let mut indexes = Vec::new();
        let Some(mut node) = root.cloned() else {
            return Ok(None);
        };
        loop {
            match node.read(file)? {
                TreeBlock::Index(index_block) => {
                    let Some(child_idx) = index_block.find_best_match(rows, compare, bias)? else {
                        return Ok(None);
                    };
                    node = index_block.get_child(child_idx)?;
                    push_index_block(&mut indexes, index_block)?;
                }
                TreeBlock::Data(data_block) => {
                    return Ok(data_block
                        .find_best_match(rows, compare, bias)?
                        .map(|child_idx| Self {
                            row: data_block.first_row + child_idx as u64,
                            indexes,
                            data: data_block,
                        }));
                }
            }
        }
    }

    /// Advances an existing path to the first key at least as large as the
    /// target. The comparator orders the target relative to each stored key.
    ///
    /// Returns `Ok(true)` if a key matches and `Ok(false)` at the end of
    /// the row group. I/O, corruption and comparator errors propagate.
    ///
    /// `key` must initially be the key for the path's row.  If this returns
    /// `Ok(true)`, updates `key` to the path's new key.  If this returns
    /// `Ok(false)` or an error, then the resulting `Path` can violate the
    /// invariant that `self.data` is not a direct child of the last element in
    /// `self.indexes`. The caller should not use this `Path` again.
    ///
    /// This method is equivalent to [Path::best_match], but it performs much
    /// better because it searches from the current path, reusing the data block
    /// and index blocks already in the path, instead of starting from the root
    /// node.  The same optimization would apply to backward seeks, but they
    /// haven't been important in practice yet.
    unsafe fn advance_to_first_ge<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T, C>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        key: &mut K,
    ) -> Result<bool, Error>
    where
        T: ColumnSpec,
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        // SAFETY: each search returns an index in its data block. The caller
        // supplies the matching item factory and key for both key reads.
        unsafe {
            // Check the current position first. We might already be done.
            let current = self
                .data
                .seek_key((self.row - self.data.first_row) as usize);
            if compare(current)? != Greater {
                return Ok(true);
            }

            // If the last item in `rows` in the current data block is greater than
            // or equal to the target, then the position must be in the current data
            // block.
            let last_row = min(self.data.rows().end, row_group.rows.end) - 1;
            let last = self
                .data
                .seek_key((last_row - self.data.first_row) as usize);
            let mut rows = self.row + 1..row_group.rows.end;
            if compare(last)? != Greater {
                let child_idx = self.data.find_best_match(&rows, compare, Less)?.unwrap();
                self.data.key(&row_group.factories, child_idx, key);
                self.row = self.data.first_row + child_idx as u64;
                return Ok(true);
            }

            rows.start = self.data.rows().end;
            while let Some(index_block) = self.indexes.pop() {
                // We need to go up another level if `rows.end` is beyond the end of
                // `index_block` and the greatest value under `index_block` is less
                // than the target.
                if rows.end > index_block.rows().end
                    && compare(index_block.seek_key(index_block.last_bound_index()))? == Greater
                {
                    rows.start = index_block.rows().end;
                    continue;
                }

                // Otherwise, our target (if any) must be below `index_block`.
                let Some(child_idx) = index_block.find_best_match(&rows, compare, Less)? else {
                    // `rows.end` is inside `index_block` but the largest key is
                    // less than the target.
                    return Ok(false);
                };
                let mut node = index_block.get_child(child_idx)?;
                push_index_block(&mut self.indexes, index_block)?;

                loop {
                    match node.read(&row_group.reader.layer.file)? {
                        TreeBlock::Index(index_block) => {
                            let Some(child_idx) =
                                index_block.find_best_match(&rows, compare, Less)?
                            else {
                                return Ok(false);
                            };
                            node = index_block.get_child(child_idx)?;
                            push_index_block(&mut self.indexes, index_block)?;
                        }
                        TreeBlock::Data(data_block) => {
                            let Some(child_idx) =
                                data_block.find_best_match(&rows, compare, Less)?
                            else {
                                return Ok(false);
                            };
                            data_block.key(&row_group.factories, child_idx, key);
                            self.row = child_idx as u64 + data_block.first_row;
                            self.data = data_block;
                            return Ok(true);
                        }
                    }
                }
            }

            // Every value in `rows` is less than the target.
            Ok(false)
        }
    }
}

impl Debug for Path {
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        write!(f, "Path {{ row: {}, indexes:", self.row)?;
        for index in &self.indexes {
            let n = index.n_children();
            match index.find_row(self.row) {
                Ok(i) => {
                    let min_row = index.get_row_bound(i * 2);
                    let max_row = index.get_row_bound(i * 2 + 1);
                    write!(f, "\n[child {i} of {n}: rows {min_row}..={max_row}]",)?;
                }
                Err(_) => {
                    // This should not be possible because it indicates an
                    // invariant violation.  Possibly we should panic.
                    write!(f, " [unknown child of {n}]")?
                }
            }
        }
        write!(
            f,
            ", data: [row {} of {}] }}",
            self.row - self.data.first_row,
            self.data.n_values()
        )
    }
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Position {
    /// Before a row group.
    Before,

    /// Within a row group.
    Row(Path),

    /// After a row group.
    ///
    /// `hint` is optionally some position in this column. It is useful for
    /// optimizing finding another (presumably nearby) position in the same
    /// column. This optimizes the common case of iterating through one column
    /// (e.g. a key in an indexed wset) and visiting all of the corresponding
    /// values in the next column (e.g. the key's values in the indexed wset),
    /// using [RowGroup::first_with_hint] to visit the first value of each key
    /// after the first.
    ///
    /// We could add a hint to [Position::Before] but reverse iteration is
    /// uncommon so it probably wouldn't help with much.
    After { hint: Option<Path> },
}

impl Clone for Position {
    fn clone(&self) -> Self {
        match self {
            Position::Before => Position::Before,
            Position::Row(path) => Position::Row(path.clone()),
            Position::After { hint } => Position::After { hint: hint.clone() },
        }
    }
}

impl Position {
    fn for_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        row_group: &RowGroup<'_, K, A, N, T>,
        row: u64,
    ) -> Result<Self, Error>
    where
        T: ColumnSpec,
    {
        Ok(Self::Row(Path::for_row(row_group, row)?))
    }
    fn for_row_from_hint<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        row_group: &RowGroup<'_, K, A, N, T>,
        hint: &Self,
        row: u64,
    ) -> Result<Self, Error>
    where
        T: ColumnSpec,
    {
        Ok(Self::Row(Path::for_row_from_hint(
            row_group,
            hint.hint(),
            row,
        )?))
    }
    fn next<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
    {
        let row = match self {
            Self::Before => row_group.rows.start,
            Self::Row(path) => path.row + 1,
            Self::After { .. } => return Ok(()),
        };
        if row < row_group.rows.end {
            self.move_to_row(row_group, row)
        } else {
            self.move_after();
            Ok(())
        }
    }
    fn prev<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
    {
        match self {
            Self::Before => (),
            Self::Row(path) => {
                if path.row > row_group.rows.start {
                    path.move_to_row(
                        &row_group.reader.layer.file,
                        row_group.read_ahead,
                        path.row - 1,
                    )?;
                } else {
                    *self = Self::Before;
                }
            }
            Self::After { hint } => {
                *self = if !row_group.is_empty() {
                    Self::Row(Path::for_row_from_hint(
                        row_group,
                        hint.as_ref(),
                        row_group.rows.end - 1,
                    )?)
                } else {
                    Self::Before
                }
            }
        }
        Ok(())
    }
    fn move_to_row<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        row: u64,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
    {
        if !row_group.rows.is_empty() {
            match self {
                Position::Before => *self = Self::Row(Path::for_row(row_group, row)?),
                Position::After { hint } => {
                    *self = Self::Row(Path::for_row_from_hint(row_group, hint.as_ref(), row)?)
                }
                Position::Row(path) => {
                    path.move_to_row(&row_group.reader.layer.file, row_group.read_ahead, row)?
                }
            }
        }
        Ok(())
    }
    fn move_after(&mut self) {
        *self = Position::After {
            hint: self.take_hint(),
        };
    }
    /// Replaces `self` by an arbitrary value and returns its prevous [Path]
    /// (whether the current row or a hint).
    fn take_hint(&mut self) -> Option<Path> {
        match replace(self, Position::Before) {
            Position::Before => None,
            Position::Row(hint) => Some(hint),
            Position::After { hint } => hint,
        }
    }
    /// Returns the current row or a hint for one.
    fn hint(&self) -> Option<&Path> {
        match self {
            Position::Before => None,
            Position::Row(path) => Some(path),
            Position::After { hint } => hint.as_ref(),
        }
    }

    fn path(&self) -> Option<&Path> {
        match self {
            Position::Before => None,
            Position::Row(path) => Some(path),
            Position::After { .. } => None,
        }
    }
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn key<'k, K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        key: &'k mut K,
    ) -> Option<&'k mut K> {
        // SAFETY: Only a row position has a path. The caller supplies its factory and key type.
        unsafe {
            self.path().map(|path| {
                path.key(factories, key);
                key
            })
        }
    }
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn aux<'a, K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        aux: &'a mut A,
    ) -> Option<&'a mut A> {
        // SAFETY: Only a row position has a path. The caller supplies its factory and auxiliary type.
        unsafe {
            self.path().map(|path| {
                path.aux(factories, aux);
                aux
            })
        }
    }
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn item<'a, K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
        item: (&'a mut K, &'a mut A),
    ) -> Option<(&'a mut K, &'a mut A)> {
        // SAFETY: Only a row position has a path. The caller supplies its factory and item types.
        unsafe {
            self.path().map(|path| {
                path.item(factories, (item.0, item.1));
                item
            })
        }
    }
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    pub unsafe fn archived_item<K: DataTrait + ?Sized, A: DataTrait + ?Sized>(
        &self,
        factories: &Factories<K, A>,
    ) -> Option<&dyn ArchivedItem<'_, K, A>> {
        // SAFETY: Only a row position has a path. The caller supplies its item factory.
        unsafe { self.path().map(|path| path.archived_item(factories)) }
    }

    pub fn row_group(&self) -> Result<Range<u64>, Error> {
        match self.path() {
            Some(path) => path.row_group(),
            None => Ok(0..0),
        }
    }
    fn has_value(&self) -> bool {
        self.path().is_some()
    }
    unsafe fn best_match<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T, C>(
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        bias: Ordering,
        key: &mut K,
    ) -> Result<Self, Error>
    where
        T: ColumnSpec,
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        // SAFETY: the path selects a row in this group. The caller supplies
        // the matching factory and destination key.
        unsafe {
            match row_group.find_path(compare, bias)? {
                Some(path) => {
                    path.key(&row_group.factories, key);
                    Ok(Position::Row(path))
                }
                None => Ok(if bias == Less {
                    Position::After { hint: None }
                } else {
                    Position::Before
                }),
            }
        }
    }
    fn absolute_position<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        &self,
        row_group: &RowGroup<K, A, N, T>,
    ) -> u64
    where
        T: ColumnSpec,
    {
        match self {
            Position::Before => row_group.rows.start,
            Position::Row(path) => path.row,
            Position::After { .. } => row_group.rows.end,
        }
    }
    fn remaining_rows<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T>(
        &self,
        row_group: &RowGroup<K, A, N, T>,
    ) -> u64
    where
        T: ColumnSpec,
    {
        match self {
            Position::Before => row_group.len(),
            Position::Row(path) => row_group.rows.end - path.row,
            Position::After { .. } => 0,
        }
    }

    /// Advances the position to the first key at least as large as the target.
    /// The comparator orders the target relative to each archived key.
    ///
    /// If this position is on a row, `key` must contain its key. On success
    /// the selected row's key replaces it. A failed search from a row can move
    /// the position past the end of the row group.
    unsafe fn advance_to_first_ge<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T, C>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        key: &mut K,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
        C: FnMut(&K::Archived) -> Ordering,
    {
        // SAFETY: the cursor's factories match the file's archive types.
        unsafe {
            self.advance_to_first_ge_with_locations(
                row_group,
                &mut |location| Ok(compare(location.archived(&row_group.factories))),
                key,
            )
        }
    }

    unsafe fn advance_to_first_ge_with_locations<
        K: DataTrait + ?Sized,
        A: DataTrait + ?Sized,
        N,
        T,
        C,
    >(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        key: &mut K,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        // SAFETY: the caller supplies the factory and key for this row group.
        unsafe {
            match self {
                Position::Before => {
                    *self = Self::best_match(row_group, compare, Less, key)?;
                }
                Position::After { .. } => (),
                Position::Row(path) => {
                    match path.advance_to_first_ge(row_group, compare, key) {
                        Ok(false) => {
                            // Discard `path`, which might now violate its internal
                            // invariants (so don't even try to use it as a hint).
                            *self = Position::After { hint: None };
                        }
                        Ok(true) => (),
                        Err(error) => {
                            // Discard `path`, which might now violate its internal
                            // invariants (so don't even try to use it as a hint).
                            *self = Position::After { hint: None };
                            return Err(error);
                        }
                    }
                }
            }
            Ok(())
        }
    }

    /// Rewinds the position to the last key at most as large as the target.
    /// The comparator orders the target relative to each archived key.
    /// On success, if the position is on a row, `key` is its key.
    ///
    /// # Safety
    ///
    /// Unsafe because `rkyv` deserialization is unsafe.
    unsafe fn rewind_to_last_le<K: DataTrait + ?Sized, A: DataTrait + ?Sized, N, T, C>(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        key: &mut K,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
        C: FnMut(&K::Archived) -> Ordering,
    {
        // SAFETY: the cursor's factories match the file's archive types.
        unsafe {
            self.rewind_to_last_le_with_locations(
                row_group,
                &mut |location| Ok(compare(location.archived(&row_group.factories))),
                key,
            )
        }
    }

    unsafe fn rewind_to_last_le_with_locations<
        K: DataTrait + ?Sized,
        A: DataTrait + ?Sized,
        N,
        T,
        C,
    >(
        &mut self,
        row_group: &RowGroup<'_, K, A, N, T>,
        compare: &mut C,
        key: &mut K,
    ) -> Result<(), Error>
    where
        T: ColumnSpec,
        C: FnMut(ArchivedSeekKey<'_>) -> Result<Ordering, Error>,
    {
        // Backward seeks have no equivalent of the forward search from the
        // current path, so this starts from the root every time.
        // SAFETY: the caller supplies the factory and key for this row group.
        let position = unsafe { Self::best_match(row_group, compare, Greater, key) }?;
        if position < *self {
            *self = position;
        }
        // SAFETY: the caller's obligation covers reading the row's key.
        unsafe { self.key(&row_group.factories, key) };
        Ok(())
    }
}
