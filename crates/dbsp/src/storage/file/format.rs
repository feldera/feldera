//! # Layer file format
//!
//! A layer file is a sequence of variable-sized binary blocks, each a multiple
//! of 512 bytes in length.  The order of the blocks in a file is unspecified,
//! except that the last block in a file is a [`FileTrailer`] block that is
//! exactly 512 bytes.
//!
//! The layer file implementation uses [`mod@binrw`] for serializing and
//! deserializing fixed-length data, and [`rkyv`] for serializing and
//! deserializing variable-length data.  The layer file implementation
//! configures [`mod@binrw`] for little-endian input and output.
//!
//! Each block begins with an 8-byte [`BlockHeader`].
//!
//! # Data blocks
//!
//! A data block consists of the following, in order:
//!
//! * [`DataBlockHeader`].
//!
//! * [`Item<K, A>`](`super::Item`) data items serialized with [`rkyv`].  The
//!   number of these is specified in [`DataBlockHeader::n_values`].
//!
//! * The "value map", which holds a byte offset from the start of the block to
//!   the start of each [`Item`](`super::Item`).  The offset to the value map is
//!   specified in [`DataBlockHeader::value_map_ofs`] and the format in
//!   [`DataBlockHeader::value_map_varint`].
//!
//! * The "row groups", which point from a row in this column to the associated
//!   rows in the next column.  The offset to the value map is specified in
//!   [`DataBlockHeader::row_groups_ofs`] and the format in
//!   [`DataBlockHeader::row_group_varint`].  Data blocks in the last column do
//!   not have row groups.
//!
//! # Index blocks
//!
//! An index block consists of the following, in order:
//!
//! * [`IndexBlockHeader`].
//!
//! * A sequence of bounds serialized with [`rkyv`], one pair for each of
//!   [`IndexBlockHeader::n_children`].  The first value in each pair is the
//!   smallest value in the child tree and the second is the largest value.
//!
//! * A "bound map", which holds a byte offset from the start of the block to
//!   the start of each bound.  The offset to the bound map is specified in
//!   [`IndexBlockHeader::bound_map_offset`] and the format in
//!   [`IndexBlockHeader::bound_map_varint`].
//!
//! * An array of "row totals", one for each of
//!   [`IndexBlockHeader::n_children`].  The first row total is the total number
//!   of rows in the first child tree, the second row total is that plus the
//!   total number of rows in the second child tree, and so on.
//!
//! * An array of "child offsets", one for each of
//!   [`IndexBlockHeader::n_children`].  Each one of these is the offset from
//!   the beginning of the file to the child block, expressed in 512-byte units.
//!
//! * An array of "child sizes", one for each of
//!   [`IndexBlockHeader::n_children`].  Each one of these is the size of the
//!   corresponding child block, expressed in 512-byte units.
//!
//! # Compression
//!
//! If [`FileTrailer::compression`] is not `None`, then each block in the file
//! other than the trailer block itself is compressed using the indicated
//! algorithm. A compressed block consists of:
//!
//! * `compressed_len`, a 4-byte little-endian integer that indicates the number
//!   of bytes of compressed data to follow.
//!
//! * `compressed_len` bytes of compressed data.
//!
//! * Padding with 0-bytes to a 512-byte alignment.
//!
//! Decompressing a compressed block yields the regular index or data block
//! format starting with a [`BlockHeader`].
use crate::storage::buffer_cache::FBuf;
use binrw::{BinRead, BinResult, BinWrite, Error as BinError, binrw, binwrite};
#[cfg(doc)]
use crc32c;
use num_derive::FromPrimitive;
use num_traits::FromPrimitive;
use size_of::SizeOf;
use std::borrow::Cow;
use std::sync::OnceLock;

/// Increment this when the base file format itself changes incompatibly.
///
/// - v1: Initial version.
/// - v2: TODO.
/// - v3: Bloom filter format change.
/// - v4: Tup None optimizations.
/// - v5: Change in representation for Timestamp, ShortInterval
///
/// Roaring bitmap filters are gated by
/// [`INCOMPATIBLE_FEATURE_ROARING_FILTERS`] instead of a version bump, so
/// Bloom-only files remain readable by older binaries that support v5.
///
/// When a new version is created, make sure to generate new golden files for
/// it in crate `storage-test-compat` to check for backwards compatibility.
pub const VERSION_NUMBER: u32 = 5;

/// Oldest layer file format version this binary can read.
pub const MIN_SUPPORTED_VERSION: u32 = 5;

/// Magic number for data blocks.
pub const DATA_BLOCK_MAGIC: [u8; 4] = *b"LFDB";

/// Magic number for index blocks.
pub const INDEX_BLOCK_MAGIC: [u8; 4] = *b"LFIB";

/// Magic number for the file trailer block.
pub const FILE_TRAILER_BLOCK_MAGIC: [u8; 4] = *b"LFFT";

/// Magic number for Bloom filter blocks.
pub const BLOOM_FILTER_BLOCK_MAGIC: [u8; 4] = *b"LFFB";

/// Magic number for roaring bitmap filter blocks.
pub const ROARING_BITMAP_FILTER_BLOCK_MAGIC: [u8; 4] = *b"LFFR";

/// Magic number for modular Bloom filter blocks.
///
/// A filter with a single module is written with
/// [`BLOOM_FILTER_BLOCK_MAGIC`] instead, so files that carry no ladder stay
/// readable by binaries that predate modular filters.
pub const MODULAR_BLOOM_FILTER_BLOCK_MAGIC: [u8; 4] = *b"LFMB";

/// 8-byte header at the beginning of each block.
///
/// A block does not identify its own size, so any reference to a block must
/// also include the block's size.
#[binrw]
#[derive(Copy, Clone, Debug)]
pub struct BlockHeader {
    /// 32-bit [`crc32c`] checksum of the remainder of the block.
    pub checksum: u32,

    /// Magic number.  Magic numbers begin with `LF`, which stands for "layer
    /// file".
    pub magic: [u8; 4],
}

impl FixedLen for BlockHeader {
    /// `checksum` and `magic`.
    const LEN: usize = size_of::<u32>() + size_of::<[u8; 4]>();
}

impl BlockHeader {
    pub(crate) fn new(magic: &[u8; 4]) -> Self {
        Self {
            checksum: 0,
            magic: *magic,
        }
    }
}

/// Additional metadata added to the file by the writer.
#[binrw]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TouchedWindowCount {
    count: u32,
}

impl TouchedWindowCount {
    /// Encodes an exact touched-window count in the range `1..=65_536`.
    ///
    /// The value `0` is reserved to mean that the exact count is unavailable,
    /// or that the batch is empty.
    pub fn new(count: usize) -> Self {
        assert!(
            count <= 65_536,
            "touched window count must fit in tracked range"
        );
        Self {
            count: u32::try_from(count).expect("touched window count must fit in u32"),
        }
    }

    /// Returns the stored touched-window count.
    ///
    /// The value `0` means the exact count is unavailable.
    pub fn get(self) -> usize {
        usize::try_from(self.count).expect("touched window count fits in usize")
    }

    /// True if the exact touched-window count is available.
    pub fn is_available(self) -> bool {
        self.count != 0
    }
}

/// Whether a file's value column carries a trailing column that the reader hides.
///
/// Use `u32` instead of an enum, so we can still parse a trailer containing an
/// unknown code.
#[binrw]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ValueStampFlag {
    stamp: u32,
}

impl ValueStampFlag {
    /// An ordinary file: values are exactly the declared value type.
    pub const NO_STAMP: Self = Self { stamp: 0 };

    /// Values are `Tup2<V, u32>`, where the `u32` is an arrival index that the
    /// reader projects away.  Written by the lazy input upsert operator.
    pub const UPSERT_INDEX: Self = Self { stamp: 1 };

    /// True if the value column carries a hidden trailing column.
    ///
    /// # Returns
    ///
    /// True for any code but [`Self::NO_STAMP`], so an unknown code reads as stamped
    /// and the incompatible feature check is what refuses the file.
    pub fn is_stamped(self) -> bool {
        self.stamp != Self::NO_STAMP.stamp
    }
}

/// Version of the runtime that wrote a file.
///
/// Serialized as an 8-bit length and then that many bytes of UTF-8.  Length
/// 0 means "unknown".  The trailer is zero-padded, so a file written before
/// this field existed reads back as unknown.
#[binrw]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuntimeVersion {
    #[bw(calc(bytes.len() as u8))]
    len: u8,
    #[br(count = len)]
    bytes: Vec<u8>,
}

/// Longest version string that a trailer stores, in bytes.  Longer strings are
/// truncated.
///
/// This is enough for a semantic version or a git SHA, and it leaves room in
/// the [`FILE_TRAILER_SIZE`]-byte trailer for fields added later.
pub const MAX_RUNTIME_VERSION_LEN: usize = 64;

/// Size in bytes of the file trailer block.  The reader reads only the last
/// this many bytes of a file, so a trailer must not be bigger.
pub const FILE_TRAILER_SIZE: usize = 512;

static CURRENT_RUNTIME_VERSION: OnceLock<RuntimeVersion> = OnceLock::new();

impl RuntimeVersion {
    /// Makes a version from `version`, truncated to [`MAX_RUNTIME_VERSION_LEN`]
    /// bytes on a character boundary.
    pub fn new(version: &str) -> Self {
        let len = version.floor_char_boundary(MAX_RUNTIME_VERSION_LEN);
        Self {
            bytes: version.as_bytes()[..len].to_vec(),
        }
    }

    /// Sets the version that this process writes into each new file.
    ///
    /// Only the first call has an effect.  Until a call, new files record an
    /// unknown version.
    ///
    /// This is process-wide and cannot be undone, so a test that calls it
    /// changes every file that the rest of its process writes.  Put such a test
    /// in its own integration test binary, as `tests/runtime_version.rs` does.
    pub fn set_current(version: &str) {
        let _ = CURRENT_RUNTIME_VERSION.set(Self::new(version));
    }

    /// Returns the version that this process writes into each new file.
    pub fn current() -> Self {
        CURRENT_RUNTIME_VERSION.get().cloned().unwrap_or_default()
    }

    /// Returns the version, or `None` if it is unknown.
    pub fn get(&self) -> Option<Cow<'_, str>> {
        (!self.bytes.is_empty()).then(|| String::from_utf8_lossy(&self.bytes))
    }
}

/// Additional metadata added to the file by the writer.
#[binrw]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BatchMetadata {
    /// The number of records with negative weights in the batch.
    pub negative_weight_count: u64,

    /// Exact count of 16-bit roaring windows touched by the batch, relative to
    /// the batch minimum.
    ///
    /// A value of `0` means the exact count was not available for this batch,
    /// e.g. because its key type is not roaring-compatible or its span exceeds
    /// `u32`.
    pub touched_window_count: TouchedWindowCount,

    /// Whether the value column carries a trailing column the reader hides.
    ///
    /// Appended after `touched_window_count`.  The trailer block is zero-padded
    /// to [`FILE_TRAILER_SIZE`] bytes, so a trailer written before this field existed reads back as
    /// [`ValueStampFlag::NO_STAMP`], exactly as `negative_weight_count` was added.
    pub value_stamp: ValueStampFlag,

    /// Version of the runtime that wrote the file.
    ///
    /// Appended after `value_stamp`, so a trailer written before this field
    /// existed reads back as unknown.  The writer fills this in from
    /// [`RuntimeVersion::current`] and ignores the value that the caller
    /// passes.
    pub runtime_version: RuntimeVersion,

    /// For a batch with times, its
    /// [`Batch::retraction_count`](crate::trace::Batch::retraction_count).
    ///
    /// Appended after `runtime_version`, so a trailer written before this
    /// field existed reads back as 0.  A batch without times leaves it 0.
    pub retraction_count: u64,
}

/// File trailer block.
///
/// Padded with zeros to exactly fill a [`FILE_TRAILER_SIZE`]-byte block.
///
/// Serialized and deserialized automatically with [`mod@binrw`].
#[binrw]
#[derive(Clone, Debug)]
pub struct FileTrailer {
    /// Block header with "LFFT" magic.
    #[brw(assert(header.magic == FILE_TRAILER_BLOCK_MAGIC, "file trailer has bad magic"))]
    pub header: BlockHeader,

    /// Currently, must be [`VERSION_NUMBER`].  In the future, this allows for
    /// detecting version changes and supporting backward compatibility.
    pub version: u32,

    /// Type of compression.
    #[bw(write_with = Compression::write_opt)]
    #[br(parse_with = Compression::parse_opt)]
    pub compression: Option<Compression>,

    /// Number of columns.
    #[bw(calc(columns.len() as u32))]
    pub n_columns: u32,

    /// The columns.
    #[br(count = n_columns)]
    pub columns: Vec<FileTrailerColumn>,

    /// File offset in bytes of the filter block.
    ///
    /// This is 0 if there is no filter block, or if the filter block size is
    /// bigger than `i32::MAX`.
    ///
    /// The writer never puts a filter block at offset 0: it writes the block
    /// after the data, and it writes none for a file with no rows. Older
    /// writers did put one at offset 0 in a file with no rows, with a nonzero
    /// `filter_size`, and readers must ignore it.
    pub filter_offset: u64,

    /// Size in bytes of the filter block.
    ///
    /// This is 0 if there is no filter block, or if the filter block size is
    /// bigger than `i32::MAX`.
    pub filter_size: u32,

    /// Compatible feature bitmap.
    ///
    /// Each 1-bit in this bitmap indicates that a particular feature is
    /// enabled.  A reader that does not support a feature in this bitmap can
    /// still read the file (and log that a feature that it does not support is
    /// in use).
    ///
    /// One compatible feature is set: [COMPATIBLE_FEATURE_FILTER64].
    pub compatible_features: u64,

    /// Incompatible feature bitmap.
    ///
    /// Each 1-bit in this bitmap indicates that a particular feature is
    /// enabled.  A reader that does not support a feature in this bitmap must
    /// not attempt to read the file.
    ///
    /// If any of these bits are set, the version number must be at least 3.
    ///
    /// One incompatible feature is set:
    /// [`INCOMPATIBLE_FEATURE_ROARING_FILTERS`].
    pub incompatible_features: u64,

    /// File offset in bytes of the filter block.
    ///
    /// This is 0 if there is no filter block, or if the filter block size is
    /// less than `i32::MAX`.  If this is nonzero, then
    /// [COMPATIBLE_FEATURE_FILTER64] is set to 1 in
    /// [FileTrailer::compatible_features].
    pub filter_offset64: u64,

    /// Size in bytes of the filter block.
    ///
    /// This is 0 if there is no filter block, or if the filter block size is
    /// less than `i32::MAX`.  If this is nonzero, then
    /// [COMPATIBLE_FEATURE_FILTER64] is set to 1 in
    /// [FileTrailer::compatible_features].
    pub filter_size64: u64,

    /// Additional metadata added to the file by the writer.
    pub metadata: BatchMetadata,
}

impl FileTrailer {
    /// Returns the unsupported compatible features, if any.
    pub fn unsupported_compatible_features(&self) -> Option<u64> {
        let unsupported_compatible_features = self.compatible_features
            & !COMPATIBLE_FEATURE_FILTER64
            & !COMPATIBLE_FEATURE_NEGATIVE_WEIGHT_COUNT;
        if unsupported_compatible_features != 0 {
            Some(unsupported_compatible_features)
        } else {
            None
        }
    }

    /// Returns true if `feature` is set in the compatible feature bitmap.
    pub fn has_compatible_feature(&self, feature: u64) -> bool {
        (self.compatible_features & feature) != 0
    }

    /// Returns true if `feature` is set in the incompatible feature bitmap.
    ///
    /// # Arguments
    ///
    /// * `feature` - the bit to test.
    ///
    /// # Returns
    ///
    /// True if the file needs that feature to be read correctly, so a reader without it
    /// must refuse the file.
    pub fn has_incompatible_feature(&self, feature: u64) -> bool {
        (self.incompatible_features & feature) != 0
    }

    /// Returns the unknown incompatible features, if any.
    pub fn unknown_incompatible_features(&self) -> Option<u64> {
        let unknown_incompatible_features = self.incompatible_features
            & !INCOMPATIBLE_FEATURE_ROARING_FILTERS
            & !INCOMPATIBLE_FEATURE_MODULAR_FILTERS
            & !INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN;
        if unknown_incompatible_features != 0 {
            Some(unknown_incompatible_features)
        } else {
            None
        }
    }

    /// Returns true if this file trailer has a 64-bit filter.
    pub fn has_filter64(&self) -> bool {
        self.has_compatible_feature(COMPATIBLE_FEATURE_FILTER64)
    }
}

/// Bit set to 1 in [FileTrailer::compatible_features] if a file has a Bloom
/// filter whose size does not fit in 32 bits.
pub const COMPATIBLE_FEATURE_FILTER64: u64 = 1 << 0;

/// Bit set to 1 in [FileTrailer::compatible_features] if the writer
/// added the `metadata` field to the trailer, including fields such as
/// `negative_weight_count` and `touched_window_count`.
/// This feature is backward and forward compatible, as trailers without this
/// field will deserialize with default metadata values. Conversely, old
/// readers will simply ignore the field.
pub const COMPATIBLE_FEATURE_NEGATIVE_WEIGHT_COUNT: u64 = 1 << 1;

/// Bit set to 1 in [FileTrailer::incompatible_features] if the file contains
/// roaring bitmap membership filter blocks.
pub const INCOMPATIBLE_FEATURE_ROARING_FILTERS: u64 = 1 << 0;

/// Bit set to 1 in [FileTrailer::incompatible_features] if the file contains a
/// Bloom filter with more than one module.
pub const INCOMPATIBLE_FEATURE_MODULAR_FILTERS: u64 = 1 << 1;

/// Bit set to 1 in [FileTrailer::incompatible_features] if the file's value
/// column carries a trailing column that only a reader which knows to hide it
/// can interpret.
pub const INCOMPATIBLE_FEATURE_HIDDEN_VALUE_COLUMN: u64 = 1 << 2;

/// Information about a column.
///
/// Embedded inside the [`FileTrailer`] block.
///
/// Serialized and deserialized automatically with [`mod@binrw`].
#[binrw]
#[derive(Debug, Copy, Clone)]
pub struct FileTrailerColumn {
    /// File offset in bytes of the top-level block.  If the column has no rows,
    /// this should be 0.
    pub node_offset: u64,

    /// Length of the top-level block in bytes.  If the column has no rows, this
    /// should be 0.
    pub node_size: u32,

    /// Type of the top-level node.  If the column has no rows, this should be
    /// [`NodeType::Data`].
    #[brw(align_after = 4)]
    pub node_type: NodeType,

    /// Number of rows in the column.  Column 0 may have any number of rows;
    /// subsequent columns must each have more rows than the previous.
    pub n_rows: u64,
}

/// Type of a node in a column B-tree.
///
/// Serialized and deserialized automatically with [`mod@binrw`].
#[derive(Copy, Clone, PartialEq, Eq, Debug, SizeOf)]
#[binrw]
#[brw(repr(u8))]
pub enum NodeType {
    /// A data node that begins with a [`DataBlockHeader`].
    Data = 0,

    /// An index node that begins with a [`IndexBlockHeader`].
    Index = 1,
}

pub(crate) trait FixedLen {
    const LEN: usize;
}

/// Index block header.
///
/// Serialized and deserialized automatically with [`mod@binrw`].
#[binrw]
pub struct IndexBlockHeader {
    /// Block header with "LFIB" magic.
    #[brw(assert(header.magic == INDEX_BLOCK_MAGIC, "index block has bad magic"))]
    pub header: BlockHeader,

    /// Offset, in bytes from the beginning of the block, to the bound map.
    ///
    /// The bound map has `2 * n_children` entries.
    pub bound_map_offset: u32,

    /// Offset, in bytes from the beginning of the block, to the row totals.
    ///
    /// There are [`n_children`](Self::n_children) row totals.
    pub row_totals_offset: u32,

    /// Offset, in bytes from the beginning of the block, to the child offsets.
    ///
    /// There are [`n_children`](Self::n_children) child offsets.
    pub child_offsets_offset: u32,

    /// Offset, in bytes from the beginning of the block, to the child sizes.
    ///
    /// There are [`n_children`](Self::n_children) child sizes.
    pub child_sizes_offset: u32,

    /// Number of child nodes.
    pub n_children: u16,

    /// Child node type.  All of the child nodes have the same type.
    pub child_type: NodeType,

    /// The representation of the bound map.
    pub bound_map_varint: Varint,

    /// The representation of the row totals.
    pub row_total_varint: Varint,

    /// The representation of the child offsets.
    pub child_offset_varint: Varint,

    /// The representation of the child sizes.
    #[brw(align_after = 16)]
    pub child_size_varint: Varint,
}

impl FixedLen for IndexBlockHeader {
    const LEN: usize = 32;
}

/// Header for each data block.
///
/// Serialized and deserialized automatically with [`mod@binrw`].
#[binrw]
pub struct DataBlockHeader {
    /// Block header with `LFDB` magic.
    #[brw(assert(header.magic == DATA_BLOCK_MAGIC, "data block has bad magic"))]
    pub header: BlockHeader,

    /// Number of values (rows) in the block.
    pub n_values: u32,

    /// Offset, in bytes from the beginning of the block, to the value map.
    pub value_map_ofs: u32,

    /// Offset, in bytes from the beginning of the block, to the row groups.
    pub row_groups_ofs: u32,

    /// The representation of the value map.
    ///
    /// The value map is, logically, an array of [`n_values`](Self::n_values)
    /// integers, in which the `i`th entry is a byte offset from the
    /// beginning of the block to the [`Item<K, A>`](`super::Item`) that
    /// represents the `i` value in the data block.
    ///
    /// The physical representation of the value map depends on
    /// [`value_map_varint`](Self::value_map_varint):
    ///
    /// * When this is `Some(varint)`, [`value_map_ofs`](Self::value_map_ofs)
    ///   points to an array of [`n_values`](Self::n_values) integers, each
    ///   `varint` bytes long, that directly represent the value map.
    ///
    /// * When this is `None`, [`value_map_ofs`](Self::value_map_ofs) points to
    ///   an array of 2 32-bit integers `(start, stride)`.  The `i`th value in
    ///   the value map is then calculated as `start + stride * i`.
    ///
    /// This single-byte value is serialized as either a valid [`Varint`] for
    /// `Some(<value>)` or as a zero byte for `None`.
    #[bw(write_with = Varint::write_opt)]
    #[br(parse_with = Varint::parse_opt)]
    pub value_map_varint: Option<Varint>,

    /// The representation of row groups.
    ///
    /// In columns other than the last column, this value is `Some(varint)` and
    /// the row groups are an array of `n_values + 1` `varint`-byte integers
    /// starting at byte offset `value_map_ofs`(Self::value_map_ofs) within this
    /// block.  The entries with indexes `i` and `i + 1` are the range of rows
    /// in the next column associated with this column's row `i`.
    ///
    /// In the last column, this value is `None` and
    /// [`value_map_ofs`](Self::value_map_ofs) should be 0.
    ///
    /// This single-byte value is serialized as either a valid [`Varint`] for
    /// `Some(<value>)` or as a zero byte for `None`.
    #[bw(write_with = Varint::write_opt)]
    #[br(parse_with = Varint::parse_opt)]
    #[brw(align_after = 16)]
    pub row_group_varint: Option<Varint>,
}

impl FixedLen for DataBlockHeader {
    const LEN: usize = 32;
}

/// Variable-length integer identifier.
///
/// A `Varint` identifies the size of integers in arrays.  This saves space when
/// the integers are small, which is common in practice.  Saving space to reduce
/// overhead is important because it reduces the size and the depth of the index
/// structure.
///
/// To save space, arrays of `Varint`s values aren't aligned.
#[derive(Copy, Clone, Debug, PartialEq, Eq, FromPrimitive)]
#[binrw]
#[brw(repr(u8))]
pub enum Varint {
    /// 8-bit integer.
    B8 = 1,
    /// 16-bit integer.
    B16 = 2,
    /// 24-bit integer.
    B24 = 3,
    /// 32-bit integer.
    B32 = 4,
    /// 48-bit integer.
    B48 = 6,
    /// 64-bit integer.
    B64 = 8,
}
impl Varint {
    pub(crate) fn from_max_value(max_value: u64) -> Varint {
        #[allow(clippy::unusual_byte_groupings, clippy::match_overlapping_arm)]
        match max_value {
            ..=0xff => Varint::B8,
            ..=0xffff => Varint::B16,
            ..=0xffff_ff => Varint::B24,
            ..=0xffff_ffff => Varint::B32,
            ..=0xffff_ffff_ffff => Varint::B48,
            _ => Varint::B64,
        }
    }
    pub(crate) fn from_len(len: usize) -> Varint {
        Self::from_max_value(len as u64 - 1)
    }
    pub(crate) fn alignment(&self) -> usize {
        match self {
            Self::B24 => 1,
            Self::B48 => 2,
            _ => *self as usize,
        }
    }
    pub(crate) fn align(&self, offset: usize) -> usize {
        next_multiple_of_pow2(offset, self.alignment())
    }
    pub(crate) fn len(&self) -> usize {
        *self as usize
    }
    pub(crate) fn put(&self, dst: &mut FBuf, value: u64) {
        #[allow(clippy::unnecessary_cast)]
        match *self {
            Self::B8 => dst.push(value as u8),
            Self::B16 => dst.extend_from_slice(&(value as u16).to_le_bytes()),
            Self::B24 => dst.extend_from_slice(&(value as u32).to_le_bytes()[..3]),
            Self::B32 => dst.extend_from_slice(&(value as u32).to_le_bytes()),
            Self::B48 => dst.extend_from_slice(&(value as u64).to_le_bytes()[..6]),
            Self::B64 => dst.extend_from_slice(&(value as u64).to_le_bytes()),
        }
    }
    pub(crate) fn get(&self, src: &FBuf, offset: usize) -> u64 {
        let mut raw = [0u8; 8];
        raw[..self.len()].copy_from_slice(&src[offset..offset + self.len()]);
        u64::from_le_bytes(raw)
    }
    #[binrw::parser(reader, endian)]
    pub(crate) fn parse_opt() -> BinResult<Option<Varint>> {
        let byte: u8 = <_>::read_options(reader, endian, ())?;
        match byte {
            0 => Ok(None),
            _ => match FromPrimitive::from_u8(byte) {
                Some(varint) => Ok(Some(varint)),
                None => Err(BinError::NoVariantMatch {
                    pos: reader.stream_position()? - 1,
                }),
            },
        }
    }
    #[binrw::writer(writer, endian)]
    pub(crate) fn write_opt(value: &Option<Varint>) -> BinResult<()> {
        value
            .map_or(0, |varint| varint as u8)
            .write_options(writer, endian, ())
    }
}

// Rounds up `offset` to the next multiple of `alignment`, which must be a power
// of 2.  This is equivalent to `offset.next_multiple(alignment)` except for the
// assumption about `alignment` being a power of 2, which allows it to be faster
// and smaller in the case where the compiler can't see the power-of-2 property.
fn next_multiple_of_pow2(offset: usize, alignment: usize) -> usize {
    let mask = alignment - 1;
    (offset + mask) & !mask
}

/// Type of compression.
#[derive(Copy, Clone, Debug, PartialEq, Eq, FromPrimitive, SizeOf)]
#[binrw]
#[brw(repr(u8))]
pub enum Compression {
    /// [Snappy](https://en.wikipedia.org/wiki/Snappy_(compression)).
    ///
    /// The payload is a Snappy raw block, which carries its own decompressed
    /// length.
    Snappy = 1,

    /// [LZ4](https://en.wikipedia.org/wiki/LZ4_(compression_algorithm)) raw
    /// block.
    ///
    /// The payload is the decompressed length as a 32-bit little-endian
    /// integer, followed by the LZ4 block.
    Lz4 = 2,

    /// [Zstandard](https://en.wikipedia.org/wiki/Zstd).
    ///
    /// The compression level is not recorded, since decompression does not need
    /// it.  The payload is framed the same way as [`Compression::Lz4`].
    Zstd = 3,
}

impl Compression {
    #[binrw::parser(reader, endian)]
    pub(crate) fn parse_opt() -> BinResult<Option<Self>> {
        let byte: u8 = <_>::read_options(reader, endian, ())?;
        match byte {
            0 => Ok(None),
            _ => match FromPrimitive::from_u8(byte) {
                Some(value) => Ok(Some(value)),
                None => Err(BinError::NoVariantMatch {
                    pos: reader.stream_position()? - 1,
                }),
            },
        }
    }
    #[binrw::writer(writer, endian)]
    pub(crate) fn write_opt(value: &Option<Self>) -> BinResult<()> {
        value
            .map_or(0, |value| value as u8)
            .write_options(writer, endian, ())
    }
}

/// A block representing a Bloom filter.
///
/// The Bloom filter contains a member for each key in column 0.
#[binrw]
pub struct BloomFilterBlock {
    /// Block header with "LFFB" magic.
    #[brw(assert(
        header.magic == BLOOM_FILTER_BLOCK_MAGIC,
        "bloom filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of hashes used by the Bloom filter.
    pub num_hashes: u32,

    /// Number of elements in `data`.
    #[bw(try_calc(u64::try_from(data.len())))]
    pub len: u64,

    /// Bloom filter contents.
    #[br(count = len)]
    pub data: Vec<u64>,
}

/// A block representing a Bloom filter (with data by reference).
#[binwrite]
pub struct BloomFilterBlockRef<'a> {
    /// Block header with "LFFB" magic.
    #[bw(assert(
        header.magic == BLOOM_FILTER_BLOCK_MAGIC,
        "bloom filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of hashes used by the Bloom filter.
    pub num_hashes: u32,

    /// Number of elements in `data`.
    #[bw(try_calc(u64::try_from(data.len())))]
    pub len: u64,

    /// Bloom filter contents.
    pub data: &'a [u64],
}

/// The fixed-size front of a modular Bloom filter block.
///
/// Kept separate from the module contents so a reader can parse it from the
/// first sector of the block and learn, before reading any modules, both their
/// layout and how accurate any prefix of them would be.
///
/// The modules follow, equally sized and stored back to back starting at module
/// 0, so a reader can take any prefix of them and get a valid filter at reduced
/// accuracy.
#[binrw]
#[derive(Clone, Debug)]
pub struct ModularBloomFilterHeader {
    /// Block header with "LFMB" magic.
    #[brw(assert(
        header.magic == MODULAR_BLOOM_FILTER_BLOCK_MAGIC,
        "modular bloom filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of modules the filter was written with.
    pub total_modules: u32,

    /// Number of hashes each module uses per key.
    pub hashes_per_module: u32,

    /// Number of `u64` elements in each module.
    pub words_per_module: u64,

    /// Bits set in each module, one entry per module.
    ///
    /// A reader needs these to work out how many modules a target false
    /// positive rate requires. Measuring instead would mean reading the modules
    /// first, which is the read this is meant to size.
    #[br(count = total_modules)]
    pub set_bits: Vec<u64>,
}

impl BloomFilterBlock {
    /// Byte offset of `data`: the block header, `num_hashes` and `len`.
    pub const DATA_OFFSET: usize = BlockHeader::LEN + size_of::<u32>() + size_of::<u64>();
}

impl ModularBloomFilterHeader {
    /// Serialized length of the header, given `total_modules`: the block
    /// header, `total_modules`, `hashes_per_module`, `words_per_module`, then
    /// one `set_bits` entry per module.
    pub fn len_for(total_modules: u32) -> usize {
        BlockHeader::LEN
            + size_of::<u32>()
            + size_of::<u32>()
            + size_of::<u64>()
            + total_modules as usize * size_of::<u64>()
    }
}

/// Whether a filter of `total_modules` modules is written as a
/// [`BloomFilterBlock`], the encoding that predates modular filters, instead of
/// a [`ModularBloomFilterHeader`] followed by the modules.
///
/// A one-module filter is a plain fastbloom filter, so writing it in the
/// original encoding keeps the file readable by binaries that predate modular
/// filters.
pub fn bloom_filter_block_is_legacy(total_modules: u32) -> bool {
    total_modules == 1
}

/// Byte offset of module 0 in the filter block written for a filter of
/// `total_modules` modules.
///
/// In a [`BloomFilterBlock`] the data follows the block header, `num_hashes`
/// and the word count. In a modular block it follows the
/// [`ModularBloomFilterHeader`].
pub fn bloom_filter_data_offset(total_modules: u32) -> usize {
    if bloom_filter_block_is_legacy(total_modules) {
        BloomFilterBlock::DATA_OFFSET
    } else {
        ModularBloomFilterHeader::len_for(total_modules)
    }
}

/// A block representing a modular Bloom filter (with data by reference).
#[binwrite]
pub struct ModularBloomFilterBlockRef<'a> {
    /// Block header with "LFMB" magic.
    #[bw(assert(
        header.magic == MODULAR_BLOOM_FILTER_BLOCK_MAGIC,
        "modular bloom filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of modules the filter was written with.
    pub total_modules: u32,

    /// Number of hashes each module uses per key.
    pub hashes_per_module: u32,

    /// Number of `u64` elements in each module.
    pub words_per_module: u64,

    /// Bits set in each module, one entry per module.
    pub set_bits: &'a [u64],

    /// Each module's words, in order, written one after another.
    pub modules: &'a [&'a [u64]],
}

/// A block representing a roaring bitmap filter.
#[binrw]
pub struct RoaringBitmapFilterBlock {
    /// Block header with "LFFR" magic.
    #[brw(assert(
        header.magic == ROARING_BITMAP_FILTER_BLOCK_MAGIC,
        "roaring filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of bytes in `data`.
    #[bw(try_calc(u64::try_from(data.len())))]
    pub len: u64,

    /// Serialized roaring bitmap contents.
    ///
    /// The bitmap holds each key's offset from a base no larger than the
    /// file's first key. The base is not stored: readers locate the first key
    /// at the bitmap's lowest set bit.
    #[br(count = len)]
    pub data: Vec<u8>,
}

/// A block representing a roaring bitmap filter (with data by reference).
#[binwrite]
pub struct RoaringBitmapFilterBlockRef<'a> {
    /// Block header with "LFFR" magic.
    #[bw(assert(
        header.magic == ROARING_BITMAP_FILTER_BLOCK_MAGIC,
        "roaring filter block has bad magic"
    ))]
    pub header: BlockHeader,

    /// Number of bytes in `data`.
    #[bw(try_calc(u64::try_from(data.len())))]
    pub len: u64,

    /// Serialized roaring bitmap contents, as in [`RoaringBitmapFilterBlock`].
    pub data: &'a [u8],
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{
        BLOOM_FILTER_BLOCK_MAGIC, BlockHeader, BloomFilterBlockRef,
        MODULAR_BLOOM_FILTER_BLOCK_MAGIC, ModularBloomFilterBlockRef, bloom_filter_data_offset,
    };
    use binrw::BinWrite;
    use std::io::Cursor;

    /// The first data word of a serialized Bloom filter block is at
    /// `bloom_filter_data_offset`, in both encodings.
    #[test]
    fn bloom_filter_data_starts_at_its_offset() {
        const WORD: u64 = 0x0123_4567_89ab_cdef;
        let word_at = |bytes: &[u8], offset: usize| {
            u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
        };

        let mut legacy = Cursor::new(Vec::new());
        BloomFilterBlockRef {
            header: BlockHeader::new(&BLOOM_FILTER_BLOCK_MAGIC),
            num_hashes: 13,
            data: &[WORD],
        }
        .write_le(&mut legacy)
        .unwrap();
        assert_eq!(word_at(legacy.get_ref(), bloom_filter_data_offset(1)), WORD);

        for total_modules in [2u32, 4, 8] {
            let mut modular = Cursor::new(Vec::new());
            ModularBloomFilterBlockRef {
                header: BlockHeader::new(&MODULAR_BLOOM_FILTER_BLOCK_MAGIC),
                total_modules,
                hashes_per_module: 3,
                words_per_module: 1,
                set_bits: &vec![1; total_modules as usize],
                modules: &vec![&[WORD][..]; total_modules as usize],
            }
            .write_le(&mut modular)
            .unwrap();
            let offset = bloom_filter_data_offset(total_modules);
            assert_eq!(word_at(modular.get_ref(), offset), WORD);
            assert_eq!(modular.get_ref().len(), offset + total_modules as usize * 8);
        }
    }
}
