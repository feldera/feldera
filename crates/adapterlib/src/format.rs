use std::any::Any;
use std::borrow::Cow;
use std::cmp::max;
use std::fmt::{Display, Error as FmtError, Formatter};
use std::fs::File;
use std::hash::Hasher;
use std::io::{Error as IoError, Read};
use std::ops::{Add, AddAssign, Range};
use std::sync::Arc;

use crate::catalog::StagedBuffers;
use anyhow::Result as AnyResult;
use erased_serde::Serialize as ErasedSerialize;
use feldera_types::adapter_stats::{INVALID_BYTES_MARKER, INVALID_FRAGMENT_MARKER};
use feldera_types::config::ConnectorConfig;
use feldera_types::program_schema::Relation;
use feldera_types::serde_with_context::FieldParseError;
use serde::de::StdError;
use serde::{Deserialize, Serialize};

use crate::ConnectorMetadata;
use crate::catalog::{InputCollectionHandle, SerBatchReader};
use crate::errors::controller::ControllerError;
use crate::postprocess::Postprocessor;
use crate::preprocess::{Preprocessor, PreprocessorWatchdog};
use crate::transport::{OutputBatchType, Step};
use crate::utils::transition_counter::TransitionCounter;
use crate::utils::truncate_with_ellipsis;

/// Trait that represents a specific data format.
///
/// This is a factory trait that creates parsers for a specific data format.
pub trait InputFormat: Send + Sync {
    /// Unique name of the data format.
    fn name(&self) -> Cow<'static, str>;

    /// Extract parser configuration from the query string of an HTTP request.
    ///
    /// `query` holds only the parameters that configure the format: the
    /// `/ingress` handler has already removed the parameters it consumes
    /// itself.
    ///
    /// Returns the extracted configuration cast to the `ErasedSerialize` trait
    /// object (to keep this trait object-safe).
    fn config_from_http_query(
        &self,
        endpoint_name: &str,
        query: &str,
    ) -> Result<Box<dyn ErasedSerialize>, ControllerError>;

    /// Create a new parser for the format.
    ///
    /// # Arguments
    ///
    /// * `input_stream` - Input stream of the circuit to push parsed data to.
    ///
    /// * `config` - Format-specific configuration.
    fn new_parser(
        &self,
        endpoint_name: &str,
        input_stream: &InputCollectionHandle,
        config: &serde_json::Value,
    ) -> Result<Box<dyn Parser>, ControllerError>;
}

/// A collection of records associated with an input handle.
///
/// A [Parser] holds and adds records to an [InputBuffer].  The client, which is
/// typically an [InputReader](crate::transport::InputReader), collects one or
/// more [InputBuffer]s and pushes them to the circuit when the controller
/// requests it.
///
/// # Pushing buffers into a circuit
///
/// There are two ways to push `InputBuffer`s into a circuit:
///
/// - With [InputBuffer::flush].  This immediately pushes the input buffer into
///   the DBSP input handle.
///
/// - By passing buffers to [Parser::stage], which collects all of them into a
///   [StagedBuffers].  Then, later, call [StagedBuffers::flush] to push the
///   input buffers into the circuit.
///
/// Both approaches are equivalent in terms of correctness.  There can be a
/// difference in performance, because [InputBuffer::flush] has a significant
/// cost for a large number of records.  Using [StagedBuffers] has a similar
/// cost, but it incurs it in the call to [Parser::stage] rather than in
/// [StagedBuffers::flush].  This means that, if the input connector can buffer
/// data ahead of the circuit's demand for it, the cost can be hidden and the
/// circuit as a whole runs faster.
pub trait InputBuffer: Any + Send {
    /// Pushes all of the records into the circuit input handle, and discards
    /// those records.
    ///
    /// Fails if the circuit cannot take the records. The caller treats that as
    /// a fatal error of the input endpoint.
    fn flush(&mut self) -> AnyResult<()>;

    /// Returns the number of buffered records and bytes.
    fn len(&self) -> BufferSize;

    /// Hashes the records in the input buffer into `hasher`, in order.  This is
    /// used to ensure that input data remains the same for replay, so, for
    /// equal data, it should remain the same from one program run to the next.
    /// Data might be divided into `InputBuffer`s differently from one run to
    /// the next, so the data fed into `hasher` should be the same if, for
    /// example, records 0..10 then 10..20 are fed in one run and 0..5, 5..15,
    /// 15..20 in another.
    fn hash(&self, hasher: &mut dyn Hasher);

    fn is_empty(&self) -> bool {
        self.len().is_empty()
    }

    /// Removes the first `n` records from this input buffer and returns a new
    /// [InputBuffer] that holds them. If fewer than `n` records are available,
    /// returns all of them. May return `None` if this input buffer is empty (or
    /// if `n` is 0).
    ///
    /// Some implementations can't implement `n` with full granularity. These
    /// implementations might return more than `n` records.
    ///
    /// This is useful for extracting the records from one of several parser
    /// threads to send to a single common thread to be pushed later.
    ///
    /// # Byte accounting
    ///
    /// This function must not increase or decrease the total number of bytes.
    /// That is, if the returned buffer is named `head`, `self.len().bytes`
    /// before the call must equal `self.len().bytes + head.len().bytes`
    /// following the call.  Violating this invariant will cause the number of
    /// buffered bytes reported by a pipeline never to fall to zero (or to wrap
    /// around to `u64::MAX`).
    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>>;

    fn take_all(&mut self) -> Option<Box<dyn InputBuffer>> {
        self.take_some(usize::MAX)
    }
}

/// The size of an [InputBuffer].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct BufferSize {
    /// The exact number of records in the buffer.
    pub records: usize,

    /// The number of bytes attributable to the buffer.
    ///
    /// This need not be exact.  (When a buffer is split with
    /// [InputBuffer::take_some], it will usually not be exact.)
    pub bytes: usize,
}

impl BufferSize {
    /// The size of an empty buffer.
    pub fn empty() -> Self {
        Self::default()
    }

    /// Returns true if this buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.records == 0 && self.bytes == 0
    }

    /// Returns `self` minus `rhs`, with each part no less than 0.
    pub fn saturating_sub(self, rhs: Self) -> Self {
        BufferSize {
            records: self.records.saturating_sub(rhs.records),
            bytes: self.bytes.saturating_sub(rhs.bytes),
        }
    }
}

impl Add for BufferSize {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        BufferSize {
            records: self.records + rhs.records,
            bytes: self.bytes + rhs.bytes,
        }
    }
}

impl AddAssign for BufferSize {
    fn add_assign(&mut self, rhs: Self) {
        self.records += rhs.records;
        self.bytes += rhs.bytes;
    }
}

impl InputBuffer for Option<Box<dyn InputBuffer>> {
    fn len(&self) -> BufferSize {
        self.as_ref()
            .map_or(BufferSize::empty(), |buffer| buffer.len())
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        if let Some(buffer) = self {
            buffer.hash(hasher)
        }
    }

    fn flush(&mut self) -> AnyResult<()> {
        match self.as_mut() {
            Some(buffer) => buffer.flush(),
            None => Ok(()),
        }
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        self.as_mut().and_then(|buffer| buffer.take_some(n))
    }
}

impl InputBuffer for Box<dyn InputBuffer> {
    fn len(&self) -> BufferSize {
        self.as_ref().len()
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        self.as_ref().hash(hasher)
    }

    fn flush(&mut self) -> AnyResult<()> {
        self.as_mut().flush()
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        self.as_mut().take_some(n)
    }
}

impl InputBuffer for Vec<Box<dyn InputBuffer>> {
    fn flush(&mut self) -> AnyResult<()> {
        for v in self.iter_mut() {
            v.flush()?;
        }
        Ok(())
    }

    fn len(&self) -> BufferSize {
        let mut size = BufferSize::empty();
        for v in self.iter() {
            size += v.len();
        }
        size
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        for v in self.iter() {
            v.hash(hasher);
        }
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        let mut result = Vec::new();
        let mut remaining = n;
        // Number of leading buffers drained of all their records, which are the
        // only ones safe to drop.
        let mut drained = 0;
        for v in self.iter_mut() {
            if remaining == 0 {
                break;
            }
            if let Some(buffer) = v.take_some(remaining) {
                // A buffer with coarse granularity may hand back more than
                // `remaining`, so use saturating subtraction.
                remaining = remaining.saturating_sub(buffer.len().records);
                result.push(buffer);
            }
            if v.len().records > 0 {
                // `v` kept records, so we cannot consider it drained.
                break;
            }
            drained += 1;
        }
        self.drain(0..drained);
        if result.is_empty() {
            None
        } else {
            Some(Box::new(result))
        }
    }
}

/// If any of the InputBuffer elements is a Vec itself, flatten it recursively.
/// Return the concatenated input buffers all downcast to T.
pub fn flatten_nested<T>(buffers: Vec<Box<dyn InputBuffer>>) -> Vec<Box<T>>
where
    T: Any,
{
    fn inner<T>(input: Vec<Box<dyn InputBuffer>>, output: &mut Vec<Box<T>>)
    where
        T: Any,
    {
        for buffer in input {
            let any = buffer as Box<dyn Any>;
            match any.downcast::<Vec<Box<dyn InputBuffer>>>() {
                Ok(vec) => inner(*vec, output),
                Err(any) => output.push(any.downcast().unwrap()),
            }
        }
    }

    let mut output = Vec::new();
    inner(buffers, &mut output);
    output
}

/// A wrapper around a [StagedBuffers] that implements the [InputBuffer] trait.
///
/// The `StagedBuffers` trait is similar to `InputBuffer` in that it supports flushing
/// a set of tuples to the circuit. Unlike `InputBuffer`, it doesn't support returning
/// its size as a `BufferSize`. It also doesn't support hashing and taking a subset of
/// records.
///
/// This wrapper adds the former by storing `BufferSize` collected from `InputBuffer`s
/// used to create the `StagedBuffers`.
///
/// `hash()` and `take_some()` methods are unimplemented. Therefore this wrapper can only be
/// safely used in contexts where these methods are not needed.
///
// FIXME: It would be better to encode the unimplemented functionality in the type system,
// e.g., as an extension trait.
pub struct StagedInputBuffer {
    buffer: Box<dyn StagedBuffers>,
    size: BufferSize,
}

impl StagedInputBuffer {
    pub fn new(buffer: Box<dyn StagedBuffers>, size: BufferSize) -> Self {
        Self { buffer, size }
    }
}

impl InputBuffer for StagedInputBuffer {
    fn flush(&mut self) -> AnyResult<()> {
        self.buffer.flush()
    }

    fn len(&self) -> BufferSize {
        self.size
    }

    fn hash(&self, _hasher: &mut dyn Hasher) {
        unimplemented!()
    }

    fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
        unimplemented!()
    }
}

/// Parses raw bytes into database records.
///
/// `Send` but not `Sync`: a parser owns its input stream, and an engine may
/// decode records with state that one thread at a time can use. A transport
/// with several threads gives each one its own parser through
/// [`Parser::fork`].
pub trait Parser: Send {
    /// Parses `data` into records and returns the records and any parse errors
    /// that occurred.
    ///
    /// XXX it would be even better if this were `&self` and avoided keeping
    /// state entirely.
    fn parse(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>);

    /// Stages all of the `buffers`, which must have been obtained from this
    /// [Parser] or one forked from this one, into a [StagedBuffers] that may
    /// later be used to push the collected data into the circuit.  See
    /// [StagedBuffers] for more information.
    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers>;

    /// Returns an object that can be used to break a stream of incoming data
    /// into complete records to pass to [Parser::parse].
    fn splitter(&self) -> Box<dyn Splitter>;

    /// Create a new parser with the same configuration as `self`.
    ///
    /// Used by multithreaded transport endpoints to create multiple parallel
    /// input pipelines.
    fn fork(&self) -> Box<dyn Parser>;
}

/// A parser with preprocessing for a streaming preprocessor
pub struct StreamingPreprocessedParser {
    preprocessor: Box<dyn Preprocessor>,
    stream_splitter: StreamSplitter,
    parser: Box<dyn Parser>,
    watchdog: PreprocessorWatchdog,
    transition_counter: TransitionCounter,
}

impl StreamingPreprocessedParser {
    pub fn new(
        preprocessor: Box<dyn Preprocessor>,
        parser: Box<dyn Parser>,
        watchdog: PreprocessorWatchdog,
    ) -> Self {
        Self {
            preprocessor,
            stream_splitter: StreamSplitter::new(parser.splitter()),
            parser,
            transition_counter: watchdog.new_counter(),
            watchdog,
        }
    }
}

impl Parser for StreamingPreprocessedParser {
    fn parse(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        let (pre_data, mut pre_errors) = self.transition_counter.count(|| {
            // Track the progress of the preprocessor call using transition_counter
            self.preprocessor
                .process_with_metadata(data, metadata.as_ref())
        });
        self.stream_splitter.append(&pre_data);
        let mut parsed: Vec<Box<dyn InputBuffer>> = Vec::new();
        while let Some(chunk) = self.stream_splitter.next(true) {
            let (parsed_data, mut parse_errors) = self.parser.parse(chunk, metadata.clone());
            pre_errors.append(&mut parse_errors);
            if let Some(data) = parsed_data {
                parsed.push(data);
            }
        }
        if parsed.is_empty() {
            (None, pre_errors)
        } else {
            (Some(Box::new(parsed)), pre_errors)
        }
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.parser.stage(buffers)
    }

    fn splitter(&self) -> Box<dyn Splitter> {
        let pre_splitter = self.preprocessor.splitter();
        if let Some(splitter) = pre_splitter {
            return splitter;
        }
        self.parser.splitter()
    }

    fn fork(&self) -> Box<dyn Parser> {
        Box::new(StreamingPreprocessedParser::new(
            self.preprocessor.fork(),
            self.parser.fork(),
            self.watchdog.clone(),
        ))
    }
}

/// A parser with preprocessing for a message-oriented preprocessor
pub struct MessageOrientedPreprocessedParser {
    preprocessor: Box<dyn Preprocessor>,
    parser: Box<dyn Parser>,
    watchdog: PreprocessorWatchdog,
    transition_counter: TransitionCounter,
}

impl MessageOrientedPreprocessedParser {
    pub fn new(
        preprocessor: Box<dyn Preprocessor>,
        parser: Box<dyn Parser>,
        watchdog: PreprocessorWatchdog,
    ) -> Self {
        Self {
            preprocessor,
            parser,
            transition_counter: watchdog.new_counter(),
            watchdog,
        }
    }
}

impl Parser for MessageOrientedPreprocessedParser {
    fn parse(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        let (pre_data, mut pre_errors) = self.transition_counter.count(|| {
            // Track the progress of the preprocessor call using transition_counter
            self.preprocessor
                .process_with_metadata(data, metadata.as_ref())
        });
        let mut parser_splitter = self.parser.splitter();
        let mut parsed: Vec<Box<dyn InputBuffer>> = Vec::new();
        let mut remaining = pre_data.as_slice();
        // Use the parser to divide the message received from the preprocessor into chunks and parse each of them
        while !remaining.is_empty() {
            let chunk;
            let split_offset = parser_splitter.input(remaining).unwrap_or(remaining.len());
            (chunk, remaining) = remaining.split_at(split_offset);
            let (parsed_data, mut parse_errors) = self.parser.parse(chunk, metadata.clone());
            pre_errors.append(&mut parse_errors);
            if let Some(data) = parsed_data {
                parsed.push(data);
            }
        }
        if parsed.is_empty() {
            (None, pre_errors)
        } else {
            (Some(Box::new(parsed)), pre_errors)
        }
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.parser.stage(buffers)
    }

    fn splitter(&self) -> Box<dyn Splitter> {
        let pre_splitter = self.preprocessor.splitter();
        if let Some(splitter) = pre_splitter {
            return splitter;
        }
        self.parser.splitter()
    }

    fn fork(&self) -> Box<dyn Parser> {
        Box::new(MessageOrientedPreprocessedParser::new(
            self.preprocessor.fork(),
            self.parser.fork(),
            self.watchdog.clone(),
        ))
    }
}

/// Splits a data stream at boundaries between records.
///
/// [Parser::parse] or [Preprocessor::process] can only parse complete records.
/// For a byte stream source, a format-specific [Splitter] allows a transport
/// to find boundaries.
pub trait Splitter: Send + Sync {
    /// Looks for a record boundary in `data`. Returns:
    ///
    /// - `None`, if `data` does not necessarily complete a record.
    ///
    /// - `Some(n)`, if the first `n` bytes of data, plus any data previously
    ///   presented for which `None` was returned, form one or more complete
    ///   records. If `n < data.len()`, then the caller should re-present
    ///   `data[n..]` for further splitting.
    fn input(&mut self, data: &[u8]) -> Option<usize>;

    /// Clears any state in this splitter and prepares it to start splitting new
    /// data.
    fn clear(&mut self);
}

/// Helper for breaking a stream of data into groups of records using a
/// [Splitter].
///
/// A [Splitter] finds breakpoints between records given data presented to
/// it. This is a higher-level data structure that takes input data and breaks
/// it into chunks.
pub struct StreamSplitter {
    buffer: Vec<u8>,
    start: u64,
    fragment: Range<usize>,
    fed: usize,
    splitter: Box<dyn Splitter>,
}

impl StreamSplitter {
    /// Returns a new stream splitter that finds breakpoints with `splitter`.
    pub fn new(splitter: Box<dyn Splitter>) -> Self {
        Self {
            buffer: Vec::new(),
            start: 0,
            fragment: 0..0,
            fed: 0,
            splitter,
        }
    }

    /// Returns the next full chunk of input, if any.  `eoi` specifies whether
    /// the input stream is complete. If `eoi` is true and this function returns
    /// `None`, then there are no more chunks.
    pub fn next(&mut self, eoi: bool) -> Option<&[u8]> {
        match self
            .splitter
            .input(&self.buffer[self.fed..self.fragment.end])
        {
            Some(n) => {
                let chunk = &self.buffer[self.fragment.start..self.fed + n];
                self.fed += n;
                self.fragment.start = self.fed;
                Some(chunk)
            }
            None => {
                self.fed = self.fragment.end;
                if eoi && !self.fragment.is_empty() {
                    let chunk = &self.buffer[self.fragment.clone()];
                    self.fragment.start = self.fragment.end;
                    Some(chunk)
                } else {
                    None
                }
            }
        }
    }

    /// Appends `data` to the data to be broken into chunks.
    pub fn append(&mut self, data: &[u8]) {
        let final_len = self.fragment.len() + data.len();
        if final_len > self.buffer.len() {
            self.buffer.reserve(final_len - self.buffer.len());
        }
        self.buffer.copy_within(self.fragment.clone(), 0);
        self.buffer.resize(self.fragment.len(), 0);
        self.buffer.extend(data);
        self.fed -= self.fragment.start;
        self.start += self.fragment.start as u64;
        self.fragment = 0..self.buffer.len();
    }

    // Reads no more than `limit` bytes of data from `file` into the splitter,
    // with an initial minimum buffer size of `buffer_size`. Returns the number
    // of bytes read or an I/O error.
    pub fn read(
        &mut self,
        file: &mut File,
        buffer_size: usize,
        limit: usize,
    ) -> Result<usize, IoError> {
        // Move data to beginning of buffer.
        if self.fragment.start != 0 {
            self.buffer.copy_within(self.fragment.clone(), 0);
            self.fed -= self.fragment.start;
            self.start += self.fragment.start as u64;
            self.fragment = 0..self.fragment.len();
        }

        // Make sure there's some space to read data.
        if self.fragment.len() == self.buffer.len() {
            self.buffer
                .resize(max(buffer_size, self.buffer.capacity() * 2), 0);
        }

        // Read data.
        let mut space = &mut self.buffer[self.fragment.len()..];
        if space.len() > limit {
            space = &mut space[..limit];
        }
        let result = file.read(space);
        if let Ok(n) = result {
            self.fragment.end += n;
        }
        result
    }

    /// Returns the logical stream position of the next byte to be returned by
    /// the splitter.
    pub fn position(&self) -> u64 {
        self.start + self.fragment.start as u64
    }

    /// Sets the logical stream position of the next byte to be returned by
    /// the splitter to `offset`, and discards other state.
    pub fn seek(&mut self, offset: u64) {
        self.start = offset;
        self.fragment = 0..0;
        self.fed = 0;
        self.splitter.clear();
    }

    /// Resets the splitter's state as if it were newly created.
    pub fn reset(&mut self) {
        self.seek(0);
    }
}

pub trait OutputFormat: Send + Sync {
    /// Unique name of the data format.
    fn name(&self) -> Cow<'static, str>;

    /// Extract encoder configuration from the query string of an HTTP request.
    ///
    /// `query` holds only the parameters that configure the format: the
    /// `/egress` handler has already removed the parameters it consumes
    /// itself.
    ///
    /// Returns the extracted configuration cast to the `ErasedSerialize` trait
    /// object (to keep this trait object-safe).
    fn config_from_http_query(
        &self,
        endpoint_name: &str,
        query: &str,
    ) -> Result<Box<dyn ErasedSerialize>, ControllerError>;

    /// Create a new encoder for the format.
    ///
    /// # Arguments
    ///
    /// * `config` - Format-specific configuration.
    /// * `key_schema` - Schema of the keys in the stream; only set for indexed Z-sets.
    /// * `value_schema` - Schema of the values in the stream. If the stream is an indexed Z-set,
    ///   this is the schema of the values in the stream; if it is a Z-set, this is the schema of the keys in the stream.
    /// * `consumer` - Consumer to send encoded data batches to.
    /// * `is_index` - Whether the connector is configured with the `index` property.
    ///
    /// `is_index` implies that `key_schema` is set. The inverse is not true: the stream may be an indexed Z-set; but
    /// the connector is not configured with the `index` property. The connector must iterate over the values in the
    /// stream either directly or using `SerCursorFlattened`.
    fn new_encoder(
        &self,
        endpoint_name: &str,
        config: &ConnectorConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        consumer: Box<dyn OutputConsumer>,
        is_index: bool,
    ) -> Result<Box<dyn Encoder>, ControllerError>;
}

pub trait Encoder: Send {
    /// Returns a reference to the consumer that the encoder is connected to.
    fn consumer(&mut self) -> &mut dyn OutputConsumer;

    /// Encode a batch of updates and push the results to the consumer.
    ///
    /// The encoder calls [`OutputConsumer::batch_start`] before emitting any
    /// data, then delivers encoded records via [`OutputConsumer::push_buffer`]
    /// or [`OutputConsumer::push_key`], and finally calls
    /// [`OutputConsumer::batch_end`].
    ///
    /// Which of `push_buffer` or `push_key` is used depends on the kind of encoder used.
    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()>;
}

#[doc(hidden)]
pub trait OutputConsumer: Send {
    /// Maximum buffer size that this transport can transmit.
    /// The encoder should not generate buffers exceeding this size.
    fn max_buffer_size_bytes(&self) -> usize;

    fn batch_start(&mut self, step: Step, batch_type: OutputBatchType);

    /// See OutputEndpoint::push_buffer.
    fn push_buffer(&mut self, buffer: &[u8], num_records: usize);

    /// See OutputEndpoint::push_key.
    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        headers: &[(&str, Option<&[u8]>)],
        num_records: usize,
    );

    /// See OutputEndpoint::batch_end.  A consumer that is its own endpoint
    /// returns once its destination holds the batch, or once it has reported
    /// that it could not send the batch.
    fn batch_end(&mut self);

    /// See OutputEndpoint::steps_processed.
    fn steps_processed(&mut self, _count: Step) {}

    /// Returns the approximate amount of memory used by the connector's
    /// underlying implementation.  For the Kafka connectors, for example, this
    /// is the amount of memory used by librdkafka.  Not all connectors use a
    /// substantial amount of memory, so the default implementation returns 0.
    fn memory(&self) -> usize {
        0
    }
}

/// Callback invoked when a [`Postprocessor`] returns an error.
///
/// The argument is the error returned by the postprocessor.  The callback
/// is responsible for reporting or logging the error; the record that
/// triggered the error is dropped and processing continues.
pub type PostprocessorErrorCallback = Box<dyn Fn(anyhow::Error) + Send + Sync>;

/// Bridges a [`Postprocessor`] into the [`OutputConsumer`] interface.
///
/// Each [`OutputConsumer`] method calls the corresponding [`Postprocessor`]
/// method, then forwards its return value to the inner consumer.
/// When the postprocessor returns an error, `error_cb` is invoked and the
/// affected record is dropped.
pub struct PostprocessedConsumer {
    inner: Box<dyn OutputConsumer>,
    postprocessor: Box<dyn Postprocessor>,
    error_cb: PostprocessorErrorCallback,
}

impl PostprocessedConsumer {
    pub fn new(
        inner: Box<dyn OutputConsumer>,
        postprocessor: Box<dyn Postprocessor>,
        error_cb: PostprocessorErrorCallback,
    ) -> Self {
        Self {
            inner,
            postprocessor,
            error_cb,
        }
    }
}

impl OutputConsumer for PostprocessedConsumer {
    fn max_buffer_size_bytes(&self) -> usize {
        self.inner.max_buffer_size_bytes()
    }

    fn batch_start(&mut self, step: Step, batch_type: OutputBatchType) {
        self.postprocessor.batch_start(step, batch_type);
        self.inner.batch_start(step, batch_type);
    }

    fn push_buffer(&mut self, buffer: &[u8], num_records: usize) {
        match self.postprocessor.push_buffer(buffer) {
            Ok(transformed) => self.inner.push_buffer(&transformed, num_records),
            Err(e) => (self.error_cb)(e),
        }
    }

    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        headers: &[(&str, Option<&[u8]>)],
        num_records: usize,
    ) {
        match self.postprocessor.push_key(key, val, headers) {
            Ok((k, v, h)) => {
                let h_refs: Vec<(&str, Option<&[u8]>)> =
                    h.iter().map(|(k, v)| (k.as_str(), v.as_deref())).collect();
                self.inner
                    .push_key(k.as_deref(), v.as_deref(), &h_refs, num_records);
            }
            Err(e) => (self.error_cb)(e),
        }
    }

    fn batch_end(&mut self) {
        self.postprocessor.batch_end();
        self.inner.batch_end();
    }

    fn steps_processed(&mut self, count: Step) {
        self.inner.steps_processed(count);
    }

    fn memory(&self) -> usize {
        self.inner.memory() + self.postprocessor.memory()
    }
}

/// The largest weight of a record that can be output using
/// a format without explicit weights. Such formats require
/// duplicating the record `w` times, which is expensive
/// for large weights (and is most likely not what the user
/// intends).
pub const MAX_DUPLICATES: i64 = 1_000_000;

/// Maximum length in bytes of a record in a connector error message.
pub const MAX_RECORD_LEN_IN_ERRMSG: usize = 4096;

/// A connector error that quotes user data: a record, a key, or a part of one.
#[derive(Debug)]
pub struct ErrorWithUserData {
    description: String,
    user_data: String,
    source: Option<anyhow::Error>,
}

impl ErrorWithUserData {
    /// Put the quoted data in `user_data`. The description can contain names and counts, not data.
    pub fn new(
        description: impl Into<String>,
        user_data: &str,
        source: Option<anyhow::Error>,
    ) -> Self {
        Self {
            description: description.into(),
            user_data: truncate_with_ellipsis(user_data, MAX_RECORD_LEN_IN_ERRMSG).into_owned(),
            source,
        }
    }

    /// Return the description, which has no user data.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// Return the user data as it appears in the message.
    pub fn user_data(&self) -> &str {
        &self.user_data
    }

    /// Return the text before the user data, the user data, and the text after it.
    pub fn message_parts(&self) -> (String, &str, &'static str) {
        (
            format!("{}\n{INVALID_FRAGMENT_MARKER} '", self.description),
            &self.user_data,
            "'",
        )
    }
}

impl Display for ErrorWithUserData {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        let (before, user_data, after) = self.message_parts();
        write!(f, "{before}{user_data}{after}")
    }
}

impl StdError for ErrorWithUserData {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_ref().map(|source| source.as_ref())
    }
}

/// Find the first error in the chain that quotes user data.
pub fn find_first_error_with_user_data(error: &anyhow::Error) -> Option<&ErrorWithUserData> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<ErrorWithUserData>())
}

/// Return the text of an error chain without the user data.
///
/// The text has each context down to the first [`ErrorWithUserData`], and only the description
/// of that error.
pub fn text_without_user_data(error: &anyhow::Error) -> String {
    let mut parts = Vec::new();
    for cause in error.chain() {
        if let Some(quoting) = cause.downcast_ref::<ErrorWithUserData>() {
            parts.push(quoting.description().to_string());
            break;
        }
        parts.push(cause.to_string());
    }
    parts.join(": ")
}

/// Error parsing input data.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
// Box the internals of `ParseError` to avoid
// "Error variant to large" clippy warnings".
pub struct ParseError(Box<ParseErrorInner>);
impl Display for ParseError {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        self.0.fmt(f)
    }
}

impl StdError for ParseError {}

impl ParseError {
    /// The text of the error for a log line at the `info` level or above: the
    /// number of the event, and the suggestion if it is a fixed text.
    ///
    /// | Part of the error | In the log text | Reason |
    /// |---|---|---|
    /// | Description | no | It comes from a parser and can quote a value |
    /// | Invalid bytes or text | no | It is the input |
    /// | Field | no | It is read from the text of the parser, which can repeat a key of the input |
    /// | Suggestion | only a `&'static str` | A text that the code builds can quote the input |
    ///
    /// ```text
    /// Parse error (event #3): the error text can hold pipeline data, ...
    /// ```
    pub fn log_message(&self) -> String {
        let event = self
            .0
            .event_number
            .map(|n| format!(" (event #{n})"))
            .unwrap_or_default();
        let suggestion = match &self.0.suggestion {
            Some(Cow::Borrowed(suggestion)) => format!(". {suggestion}"),
            _ => String::new(),
        };
        format!("Parse error{event}: {DATA_WITHHELD}{suggestion}")
    }

    pub fn new(
        description: String,
        event_number: Option<u64>,
        field: Option<String>,
        invalid_text: Option<&str>,
        invalid_bytes: Option<&[u8]>,
        suggestion: Option<Cow<'static, str>>,
        error_tag: Option<String>,
    ) -> Self {
        Self(Box::new(ParseErrorInner::new(
            description,
            event_number,
            field,
            invalid_text,
            invalid_bytes,
            suggestion,
            error_tag,
        )))
    }

    pub fn text_event_error<E>(
        msg: &str,
        error: E,
        event_number: u64,
        invalid_text: Option<&str>,
        suggestion: Option<Cow<'static, str>>,
    ) -> Self
    where
        E: ToString,
    {
        Self(Box::new(ParseErrorInner::text_event_error(
            msg,
            error,
            event_number,
            invalid_text,
            suggestion,
        )))
    }

    pub fn text_envelope_error(
        description: String,
        invalid_text: &str,
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self(Box::new(ParseErrorInner::text_envelope_error(
            description,
            invalid_text,
            suggestion,
        )))
    }

    pub fn bin_event_error(
        description: String,
        event_number: u64,
        invalid_bytes: &[u8],
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self(Box::new(ParseErrorInner::bin_event_error(
            description,
            event_number,
            invalid_bytes,
            suggestion,
        )))
    }

    pub fn bin_envelope_error(
        description: String,
        invalid_bytes: &[u8],
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self(Box::new(ParseErrorInner::bin_envelope_error(
            description,
            invalid_bytes,
            suggestion,
        )))
    }

    /// Returns a new `ParseError` with the description modified by `f`.
    ///
    /// Can be used, e.g., to prepend context to the description.
    pub fn map_description<F>(self, f: F) -> Self
    where
        F: FnOnce(&str) -> String,
    {
        let mut inner = self.0;
        let description = f(&inner.description);
        inner.description = description;
        Self(inner)
    }

    /// Return the text before the record, the quoted record, and the text after it.
    pub fn message_parts(&self) -> (String, Option<String>, String) {
        self.0.message_parts()
    }

    /// Return the record as it appears in the message.
    pub fn record(&self) -> Option<String> {
        self.0.record()
    }

    pub fn get_error_tag(&self) -> Option<String> {
        self.0.get_error_tag()
    }
}

pub use feldera_types::error::DATA_WITHHELD;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ParseErrorInner {
    /// Error description.
    description: String,

    /// Event number relative to the start of the stream.
    ///
    /// An input stream is a series data change events (row insertions,
    /// deletions, and updates).  This field specifies the index (starting
    /// from 1) of the event that caused the error, relative to the start of
    /// the stream.  In some cases this index cannot be identified, e.g., if
    /// the error makes an entire block of events unparseable.
    event_number: Option<u64>,

    /// Field that failed to parse.
    ///
    /// Only set when the parsing error can be attributed to a
    /// specific field.
    field: Option<String>,

    /// Invalid fragment of input data.
    ///
    /// Used for binary data formats and for text-based formats when the input
    /// is not valid UTF-8 string.  Holds only the start of a long fragment.
    invalid_bytes: Option<Vec<u8>>,

    /// True when `invalid_bytes` holds only the start of the fragment.
    #[serde(skip)]
    bytes_truncated: bool,

    /// Invalid fragment of the input text.
    ///
    /// Only used for text-based formats and in cases when input is valid UTF-8.
    /// A long fragment is cut to `MAX_RECORD_LEN_IN_ERRMSG` bytes and ends
    /// with `...`.
    invalid_text: Option<String>,

    /// Any additional information that may help fix the problem, e.g., example
    /// of a valid input.
    suggestion: Option<Cow<'static, str>>,

    /// Used for rate limiting
    tag: Option<String>,
}

impl Display for ParseErrorInner {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), FmtError> {
        let (before, record, after) = self.message_parts();
        write!(
            f,
            "{before}{}{after}",
            record.as_deref().unwrap_or_default()
        )
    }
}

impl ParseErrorInner {
    const BYTE_ELLIPSIS: &str = ", ...";

    /// Return the record as it appears in the message.
    pub fn record(&self) -> Option<String> {
        if let Some(bytes) = &self.invalid_bytes {
            if bytes.is_empty() {
                return None;
            }
            let mut record = format!("{bytes:?}");
            if self.bytes_truncated {
                record.pop();
                record.push_str(Self::BYTE_ELLIPSIS);
                record.push(']');
            }
            Some(record)
        } else {
            self.invalid_text.clone().filter(|text| !text.is_empty())
        }
    }

    fn message_parts(&self) -> (String, Option<String>, String) {
        let event = self
            .event_number
            .map(|n| format!(" (event #{n})"))
            .unwrap_or_default();
        let mut before = format!("Parse error{event}: {}", self.description);
        let mut after = String::new();
        let record = self.record();
        if self.invalid_bytes.is_some() {
            before.push('\n');
            before.push_str(INVALID_BYTES_MARKER);
            before.push(' ');
            if record.is_none() {
                before.push_str("[]");
            }
        } else if self.invalid_text.is_some() {
            before.push('\n');
            before.push_str(INVALID_FRAGMENT_MARKER);
            before.push_str(" '");
            after.push('\'');
        }
        if let Some(suggestion) = &self.suggestion {
            after.push('\n');
            after.push_str(suggestion);
        }
        if record.is_none() {
            before.push_str(&after);
            after.clear();
        }
        (before, record, after)
    }

    pub fn new(
        description: String,
        event_number: Option<u64>,
        field: Option<String>,
        invalid_text: Option<&str>,
        invalid_bytes: Option<&[u8]>,
        suggestion: Option<Cow<'static, str>>,
        error_tag: Option<String>,
    ) -> Self {
        let mut bytes_truncated = false;
        let invalid_bytes = invalid_bytes.map(|bytes| {
            // Each byte uses decimal digits and a separator. The brackets replace one separator.
            let mut rendered_len = 0;
            let mut prefix_len = 0;
            for (index, byte) in bytes.iter().enumerate() {
                let digits = byte.checked_ilog10().unwrap_or(0) as usize + 1;
                rendered_len += digits + ", ".len();
                if rendered_len > MAX_RECORD_LEN_IN_ERRMSG {
                    bytes_truncated = true;
                    return bytes[..prefix_len].to_vec();
                }
                if rendered_len + Self::BYTE_ELLIPSIS.len() <= MAX_RECORD_LEN_IN_ERRMSG {
                    prefix_len = index + 1;
                }
            }
            bytes.to_vec()
        });
        Self {
            description,
            event_number,
            field,
            invalid_text: invalid_text
                .map(|text| truncate_with_ellipsis(text, MAX_RECORD_LEN_IN_ERRMSG).into_owned()),
            invalid_bytes,
            bytes_truncated,
            suggestion,
            tag: error_tag,
        }
    }

    /// Error parsing an individual event in a text-based input format (e.g.,
    /// JSON, CSV).
    pub fn text_event_error<E>(
        msg: &str,
        error: E,
        event_number: u64,
        invalid_text: Option<&str>,
        suggestion: Option<Cow<'static, str>>,
    ) -> Self
    where
        E: ToString,
    {
        let err_str = error.to_string();
        // Try to parse the error as `FieldParseError`.  If this is not a field-specific
        // error or the error was not returned by the `deserialize_table_record`
        // macro, this will fail and we'll store the error as is.
        let (descr, field) = if let Some(offset) = err_str.find("{\"field\":") {
            if let Some(Ok(err)) = serde_json::Deserializer::from_str(&err_str[offset..])
                .into_iter::<FieldParseError>()
                .next()
            {
                (err.description, Some(err.field))
            } else {
                (err_str, None)
            }
        } else {
            (err_str, None)
        };
        let column_name = if let Some(field) = &field {
            format!(": error parsing field '{field}'")
        } else {
            String::new()
        };

        Self::new(
            format!("{msg}{column_name}: {descr}",),
            Some(event_number),
            field,
            invalid_text,
            None,
            suggestion,
            Some("text_event_err".to_string()),
        )
    }

    /// Error parsing a container, e.g., a JSON array, with multiple events.
    ///
    /// Such errors cannot be attributed to an individual event numbers.
    pub fn text_envelope_error(
        description: String,
        invalid_text: &str,
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self::new(
            description,
            None,
            None,
            Some(invalid_text),
            None,
            suggestion,
            Some("text_envelope_err".to_string()),
        )
    }

    /// Error parsing an individual event in a binary input format (e.g.,
    /// bincode).
    pub fn bin_event_error(
        description: String,
        event_number: u64,
        invalid_bytes: &[u8],
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self::new(
            description,
            Some(event_number),
            None,
            None,
            Some(invalid_bytes),
            suggestion,
            Some("bin_event_err".to_string()),
        )
    }

    /// Error parsing a container with multiple events.
    ///
    /// Such errors cannot be attributed to an individual event numbers.
    pub fn bin_envelope_error(
        description: String,
        invalid_bytes: &[u8],
        suggestion: Option<Cow<'static, str>>,
    ) -> Self {
        Self::new(
            description,
            None,
            None,
            None,
            Some(invalid_bytes),
            suggestion,
            Some("bin_envelope_err".to_string()),
        )
    }

    pub fn get_error_tag(&self) -> Option<String> {
        self.tag.clone()
    }
}

#[cfg(test)]
mod test {
    use std::hash::Hasher;
    use std::sync::{Arc, Mutex};

    use super::{BufferSize, InputBuffer, MAX_RECORD_LEN_IN_ERRMSG, ParseError};

    /// The text of a second failed worker keeps its contexts and description, not its record.
    #[test]
    fn text_without_user_data_leaves_user_data_out() {
        use super::{ErrorWithUserData, text_without_user_data};
        let error = anyhow::Error::new(ErrorWithUserData::new(
            "Avro requires string map keys.",
            "CUSTOMER-42",
            Some(anyhow::anyhow!("source detail")),
        ))
        .context("worker 2");
        assert_eq!(
            text_without_user_data(&error),
            "worker 2: Avro requires string map keys."
        );
        assert_eq!(text_without_user_data(&anyhow::anyhow!("plain")), "plain");
    }

    #[test]
    fn output_record_error() {
        let prefix = "x".repeat(MAX_RECORD_LEN_IN_ERRMSG - 4);
        let record = format!("{prefix}日日");
        let error =
            super::ErrorWithUserData::new("cannot write", &record, Some(anyhow::anyhow!("source")));
        let error = anyhow::Error::new(error)
            .context("statement")
            .context("worker");
        let quoted = super::find_first_error_with_user_data(&error).unwrap();
        assert_eq!(quoted.message_parts().1, format!("{prefix}..."));
        assert_eq!(
            format!("{error:#}"),
            format!("worker: statement: cannot write\nInvalid fragment: '{prefix}...': source")
        );
    }

    #[test]
    fn text_record_limit() {
        let cap = MAX_RECORD_LEN_IN_ERRMSG;
        let prefix = "a".repeat(cap - 4);
        let text = format!("{prefix}日日");
        let error = ParseError::text_envelope_error(String::new(), &text, None);
        assert_eq!(error.record().unwrap(), format!("{prefix}..."));
        let exact = "a".repeat(cap);
        let error = ParseError::text_envelope_error(String::new(), &exact, None);
        assert_eq!(error.record().unwrap(), exact);
    }

    #[test]
    fn byte_record_limit() {
        for byte in [0, 10, 255] {
            let bytes = vec![byte; MAX_RECORD_LEN_IN_ERRMSG];
            let error = ParseError::bin_event_error(String::new(), 1, &bytes, None);
            let record = error.record().unwrap();
            assert!(record.len() <= MAX_RECORD_LEN_IN_ERRMSG);
            assert!(record.ends_with(", ...]"));
            let count = error.0.invalid_bytes.as_ref().unwrap().len();
            assert_eq!(
                record,
                format!(
                    "{}, ...]",
                    format!("{:?}", &bytes[..count]).trim_end_matches(']')
                )
            );
            assert!(record.len() + byte.to_string().len() + 2 > MAX_RECORD_LEN_IN_ERRMSG);
        }
    }

    #[test]
    fn record_matches_display() {
        for suggestion in [None, Some("try again".into())] {
            for (text, bytes, expected, fragment) in [
                (Some("row"), None, Some("row"), "\nInvalid fragment: 'row'"),
                (
                    None,
                    Some(&[1, 200][..]),
                    Some("[1, 200]"),
                    "\nInvalid bytes: [1, 200]",
                ),
                (Some(""), None, None, "\nInvalid fragment: ''"),
                (None, Some(&[][..]), None, "\nInvalid bytes: []"),
                (None, None, None, ""),
            ] {
                let error = ParseError::new(
                    "bad".to_owned(),
                    Some(2),
                    None,
                    text,
                    bytes,
                    suggestion.clone(),
                    None,
                );
                let message = error.to_string();
                let suffix = if suggestion.is_some() {
                    "\ntry again"
                } else {
                    ""
                };
                assert_eq!(
                    message,
                    format!("Parse error (event #2): bad{fragment}{suffix}")
                );
                assert_eq!(error.record().as_deref(), expected);
                let (before, record, after) = error.message_parts();
                assert_eq!(record, error.record());
                if let Some(record) = record {
                    assert!(message.contains(&record));
                    assert_eq!(message, format!("{before}{record}{after}"));
                } else {
                    assert_eq!(before, message);
                    assert!(after.is_empty());
                }
            }
        }
    }

    const BYTES_PER_RECORD: usize = 10;

    /// Minimal [InputBuffer] over a list of record ids. `flush` appends to a
    /// shared sink so a test can tell dropped records from flushed ones.
    struct TestBuffer {
        records: Vec<u64>,
        sink: Arc<Mutex<Vec<u64>>>,
    }

    impl TestBuffer {
        fn boxed(records: &[u64], sink: &Arc<Mutex<Vec<u64>>>) -> Box<dyn InputBuffer> {
            Box::new(Self {
                records: records.to_vec(),
                sink: sink.clone(),
            })
        }
    }

    impl InputBuffer for TestBuffer {
        fn flush(&mut self) -> anyhow::Result<()> {
            self.sink
                .lock()
                .unwrap()
                .extend(std::mem::take(&mut self.records));
            Ok(())
        }

        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.records.len(),
                bytes: self.records.len() * BYTES_PER_RECORD,
            }
        }

        fn hash(&self, hasher: &mut dyn Hasher) {
            for record in &self.records {
                hasher.write_u64(*record);
            }
        }

        fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
            if self.records.is_empty() {
                return None;
            }
            let n = n.min(self.records.len());
            Some(Box::new(Self {
                records: self.records.drain(0..n).collect(),
                sink: self.sink.clone(),
            }))
        }
    }

    /// A buffer that the circuit refuses to take.
    struct RefusedBuffer;

    impl InputBuffer for RefusedBuffer {
        fn flush(&mut self) -> anyhow::Result<()> {
            anyhow::bail!("the circuit refused the records")
        }

        fn len(&self) -> BufferSize {
            BufferSize {
                records: 1,
                bytes: BYTES_PER_RECORD,
            }
        }

        fn hash(&self, _hasher: &mut dyn Hasher) {}

        fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
            None
        }
    }

    /// A list of buffers flushes in order and stops at the first failure, which
    /// it returns.
    #[test]
    fn a_failed_flush_stops_a_list_of_buffers() {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let mut buffers = vec![
            TestBuffer::boxed(&[1, 2], &sink),
            Box::new(RefusedBuffer) as Box<dyn InputBuffer>,
            TestBuffer::boxed(&[3], &sink),
        ];
        let error = buffers.flush().unwrap_err();
        assert_eq!(error.to_string(), "the circuit refused the records");
        assert_eq!(*sink.lock().unwrap(), [1, 2]);

        let mut absent: Option<Box<dyn InputBuffer>> = None;
        assert!(absent.flush().is_ok());
    }

    /// A take that ends inside an inner buffer must leave the remainder behind
    /// rather than dropping it: the connector reports those records as received,
    /// so losing them stalls `pipeline_complete` forever.
    #[test]
    fn take_some_keeps_partially_drained_buffer() {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let mut nested = vec![
            TestBuffer::boxed(&[1, 2, 3], &sink),
            TestBuffer::boxed(&[4, 5, 6, 7, 8], &sink),
        ];

        // 5 records spans all of the first buffer and part of the second.
        let mut head = nested.take_some(5).expect("buffer is not empty");
        assert_eq!(head.len().records, 5);
        assert_eq!(
            InputBuffer::len(&nested).records,
            3,
            "records 6..8 were dropped"
        );

        head.flush().unwrap();
        nested.take_all().unwrap().flush().unwrap();
        assert_eq!(*sink.lock().unwrap(), vec![1, 2, 3, 4, 5, 6, 7, 8]);
    }

    /// Byte accounting must survive the same split; a leak here pins
    /// `buffered_input_bytes` above zero.
    #[test]
    fn take_some_preserves_byte_accounting() {
        let sink = Arc::new(Mutex::new(Vec::new()));
        let mut nested = vec![
            TestBuffer::boxed(&[1, 2, 3], &sink),
            TestBuffer::boxed(&[4, 5, 6, 7, 8], &sink),
        ];
        let before = InputBuffer::len(&nested);

        let head = nested.take_some(5).unwrap();
        assert_eq!(head.len() + InputBuffer::len(&nested), before);
    }

    /// Repeatedly draining in batches that do not divide the buffer sizes must
    /// still deliver every record exactly once.
    #[test]
    fn take_some_loses_no_records_across_batches() {
        for batch in 1..=9 {
            let sink = Arc::new(Mutex::new(Vec::new()));
            let mut nested = vec![
                TestBuffer::boxed(&[1, 2, 3], &sink),
                TestBuffer::boxed(&[4, 5], &sink),
                TestBuffer::boxed(&[6, 7, 8, 9], &sink),
            ];
            while let Some(mut head) = nested.take_some(batch) {
                head.flush().unwrap();
            }
            assert_eq!(
                *sink.lock().unwrap(),
                (1..=9).collect::<Vec<u64>>(),
                "batch size {batch} lost records"
            );
        }
    }
}
