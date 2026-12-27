use super::{
    InputConsumer, InputEndpoint, InputReader, InputReaderCommand, OutputEndpoint,
    OutputEndpointCallbacks, TransportInputEndpoint,
};
use crate::format::StreamSplitter;
use crate::{InputBuffer, Parser};
use anyhow::{Error as AnyError, Result as AnyResult, bail};
use crossbeam::sync::{Parker, Unparker};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{Resume, Watermark, parse_resume_info};
use feldera_types::config::FtModel;
use feldera_types::program_schema::Relation;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::size::ConfigSize;
use feldera_types::transport::file::{FileInputConfig, FileOutputConfig};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;
use std::hash::Hasher;
use std::io::{Seek, SeekFrom};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::{fs::File, io::Write, time::Duration};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tracing::{error, info_span};
use url::Url;
use xxhash_rust::xxh3::Xxh3Default;

const SLEEP: Duration = Duration::from_millis(200);

#[cfg(any(test, feature = "testing"))]
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

#[cfg(any(test, feature = "testing"))]
static BARRIERS: Mutex<BTreeMap<String, usize>> = Mutex::new(BTreeMap::new());

fn get_barrier(_name: &str) -> Option<usize> {
    #[cfg(any(test, feature = "testing"))]
    return BARRIERS.lock().unwrap().get(_name).copied();

    #[cfg(not(any(test, feature = "testing")))]
    return None;
}

#[cfg(any(test, feature = "testing"))]
pub fn set_barrier(name: &str, value: usize) {
    BARRIERS.lock().unwrap().insert(name.into(), value);
}

#[cfg(any(test, feature = "testing"))]
static FAILURES: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fn injected_failure(_name: &str) -> bool {
    #[cfg(any(test, feature = "testing"))]
    return FAILURES.lock().unwrap().contains(_name);

    #[cfg(not(any(test, feature = "testing")))]
    return false;
}

/// Makes the reader of file `name` fail with a fatal error.
#[cfg(any(test, feature = "testing"))]
pub fn set_failure(name: &str) {
    FAILURES.lock().unwrap().insert(name.into());
}

pub(crate) struct FileInputEndpoint {
    redactor: Arc<SecretRedactor>,
    config: FileInputConfig,
}

impl FileInputEndpoint {
    pub(crate) fn new(config: FileInputConfig, redactor: Arc<SecretRedactor>) -> Self {
        Self { config, redactor }
    }
}

impl InputEndpoint for FileInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        if get_barrier(&self.config.path).is_some() {
            Some(FtModel::AtLeastOnce)
        } else {
            Some(FtModel::ExactlyOnce)
        }
    }
}

impl TransportInputEndpoint for FileInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        Ok(Box::new(
            FileInputReader::new(self, consumer, parser, resume_info)
                .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?,
        ))
    }
}

pub struct FileInputReader {
    sender: UnboundedSender<InputReaderCommand>,
    unparker: Unparker,
}

fn parse_url(path: &str) -> Option<PathBuf> {
    let url = Url::parse(path).ok()?;
    if url.scheme() != "file" {
        return None;
    }
    url.to_file_path().ok()
}

impl FileInputReader {
    fn new(
        endpoint: &FileInputEndpoint,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Self> {
        let resume_info = if let Some(resume_info) = resume_info {
            Some(parse_resume_info::<Metadata>(&resume_info)?)
        } else {
            None
        };

        let config = &endpoint.config;
        let path = parse_url(&config.path).unwrap_or_else(|| PathBuf::from(&config.path));
        let file = File::open(&path).map_err(|e| {
            AnyError::msg(format!(
                "Failed to open input file '{}': {e}",
                path.display()
            ))
        })?;

        let (sender, receiver) = unbounded_channel();
        let parker = Parker::new();
        let unparker = parker.unparker().clone();
        thread::Builder::new()
            .name("file-input".to_string())
            .spawn({
                let redactor = endpoint.redactor.clone();
                let follow = config.follow;
                let path = config.path.clone();
                let buffer_size = match config.buffer_size.map(ConfigSize::as_usize) {
                    Some(size) if size > 0 => size,
                    _ => 8192,
                };
                move || {
                    // No path field: each line in the span gets it, and a path can hold
                    // partition values.
                    let _guard = info_span!("file_input").entered();
                    if let Err(error) = Self::worker_thread(
                        file,
                        path,
                        buffer_size,
                        consumer.as_ref(),
                        parser,
                        receiver,
                        follow,
                        resume_info,
                        parker,
                        &redactor,
                    ) {
                        consumer.report_diagnostic(
                            true,
                            ConnectorDiagnostic::from_anyhow(error, &redactor),
                            None,
                        );
                    }
                }
            })
            .expect("failed to spawn file-input thread");

        Ok(Self { sender, unparker })
    }

    #[allow(clippy::too_many_arguments)]
    fn worker_thread(
        mut file: File,
        path: String,
        buffer_size: usize,
        consumer: &dyn InputConsumer,
        mut parser: Box<dyn Parser>,
        mut receiver: UnboundedReceiver<InputReaderCommand>,
        follow: bool,
        resume_info: Option<Metadata>,
        parker: Parker,
        redactor: &SecretRedactor,
    ) -> AnyResult<()> {
        let mut splitter = StreamSplitter::new(parser.splitter());

        if let Some(resume_info) = resume_info {
            let offset = resume_info.offsets.end;
            file.seek(SeekFrom::Start(offset))?;
            splitter.seek(offset);
        }

        let mut staged_buffers = VecDeque::new();
        let mut staged_range = None;
        let mut staged_hasher = consumer.hasher();
        let mut staged_amt = BufferSize::default();
        let mut staged_inputs = Vec::new();
        let mut extending = false;
        let mut eof = false;
        let mut num_records = 0;
        let mut timestamp = None;

        loop {
            if injected_failure(&path) {
                bail!("injected failure reading {path}");
            }
            loop {
                let msg = receiver.try_recv();
                match msg {
                    Ok(InputReaderCommand::Extend) => {
                        extending = true;
                    }
                    Ok(InputReaderCommand::Pause) => {
                        extending = false;
                    }
                    Ok(InputReaderCommand::Queue { .. }) => {
                        if staged_buffers.is_empty() {
                            staged_buffers.push_back((
                                parser.stage(std::mem::take(&mut staged_inputs)),
                                timestamp.unwrap_or_else(Timestamp::now),
                                std::mem::take(&mut staged_amt),
                                staged_hasher.as_ref().map(|h| h.finish()),
                                staged_range.take().unwrap_or({
                                    let ofs = splitter.position();
                                    ofs..ofs
                                }),
                            ));
                            timestamp = None;
                            staged_hasher = consumer.hasher();
                        }
                        let (mut staged_buffers, timestamp, amt, hash, offsets) =
                            staged_buffers.pop_front().unwrap();
                        let seek = serde_json::to_value(Metadata {
                            offsets: offsets.clone(),
                        })
                        .unwrap();

                        if let Err(error) = staged_buffers.flush() {
                            consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(error, redactor),
                                None,
                            );
                        }
                        let resume = match get_barrier(&path) {
                            None => Resume::new_metadata_only(seek, hash),
                            Some(barrier) => {
                                num_records += amt.records;
                                if num_records < barrier {
                                    Resume::Barrier
                                } else {
                                    Resume::Seek { seek }
                                }
                            }
                        };
                        consumer.extended(amt, Some(resume), vec![Watermark::new(timestamp, None)]);
                    }
                    Ok(InputReaderCommand::Replay { metadata, .. }) => {
                        let Metadata { offsets } = serde_json_path_to_error::from_value(metadata)?;
                        file.seek(SeekFrom::Start(offsets.start))?;
                        splitter.seek(offsets.start);
                        let mut remainder = (offsets.end - offsets.start) as usize;
                        let mut total = BufferSize::empty();
                        let mut hasher = Xxh3Default::new();
                        while remainder > 0 {
                            let n = splitter.read(&mut file, buffer_size, remainder)?;
                            if n == 0 {
                                error!("file truncated since originally read");
                                break;
                            }
                            remainder -= n;
                            while let Some(chunk) = splitter.next(remainder == 0) {
                                let (mut buffer, errors) = parser.parse(chunk, None);
                                consumer.parse_errors(errors);
                                consumer.buffered(buffer.len());
                                total += buffer.len();
                                buffer.hash(&mut hasher);
                                if let Err(error) = buffer.flush() {
                                    consumer.report_diagnostic(
                                        true,
                                        ConnectorDiagnostic::from_anyhow(error, redactor),
                                        None,
                                    );
                                }
                            }
                        }
                        consumer.replayed(total, hasher.finish());
                    }
                    Ok(InputReaderCommand::Disconnect) => return Ok(()),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return Ok(()),
                }
            }

            if !extending || eof {
                parker.park();
                continue;
            }

            let n = splitter.read(&mut file, buffer_size, usize::MAX)?;
            if n == 0 {
                if follow {
                    parker.park_timeout(SLEEP);
                    continue;
                }
                eof = true;
            }
            loop {
                let start = splitter.position();
                let Some(chunk) = splitter.next(eof) else {
                    break;
                };
                let (buffer, errors) = parser.parse(chunk, None);
                consumer.parse_errors(errors);

                if let Some(buffer) = buffer {
                    // Set the timestamp we start getting new data to be staged as ingestion timestamp.
                    if timestamp.is_none() {
                        timestamp = Some(Timestamp::now());
                    }

                    let end = splitter.position();
                    let amt = buffer.len();
                    staged_amt += amt;
                    staged_range = match staged_range {
                        Some(range) => Some(range.start..end),
                        None => Some(start..end),
                    };
                    if let Some(staged_hasher) = &mut staged_hasher {
                        buffer.hash(staged_hasher);
                    }
                    staged_inputs.push(buffer);
                    consumer.buffered(amt);

                    if staged_amt.records >= consumer.max_batch_size() {
                        staged_buffers.push_back((
                            parser.stage(std::mem::take(&mut staged_inputs)),
                            timestamp.unwrap_or_else(Timestamp::now),
                            std::mem::take(&mut staged_amt),
                            staged_hasher.as_ref().map(|h| h.finish()),
                            staged_range.take().unwrap(),
                        ));
                        timestamp = None;
                        staged_hasher = consumer.hasher();
                    }
                }
            }
            if n == 0 && !follow {
                consumer.eoi();
            }
        }
    }
}

impl InputReader for FileInputReader {
    fn as_any(self: std::sync::Arc<Self>) -> std::sync::Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: super::InputReaderCommand) {
        let _ = self.sender.send(command);
        self.unparker.unpark();
    }

    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}

impl Drop for FileInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

pub(crate) struct FileOutputEndpoint {
    redactor: Arc<SecretRedactor>,
    file: File,
}

impl FileOutputEndpoint {
    pub(crate) fn new(config: FileOutputConfig, redactor: Arc<SecretRedactor>) -> AnyResult<Self> {
        let file = File::create(&config.path)
            .map_err(|e| {
                AnyError::msg(format!(
                    "Failed to create output file '{}': {e}",
                    config.path
                ))
            })
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &redactor))?;
        Ok(Self { file, redactor })
    }
}

impl OutputEndpoint for FileOutputEndpoint {
    fn connect(&mut self, _callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        Ok(())
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()> {
        self.file
            .write_all(buffer)
            .and_then(|()| self.file.sync_all())
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e.into(), &self.redactor).into())
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        Err(ConnectorDiagnostic::fixed(
            "File output transport does not support key-value pairs. \
This output endpoint was configured with a data format that produces outputs as key-value pairs; \
however the File transport does not support this representation.",
        )
        .into())
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    offsets: Range<u64>,
}

#[cfg(any(test, feature = "testing"))]
pub mod test {
    use crate::test::{engine_test, input_pipeline, published_schema};
    use feldera_adapterlib::test::{
        ConnectorTestEngine, InputOptions, Updates, default_timeout_ms, wait, wait_for_rows,
    };
    use feldera_types::program_schema::{ColumnType, Field, Relation};
    use serde_json::json;
    use std::{collections::BTreeMap, io::Write, thread::sleep, time::Duration};
    use tempfile::NamedTempFile;
    use url::Url;

    /// The table that the cases read into.
    pub fn relation() -> Relation {
        Relation::new(
            "file_input".into(),
            vec![
                Field::new("s".into(), ColumnType::varchar(false)),
                Field::new("b".into(), ColumnType::boolean(false)),
                Field::new("i".into(), ColumnType::bigint(false)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// The rows that each case writes.
    fn rows() -> Updates {
        Updates::from_json(
            published_schema(&relation()),
            &[
                (1, r#"{"s": "foo", "b": true, "i": 10}"#),
                (1, r#"{"s": "bar", "b": false, "i": -10}"#),
            ],
        )
        .unwrap()
    }

    /// A CSV file with a header row and `|` delimiters, read through a 5-byte buffer, arrives in
    /// order once the endpoint starts.
    #[engine_test]
    pub fn csv_file_nofollow(engine: &dyn ConnectorTestEngine) {
        let file = NamedTempFile::new().unwrap();
        file.as_file()
            .write_all(b"s|b|i\nfoo|true|10\nbar|false|-10\n")
            .unwrap();
        let config = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": {
                "name": "file_input",
                "config": { "path": file.path(), "buffer_size_bytes": 5 }
            },
            "format": { "name": "csv", "config": { "delimiter": "|", "headers": true } }
        }))
        .unwrap();
        let pipeline =
            input_pipeline(engine, &relation(), &InputOptions::default(), config).unwrap();

        sleep(Duration::from_millis(10));
        assert!(!pipeline.consumer.state().eoi);

        pipeline.reader.extend();
        let updates = wait_for_rows(pipeline.collection.as_ref(), 2, || {
            pipeline.reader.queue(false)
        });
        assert_eq!(updates, rows());
    }

    /// A followed file, named by a `file://` URL, delivers each append in order, and a record
    /// that does not parse is an error that inserts nothing.
    #[engine_test]
    pub fn csv_file_follow(engine: &dyn ConnectorTestEngine) {
        let file = NamedTempFile::new().unwrap();
        let config = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": {
                "name": "file_input",
                "config": {
                    "path": Url::from_file_path(file.path()).unwrap(),
                    "buffer_size_bytes": 5,
                    "follow": true
                }
            },
            "format": { "name": "csv" }
        }))
        .unwrap();
        let pipeline =
            input_pipeline(engine, &relation(), &InputOptions::default(), config).unwrap();
        pipeline.reader.extend();

        for _ in 0..10 {
            file.as_file()
                .write_all(b"foo,true,10\nbar,false,-10\n")
                .unwrap();
            file.as_file().flush().unwrap();
            sleep(Duration::from_millis(10));
            assert!(!pipeline.consumer.state().eoi);

            let updates = wait_for_rows(pipeline.collection.as_ref(), 2, || {
                pipeline.reader.queue(false)
            });
            assert_eq!(updates, rows());
            pipeline.consumer.reset();
            pipeline.collection.reset();
        }

        pipeline.consumer.on_error(Some(Box::new(|_, _| {})));
        pipeline.parser.on_error(Some(Box::new(|_, _| {})));
        file.as_file().write_all(b"xxx\n").unwrap();
        file.as_file().flush().unwrap();
        wait(
            || {
                pipeline.reader.queue(false);
                let state = pipeline.parser.state();
                state
                    .parser_result
                    .as_ref()
                    .is_some_and(|errors| !errors.is_empty())
            },
            default_timeout_ms(),
        )
        .unwrap();
        assert!(pipeline.collection.is_empty());
        pipeline.reader.disconnect();
    }
}
