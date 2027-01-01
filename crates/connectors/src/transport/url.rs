use super::{
    InputConsumer, InputEndpoint, InputReader, InputReaderCommand, TransportInputEndpoint,
};
use crate::{InputBuffer, Parser, ensure_default_crypto_provider, format::StreamSplitter};
use actix::System;
use actix_web::http::StatusCode;
use actix_web::{
    dev::{Decompress, Payload},
    http::header::{ByteRangeSpec, CONTENT_RANGE, ContentRangeSpec, Range as ActixRange},
};
use anyhow::{Result as AnyResult, anyhow, bail};
use awc::error::HeaderValue;
use awc::{Client, ClientResponse, Connector, http::header::HeaderMap};
use bytes::Bytes;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{InputCommandReceiver, Resume, Watermark};
use feldera_types::config::FtModel;
use feldera_types::program_schema::Relation;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::url::UrlInputConfig;
use futures::{StreamExt, future::OptionFuture};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use std::thread;
use std::{
    cmp::{Ordering, min},
    collections::VecDeque,
    hash::Hasher,
    ops::Range,
    str::FromStr,
    sync::Arc,
    time::Duration,
};
use tokio::{
    select,
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::{Instant, sleep_until},
};
use tracing::{info_span, warn};
use xxhash_rust::xxh3::Xxh3Default;

pub(crate) struct UrlInputEndpoint {
    redactor: Arc<SecretRedactor>,
    config: Arc<UrlInputConfig>,
}

impl UrlInputEndpoint {
    pub(crate) fn new(config: UrlInputConfig, redactor: Arc<SecretRedactor>) -> Self {
        Self {
            redactor,
            config: Arc::new(config),
        }
    }
}

impl InputEndpoint for UrlInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for UrlInputEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        seek: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        Ok(Box::new(
            UrlInputReader::new(self, consumer, parser, seek)
                .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?,
        ))
    }
}

struct UrlStream<'a> {
    client: Client,
    path: &'a str,

    response: Option<ClientResponse<Decompress<Payload>>>,
    next_read_ofs: u64,

    buffer: Bytes,
    ofs: u64,
}

/// Starting offset of the response sent by the server, determined based on
/// the status code and the `Content-Range` HTTP header that could be present.
/// The offset is the first byte position.
///
/// - If its status code is 2xx, it will return zero offset.
///   An error will be returned if it still has a `Content-Range` header
///   because the header only has a meaning for status code 206 and 416:
///   <https://datatracker.ietf.org/doc/html/rfc9110#name-content-range>
///
/// - If its status code is 206 PARTIAL CONTENT, the first byte position of
///   the single `Content-Range` will be returned. An error will be returned
///   if no range is returned, the range is not a byte range, the range is
///   unsatisfiable, or more than one range is returned.
fn get_response_starting_offset(status: StatusCode, headers: &HeaderMap) -> AnyResult<u64> {
    if status != StatusCode::PARTIAL_CONTENT {
        if headers.get(CONTENT_RANGE).is_some() {
            bail!(
                "HTTP response contains the Content-Range header but its status code ({}) is not 206 Partial Content",
                status
            );
        }
        Ok(0)
    } else {
        let content_range_values: Vec<&HeaderValue> = headers.get_all(CONTENT_RANGE).collect();
        match content_range_values[..] {
            [] => {
                bail!("HTTP response is 206 Partial Content but has no Content-Range header");
            }
            [range] => match ContentRangeSpec::from_str(range.to_str()?)? {
                ContentRangeSpec::Bytes {
                    range: Some((start, _)),
                    ..
                } => Ok(start),
                ContentRangeSpec::Bytes { range: None, .. } => {
                    bail!(
                        "HTTP response is 206 Partial Content but has a Content-Range which indicates it is unsatisfiable"
                    );
                }
                other => {
                    bail!(
                        "expected byte range in HTTP response Content-Range header, instead received: {other}"
                    );
                }
            },
            _ => {
                bail!(
                    "HTTP response should have only a single Content-Range header, but {} are present",
                    content_range_values.len()
                );
            }
        }
    }
}

impl<'a> UrlStream<'a> {
    /// HTTP request timeout to receive the initial response (e.g., status code).
    /// This does not include the time to receive the content itself following it.
    const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

    pub fn new(path: &'a str) -> Self {
        Self {
            client: Client::builder().connector(Connector::new()).finish(),
            path,
            response: None,
            next_read_ofs: 0,
            buffer: Bytes::new(),
            ofs: 0,
        }
    }

    pub async fn read(&mut self, limit: usize) -> AnyResult<Option<Bytes>> {
        loop {
            if !self.buffer.is_empty() {
                let n = min(limit, self.buffer.len());
                self.ofs += n as u64;
                return Ok(Some(self.buffer.split_to(n)));
            }

            if self.response.is_none() {
                let mut request = self.client.get(self.path);

                // Attempt to request data only from the offset we left off previously by inserting
                // a `Range` header. This is only an attempt, as the server can decide to ignore it.
                if self.ofs > 0 {
                    request = request
                        .insert_header(ActixRange::Bytes(vec![ByteRangeSpec::From(self.ofs)]));
                }

                let response = request
                    .timeout(Self::HTTP_REQUEST_TIMEOUT)
                    .send()
                    .await
                    .map_err(
                        // `awc` intentionally uses errors that aren't `Sync`, but
                        // `anyhow::Error` requires `Sync`.  Transform the error so we can
                        // return it.
                        |error| anyhow!("{error}"),
                    )?;
                let status = response.status();
                // info!("HTTP response status code: {}", status);

                if status.as_u16() == StatusCode::RANGE_NOT_SATISFIABLE {
                    warn!(
                        "Received HTTP status code 416 (RANGE_NOT_SATISFIABLE)--connector has reached the end of input."
                    );
                    return Ok(None);
                }

                // All 2xx status codes are considered valid, including ones that don't provide content.
                // Note that redirection (3xx) is not followed and will also result in an error.
                if !status.is_success() {
                    bail!(
                        "HTTP status code of response ({}) is not success (2xx)",
                        status
                    );
                }

                // It is possible that the server returns an earlier offset (generally, 0),
                // especially when it does not support a partial response. However, it is
                // not acceptable if it returns a later offset.
                self.next_read_ofs = get_response_starting_offset(status, response.headers())?;
                if self.next_read_ofs > self.ofs {
                    Err(anyhow!(
                        "HTTP response skipped past data we need, by starting at {} instead of {}",
                        self.next_read_ofs,
                        self.ofs
                    ))?
                }

                self.response = Some(response);
            };

            let Some(result) = self.response.as_mut().unwrap().next().await else {
                // End of stream.
                return Ok(None);
            };

            // Get the data and its starting offset from the beginning of
            // the URL.
            let data = result?;
            let data_ofs = self.next_read_ofs;
            self.next_read_ofs += data.len() as u64;

            // Extract a chunk of data that can be returned to our
            // caller. If this is nonempty, then `self.ofs` is its starting
            // offset from the beginning of the URL.
            self.buffer = match data_ofs.cmp(&self.ofs) {
                Ordering::Equal => data,
                Ordering::Less => {
                    let skip = (self.ofs - data_ofs) as usize;
                    if skip < data.len() {
                        data.slice(skip..)
                    } else {
                        Bytes::new()
                    }
                }
                Ordering::Greater => unreachable!(),
            };
        }
    }

    fn seek(&mut self, ofs: u64) {
        if ofs != self.ofs {
            self.ofs = ofs;
            self.disconnect();
        }
    }

    fn disconnect(&mut self) {
        self.response = None;
        self.buffer = Bytes::new();
    }

    fn is_connected(&self) -> bool {
        self.response.is_some()
    }
}

struct UrlInputReader {
    sender: UnboundedSender<InputReaderCommand>,
}

impl UrlInputReader {
    fn new(
        endpoint: &UrlInputEndpoint,
        consumer: Box<dyn InputConsumer>,
        mut parser: Box<dyn Parser>,
        seek: Option<serde_json::Value>,
    ) -> AnyResult<Self> {
        let (sender, receiver) = unbounded_channel();
        thread::Builder::new()
            .name("url-connector".to_string())
            .spawn({
                let config = endpoint.config.clone();
                let redactor = endpoint.redactor.clone();
                move || {
                    // No URL field: each line in the span gets it, and a URL can hold
                    // partition values or a signature.
                    let _guard = info_span!("url_input").entered();
                    System::new().block_on(async move {
                        if let Err(error) = Self::worker_thread(
                            config,
                            &mut parser,
                            receiver,
                            consumer.as_ref(),
                            seek,
                            &redactor,
                        )
                        .await
                        {
                            consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(error, &redactor),
                                None,
                            );
                        };
                    });
                }
            })
            .expect("failed to spawn URL connector thread");

        Ok(Self { sender })
    }

    async fn worker_thread(
        config: Arc<UrlInputConfig>,
        parser: &mut Box<dyn Parser>,
        command_receiver: UnboundedReceiver<InputReaderCommand>,
        consumer: &dyn InputConsumer,
        seek: Option<serde_json::Value>,
        redactor: &SecretRedactor,
    ) -> AnyResult<()> {
        ensure_default_crypto_provider();

        let mut command_receiver = InputCommandReceiver::<Metadata, ()>::new(command_receiver);
        let offset = if let Some(metadata) = seek {
            let metadata = serde_json_path_to_error::from_value::<Metadata>(metadata)
                .map_err(|e| anyhow!("error deserializing checkpointed connector metadata: {e}"))?;
            metadata.offsets.end
        } else {
            0
        };

        let mut splitter = StreamSplitter::new(parser.splitter());
        let mut stream = UrlStream::new(&config.path);
        stream.seek(offset);
        splitter.seek(offset);

        while let Some((Metadata { offsets }, ())) = command_receiver.recv_replay().await? {
            stream.seek(offsets.start);
            splitter.seek(offsets.start);
            let mut remainder = (offsets.end - offsets.start) as usize;
            let mut total = BufferSize::empty();
            let mut hasher = Xxh3Default::new();
            while remainder > 0 {
                let bytes = stream.read(remainder).await?;
                let Some(bytes) = bytes else {
                    return Err(anyhow!("unexpected end of data replaying read from URL"));
                };
                splitter.append(&bytes);
                remainder -= bytes.len();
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

        let mut queue = VecDeque::<(Range<u64>, Box<dyn InputBuffer>, Timestamp)>::new();

        // The time at which we will disconnect from the server, if we are
        // paused when this time arrives.
        let mut deadline = None;

        let mut extending = false;
        let mut eof = false;
        loop {
            let running = extending && !eof;
            if running || !stream.is_connected() {
                deadline = None;
            } else if deadline.is_none() {
                // If the pause timeout is so big that it overflows `Instant`,
                // leave it as `None` and we'll just never timeout.
                deadline = Instant::now().checked_add(config.pause_linger().into());
            }
            let disconnect: OptionFuture<_> = deadline.map(sleep_until).into();

            // Use timestamp before we start reading data from the stream as ingestion timestamp
            // for all records derived from the next input chunk.
            let timestamp = Timestamp::now();

            select! {
                _ = disconnect, if deadline.is_some() => {
                    stream.disconnect()
                },
                command = command_receiver.recv() => {
                    match command? {
                        command @ InputReaderCommand::Replay{..} => {
                            unreachable!("{command:?} must be at the beginning of the command stream")
                        }
                        InputReaderCommand::Extend => {
                            extending = true;
                        }
                        InputReaderCommand::Pause => {
                            extending = false;
                        }
                        InputReaderCommand::Queue{..} => {
                            let mut total = BufferSize::empty();
                            let mut hasher = consumer.hasher();
                            let limit = consumer.max_batch_size();
                            let mut range: Option<Range<u64>> = None;
                            let mut watermarks = Vec::new();

                            while let Some((offsets, mut buffer, timestamp)) = queue.pop_front() {
                                range = match range {
                                    Some(range) => Some(range.start..offsets.end),
                                    None => Some(offsets),
                                };
                                total += buffer.len();
                                if let Some(hasher) = hasher.as_mut() {
                                    buffer.hash(hasher);
                                }
                                if let Err(error) = buffer.flush() {
                                    consumer.report_diagnostic(true, ConnectorDiagnostic::from_anyhow(error, redactor), None);
                                }
                                watermarks.push(Watermark::new(timestamp, None));
                                if total.records >= limit {
                                    break;
                                }
                            }
                            let seek = serde_json::to_value(Metadata {
                                    offsets: range.unwrap_or_else(|| {
                                        let ofs = splitter.position();
                                        ofs..ofs
                                    }),
                            }).unwrap();
                            consumer.extended(total, Some(Resume::new_metadata_only(seek, hasher.map(|h| h.finish()))), watermarks);
                        }
                        InputReaderCommand::Disconnect => return Ok(()),
                    }
                },
                bytes = stream.read(usize::MAX), if running => {
                    match bytes? {
                        None => eof = true,
                        Some(bytes) => splitter.append(&bytes),
                    };
                    loop {
                        let start = splitter.position();
                        let Some(chunk) = splitter.next(eof) else {
                            break;
                        };
                        let (buffer, errors) = parser.parse(chunk, None);
                        consumer.buffered(buffer.len());
                        consumer.parse_errors(errors);

                        if let Some(buffer) = buffer {
                            let end = splitter.position();
                            queue.push_back((start..end, buffer, timestamp));
                        }
                    }
                    if eof {
                        consumer.eoi();
                        stream.disconnect();
                    }
                },
            };
        }
    }
}

impl InputReader for UrlInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        let _ = self.sender.send(command);
    }

    fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
}

impl Drop for UrlInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    offsets: Range<u64>,
}

#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test {
    use crate::test::{InputPipeline, engine_test, input_pipeline, published_schema};
    use actix::System;
    use actix_web::{
        App, FromRequest, Handler, HttpResponse, HttpServer, Responder, middleware,
        web::{self, Bytes},
    };
    use async_stream::stream;
    use feldera_adapterlib::test::{ConnectorTestEngine, InputOptions, Updates, wait};
    use feldera_types::program_schema::{ColumnType, Field, Relation};
    use serde_json::json;
    use std::{
        collections::BTreeMap,
        io::Error as IoError,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
            mpsc::channel,
        },
        thread,
    };
    use tokio::sync::watch;

    /// The table that the cases read into.
    pub fn relation() -> Relation {
        Relation::new(
            "url_input".into(),
            vec![
                Field::new("s".into(), ColumnType::varchar(false)),
                Field::new("b".into(), ColumnType::boolean(false)),
                Field::new("i".into(), ColumnType::bigint(false)),
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// Starts an HTTP server whose route `/test.csv` answers with `response`, and opens a URL
    /// endpoint with `pause_timeout` that reads the CSV at `path` on it into a fresh table.
    fn setup<F, Args>(
        engine: &dyn ConnectorTestEngine,
        response: F,
        path: &str,
        pause_timeout: u32,
    ) -> InputPipeline
    where
        F: Handler<Args> + Send,
        Args: FromRequest + 'static,
        F::Output: Responder + 'static,
    {
        let (sender, receiver) = channel();
        thread::Builder::new()
            .name("url-connector-test".to_string())
            .spawn(move || {
                System::new().block_on(async {
                    let server = HttpServer::new(move || {
                        App::new()
                            .wrap(middleware::Logger::default())
                            .service(web::resource("/test.csv").to(response.clone()))
                    })
                    .workers(1)
                    // Drops the response as soon as the client disconnects.
                    .h1_allow_half_closed(false)
                    .bind(("127.0.0.1", 0))
                    .unwrap();
                    sender.send(server.addrs()[0]).unwrap();
                    server.run().await.unwrap();
                });
            })
            .expect("failed to spawn test thread");
        let address = receiver.recv().unwrap();
        let config = serde_json::from_value(json!({
            "stream": "test_input",
            "transport": {
                "name": "url_input",
                "config": { "path": format!("http://{address}/{path}"), "pause_timeout": pause_timeout }
            },
            "format": { "name": "csv" }
        }))
        .unwrap();
        input_pipeline(engine, &relation(), &InputOptions::default(), config).unwrap()
    }

    /// Queues what the endpoint of `pipeline` buffered, and waits until the endpoint did so.
    ///
    /// An endpoint handles commands in order, so the commands before this one took effect too. A
    /// test that relies on it sends every Queue command through this function: the function takes
    /// the next answer for its own.
    pub fn queue_and_wait(pipeline: &InputPipeline) {
        let queued = pipeline.consumer.state().n_extended;
        pipeline.reader.queue(false);
        wait("the endpoint to handle the Queue command", || {
            pipeline.consumer.state().n_extended > queued
        })
        .unwrap();
    }

    /// Waits until the endpoint of `pipeline` parsed `count` records since it opened, and returns
    /// the rows that arrived in the table.
    ///
    /// Queues once, after the records: a command that arrives before the server answers makes the
    /// endpoint send its request again.
    fn read_rows(pipeline: &InputPipeline, count: usize) -> Updates {
        let parsed = || {
            let state = pipeline.parser.state();
            state.data.iter().filter(|byte| **byte == b'\n').count()
        };
        wait(&format!("the endpoint to read {count} records"), || {
            parsed() >= count
        })
        .unwrap_or_else(|timeout| panic!("{timeout}; it read {}", parsed()));
        queue_and_wait(pipeline);
        pipeline.collection.updates().unwrap()
    }

    /// A document arrives in order once the endpoint starts.
    #[engine_test]
    pub fn success(engine: &dyn ConnectorTestEngine) {
        let pipeline = setup(
            engine,
            || async { "foo,true,10\nbar,false,-10\n" },
            "test.csv",
            60,
        );
        queue_and_wait(&pipeline);
        assert!(pipeline.parser.state().data.is_empty());
        assert!(!pipeline.consumer.state().eoi);

        pipeline.reader.extend();
        assert_eq!(
            read_rows(&pipeline, 2),
            Updates::from_json(
                published_schema(&relation()),
                &[
                    (1, r#"{"s": "foo", "b": true, "i": 10}"#),
                    (1, r#"{"s": "bar", "b": false, "i": -10}"#),
                ],
            )
            .unwrap()
        );
    }

    /// A request for a path that the server does not have is an endpoint error, once the endpoint
    /// starts.
    #[engine_test]
    pub fn failure(engine: &dyn ConnectorTestEngine) {
        let pipeline = setup(engine, || async { "" }, "nonexistent", 60);
        pipeline.consumer.on_error(Some(Box::new(|_, _| ())));
        queue_and_wait(&pipeline);
        assert!(pipeline.consumer.state().endpoint_error.is_none());
        assert!(pipeline.parser.state().data.is_empty());
        assert!(!pipeline.consumer.state().eoi);

        pipeline.reader.extend();
        wait("the endpoint to report an error", || {
            pipeline.consumer.state().endpoint_error.is_some()
        })
        .unwrap();
    }

    /// The number of records in a [`Document`].
    const RECORDS: usize = 100;

    /// A CSV document that each response sends from the start, as far as the test released it.
    #[derive(Default)]
    struct Document {
        /// The number of records that the test released. Each open response subscribes to it.
        released: watch::Sender<usize>,
        requests: AtomicUsize,
    }

    impl Document {
        async fn respond(self: Arc<Self>) -> HttpResponse {
            self.requests.fetch_add(1, Ordering::Relaxed);
            let mut released = self.released.subscribe();
            HttpResponse::Ok().streaming::<_, IoError>(stream! {
                for i in 0..RECORDS {
                    released.wait_for(|count| *count > i).await.unwrap();
                    yield Ok(Bytes::from(format!("foo,true,{i}\n")));
                }
            })
        }

        fn requests(&self) -> usize {
            self.requests.load(Ordering::Relaxed)
        }
    }

    /// Reads a [`Document`], and pauses and resumes the endpoint in the middle. A `pause_timeout`
    /// of 0 drops the connection during the pause.
    fn check_pause(engine: &dyn ConnectorTestEngine, pause_timeout: u32) {
        let document = Arc::new(Document::default());
        let pipeline = setup(
            engine,
            {
                let document = document.clone();
                move || document.clone().respond()
            },
            "test.csv",
            pause_timeout,
        );
        queue_and_wait(&pipeline);
        assert_eq!(document.requests(), 0, "a paused endpoint sent a request");

        pipeline.reader.extend();
        for count in [10, 50] {
            document.released.send_replace(count);
            assert_eq!(read_rows(&pipeline, count).len(), count);
        }

        pipeline.reader.pause();
        queue_and_wait(&pipeline);
        if pause_timeout == 0 {
            wait("the endpoint to drop the connection", || {
                document.released.receiver_count() == 0
            })
            .unwrap();
        }
        document.released.send_replace(RECORDS);
        // Each command gives an endpoint that still reads a turn to do so.
        for _ in 0..10 {
            queue_and_wait(&pipeline);
        }
        assert_eq!(pipeline.collection.len(), 50, "a paused endpoint read on");

        // After it reconnects, the endpoint skips the records that it already has.
        pipeline.reader.extend();
        let updates = read_rows(&pipeline, RECORDS);
        let expected: Vec<String> = (0..RECORDS)
            .map(|i| format!(r#"{{"s": "foo", "b": true, "i": {i}}}"#))
            .collect();
        let expected: Vec<(i64, &str)> = expected.iter().map(|row| (1, row.as_str())).collect();
        assert_eq!(
            updates,
            Updates::from_json(published_schema(&relation()), &expected).unwrap()
        );
        let expected_requests = if pause_timeout == 0 { 2 } else { 1 };
        assert_eq!(document.requests(), expected_requests);
    }

    /// With a `pause_timeout` of 0, a pause drops the connection, and a resume reconnects.
    #[engine_test]
    pub fn pause_with_reconnect(engine: &dyn ConnectorTestEngine) {
        check_pause(engine, 0);
    }

    /// With a long `pause_timeout`, the connection stays up across a pause.
    #[engine_test]
    pub fn pause_without_reconnect(engine: &dyn ConnectorTestEngine) {
        check_pause(engine, u32::MAX);
    }
}
