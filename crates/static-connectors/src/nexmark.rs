//! An input adapter that generates Nexmark event input data.
//!
//! The adapter needs the static engine's crates, so it registers an
//! [`InputTransportFactory`], through which
//! the shared transport factory builds its endpoints.

use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;

use feldera_adapterlib::format::BufferSize;
use feldera_adapterlib::transport::{InputReaderCommand, Resume, Watermark, parse_resume_info};
use feldera_types::config::{FtModel, TransportConfig};
use jiff::Timestamp;
use std::cmp::min;
use std::collections::VecDeque;
use std::hash::Hasher;
use std::io::Cursor;
use std::mem;
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::sync::{Barrier, Weak};
use std::thread::{self};
use tokio::sync::broadcast::{Receiver as BroadcastReceiver, channel as broadcast_channel};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use xxhash_rust::xxh3::Xxh3Default;

use anyhow::{Result as AnyResult, anyhow};
use csv::{Writer as CsvWriter, WriterBuilder as CsvWriterBuilder};
use dbsp_connectors::format::InputBuffer;
use dbsp_connectors::transport::InputTransportFactory;
use dbsp_connectors::{InputConsumer, InputEndpoint, InputReader, Parser, TransportInputEndpoint};
use dbsp_nexmark::generator::RandomGenerator;
use dbsp_nexmark::model::Event;
use dbsp_nexmark::{config::GeneratorOptions, generator::config::Config as GeneratorConfig};
use enum_map::EnumMap;
use feldera_types::program_schema::Relation;
use feldera_types::transport::nexmark::{NexmarkInputConfig, NexmarkInputOptions, NexmarkTable};
use rand::rngs::SmallRng;
use serde::{Deserialize, Serialize};

use feldera_adapterlib::transport::InputCommandReceiver;

pub(crate) struct NexmarkEndpoint {
    redactor: Arc<SecretRedactor>,
    config: NexmarkInputConfig,
}

impl NexmarkEndpoint {
    pub(crate) fn new(config: NexmarkInputConfig, redactor: Arc<SecretRedactor>) -> Self {
        Self { config, redactor }
    }
}

impl InputEndpoint for NexmarkEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
}

impl TransportInputEndpoint for NexmarkEndpoint {
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        _schema: Relation,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        Ok(Box::new(
            InputGenerator::new(
                &self.config,
                consumer,
                parser,
                resume_info,
                self.redactor.clone(),
            )
            .map_err(|e| ConnectorDiagnostic::from_anyhow(e, &self.redactor))?,
        ))
    }
}

struct InputGenerator {
    table: NexmarkTable,
    consumer: Box<dyn InputConsumer>,
    inner: Arc<Inner>,
}

impl InputGenerator {
    pub fn new(
        config: &NexmarkInputConfig,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        resume_info: Option<serde_json::Value>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let resume_info = if config.table != NexmarkTable::Bid {
            None
        } else if let Some(resume_info) = resume_info {
            Some(parse_resume_info::<Metadata>(&resume_info)?)
        } else {
            None
        };
        let mut guard = INNER.lock().unwrap();
        let inner = guard.upgrade().unwrap_or_else(|| {
            let inner = Arc::new(Inner::new());
            *guard = Arc::downgrade(&inner);
            inner
        });
        drop(guard);

        inner.configure(config, consumer.clone(), parser, resume_info, redactor)?;

        Ok(Self {
            table: config.table,
            consumer,
            inner,
        })
    }
}

impl InputReader for InputGenerator {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        match self.table {
            NexmarkTable::Bid => {
                let _ = self.inner.command_sender.send(command);
            }
            _ => match command {
                InputReaderCommand::Replay { .. } => self.consumer.replayed(BufferSize::empty(), 0),
                InputReaderCommand::Extend => (),
                InputReaderCommand::Pause => (),
                InputReaderCommand::Queue { .. } => {
                    self.consumer.extended(
                        BufferSize::empty(),
                        Some(Resume::Replay {
                            seek: serde_json::Value::Null,
                            replay: rmpv::Value::Nil,
                            hash: 0,
                        }),
                        Vec::new(),
                    );
                }
                InputReaderCommand::Disconnect => (),
            },
        }
    }

    fn is_closed(&self) -> bool {
        match self.table {
            // The worker thread exits after a fatal error.
            NexmarkTable::Bid => self.inner.command_sender.is_closed(),
            // The other tables act on each command inside `request`.
            _ => false,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Metadata {
    event_ids: Range<u64>,
}

static INNER: Mutex<Weak<Inner>> = Mutex::new(Weak::new());

type TableConsumer = (Box<dyn InputConsumer>, Arc<SecretRedactor>);

struct InnerInit {
    /// Options, which can be set from any of the tables but only from one of them.
    options: Option<NexmarkInputOptions>,

    /// The per-table parsers.
    parsers: EnumMap<NexmarkTable, Option<Box<dyn Parser>>>,

    /// The per-table consumers.
    consumers: EnumMap<NexmarkTable, Option<TableConsumer>>,

    command_receiver: UnboundedReceiver<InputReaderCommand>,
}

impl InnerInit {
    pub fn new(command_receiver: UnboundedReceiver<InputReaderCommand>) -> Self {
        Self {
            options: None,
            parsers: EnumMap::default(),
            consumers: EnumMap::default(),
            command_receiver,
        }
    }
    pub fn configure(
        &mut self,
        config: &NexmarkInputConfig,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<()> {
        if self.parsers[config.table].is_some() {
            return Err(anyhow!(
                "more than one Nexmark input connector for {:?}",
                config.table
            ));
        }
        self.parsers[config.table] = Some(parser);
        self.consumers[config.table] = Some((consumer, redactor));

        if config.options.is_some() {
            if self.options.is_some() {
                return Err(anyhow!(
                    "can't configure Nexmark options from two different connectors"
                ));
            }
            self.options.clone_from(&config.options);
        }
        Ok(())
    }
    pub fn fully_configured(&self) -> bool {
        self.parsers.values().all(|p| p.is_some())
    }
    pub fn start_worker(self, resume_info: Option<Metadata>) {
        assert!(self.fully_configured());

        let Self {
            options,
            consumers,
            parsers,
            command_receiver,
        } = self;

        let options = options.unwrap_or_default();
        let consumers = consumers.map(|_table, consumer| consumer.unwrap());
        let parsers = parsers.map(|_table, parser| parser.unwrap());

        thread::Builder::new()
            .name(String::from("nexmark"))
            .spawn({
                move || {
                    if let Err(error) = worker_thread(
                        options,
                        parsers,
                        consumers.clone(),
                        command_receiver,
                        resume_info,
                    ) {
                        let error = LibraryError::from(error);
                        for (consumer, redactor) in consumers.values() {
                            consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_library(&error, redactor),
                                None,
                            );
                        }
                    }
                }
            })
            .unwrap();
    }
}

enum InnerStatus {
    Initializing(InnerInit),
    Running,
}

struct Inner {
    status: Mutex<InnerStatus>,
    command_sender: UnboundedSender<InputReaderCommand>,
}

impl Inner {
    pub fn new() -> Self {
        let (command_sender, command_receiver) = unbounded_channel();
        Self {
            status: Mutex::new(InnerStatus::Initializing(InnerInit::new(command_receiver))),
            command_sender,
        }
    }
    pub fn configure(
        &self,
        config: &NexmarkInputConfig,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        resume_info: Option<Metadata>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<()> {
        let mut status = self.status.lock().unwrap();
        match &mut *status {
            InnerStatus::Running => Err(anyhow!(
                "more than one Nexmark input connector for {:?}",
                config.table
            )),
            InnerStatus::Initializing(init) => {
                init.configure(config, consumer, parser, redactor)?;
                if init.fully_configured() {
                    let InnerStatus::Initializing(init) =
                        mem::replace(&mut *status, InnerStatus::Running)
                    else {
                        unreachable!()
                    };
                    init.start_worker(resume_info);
                }
                Ok(())
            }
        }
    }
}

/// Returns a CSV writer with our style for `inner`.
fn make_csv_writer(inner: Vec<u8>) -> CsvWriter<Cursor<Vec<u8>>> {
    CsvWriterBuilder::new()
        .has_headers(false)
        .from_writer(Cursor::new(inner))
}

/// Main thread of the Nexmark connector.
fn worker_thread(
    options: NexmarkInputOptions,
    parsers: EnumMap<NexmarkTable, Box<dyn Parser>>,
    consumers: EnumMap<NexmarkTable, TableConsumer>,
    command_receiver: UnboundedReceiver<InputReaderCommand>,
    resume_info: Option<Metadata>,
) -> AnyResult<()> {
    let mut command_receiver = InputCommandReceiver::<Metadata, ()>::new(command_receiver);

    let (bid_consumer, redactor) = &consumers[NexmarkTable::Bid];

    // Start all the generator threads.
    let barrier = Arc::new(Barrier::new(options.threads + 1));
    let queue = Arc::new(Mutex::new(VecDeque::new()));
    let (bcast_sender, _) = broadcast_channel(4);
    let generators = (0..options.threads)
        .map(|index| {
            let options = options.clone();
            let parsers = EnumMap::from_fn(|table| parsers[table].fork());
            let consumer = bid_consumer.clone();
            let queue = queue.clone();
            let barrier = barrier.clone();
            let bcast_receiver = bcast_sender.subscribe();
            thread::Builder::new()
                .name(format!("nexmark-{index}"))
                .spawn(move || {
                    generate_thread(
                        options,
                        parsers,
                        consumer,
                        queue,
                        index,
                        barrier,
                        bcast_receiver,
                    )
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    drop(parsers);

    let mut next_event_id = if let Some(metadata) = resume_info {
        metadata.event_ids.end
    } else {
        0
    };

    while let Some((Metadata { event_ids }, ())) = command_receiver.blocking_recv_replay()? {
        let _ = bcast_sender.send(event_ids.clone());
        barrier.wait();
        let mut total = BufferSize::empty();
        let mut hasher = Xxh3Default::new();
        for (_events, mut buffer, _timestamp) in queue.lock().unwrap().drain(..) {
            total += buffer.len();
            buffer.hash(&mut hasher);
            if let Err(error) = buffer.flush() {
                bid_consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(error, redactor),
                    None,
                );
            }
        }
        bid_consumer.replayed(total, hasher.finish());
        next_event_id = event_ids.end;
    }

    let batch_size = options.threads as u64 * options.batch_size_per_thread;
    let mut running = false;
    let mut eoi = false;
    loop {
        let command = if running && !eoi {
            command_receiver.try_recv()?
        } else {
            Some(command_receiver.blocking_recv()?)
        };
        match command {
            Some(InputReaderCommand::Replay { .. }) => {
                unreachable!("{command:?} must be at the beginning of the command stream")
            }
            Some(InputReaderCommand::Extend) => running = true,
            Some(InputReaderCommand::Pause) => running = false,
            Some(InputReaderCommand::Queue { .. }) => {
                let mut total = BufferSize::empty();
                let mut hasher = bid_consumer.hasher();
                let n = options.max_step_size_per_thread as usize * options.threads;
                let mut events: Option<Range<u64>> = None;
                let mut watermarks = Vec::new();

                while total.records < n {
                    let mut queue = queue.lock().unwrap();
                    if queue.is_empty() {
                        break;
                    }
                    for _ in 0..3 * options.threads {
                        let (range, mut buffer, timestamp) = queue.pop_front().unwrap();
                        watermarks.push(Watermark::new(timestamp, None));
                        events = match events {
                            Some(events) => Some(events.start..range.end),
                            None => Some(range),
                        };
                        total += buffer.len();
                        if let Some(hasher) = hasher.as_mut() {
                            buffer.hash(hasher);
                        }
                        if let Err(error) = buffer.flush() {
                            bid_consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(error, redactor),
                                None,
                            );
                        }
                    }
                }
                let resume = Resume::new_metadata_only(
                    serde_json::to_value(Metadata {
                        event_ids: events.unwrap_or(next_event_id..next_event_id),
                    })
                    .unwrap(),
                    hasher.map(|h| h.finish()),
                );
                bid_consumer.extended(total, Some(resume), watermarks);
            }
            Some(InputReaderCommand::Disconnect) => break,
            None => (),
        }

        if running {
            if next_event_id < options.events {
                let end = min(next_event_id + batch_size, options.events);
                let _ = bcast_sender.send(next_event_id..end);
                next_event_id = end;
                barrier.wait();
            } else if !eoi {
                eoi = true;
                for (consumer, _) in consumers.values() {
                    consumer.eoi();
                }
            }
        }
    }

    //  Wait for generator threads to die.
    drop(bcast_sender);
    for handle in generators {
        handle.join().unwrap();
    }

    Ok(())
}

#[allow(clippy::type_complexity)]
fn generate_thread(
    options: NexmarkInputOptions,
    mut parsers: EnumMap<NexmarkTable, Box<dyn Parser>>,
    consumer: Box<dyn InputConsumer>,
    queue: Arc<Mutex<VecDeque<(Range<u64>, Option<Box<dyn InputBuffer>>, Timestamp)>>>,
    index: usize,
    barrier: Arc<Barrier>,
    mut command_receiver: BroadcastReceiver<Range<u64>>,
) {
    let generator_options = GeneratorOptions {
        max_events: options.events,
        num_event_generators: 1,
        ..GeneratorOptions::default()
    };
    let generator = RandomGenerator::<SmallRng>::new(GeneratorConfig::new(generator_options, 0, 0));

    while let Ok(events) = command_receiver.blocking_recv() {
        let mut writers = EnumMap::from_fn(|_| make_csv_writer(Vec::new()));

        let stride = options.threads as u64;
        let mut event_id = events.start / stride * stride + index as u64;
        if event_id < events.start {
            event_id += stride;
        }
        while event_id < events.end {
            match generator.generate(event_id) {
                Event::Person(person) => writers[NexmarkTable::Person].serialize(person).unwrap(),
                Event::Auction(auction) => {
                    writers[NexmarkTable::Auction].serialize(auction).unwrap()
                }
                Event::Bid(bid) => writers[NexmarkTable::Bid].serialize(bid).unwrap(),
            }
            event_id += stride;
        }

        // Parse the batch into per-table InputBuffers.
        let buffers = writers
            .into_iter()
            .map(|(table, writer)| {
                let data = writer.into_inner().unwrap().into_inner();
                let parser = &mut parsers[table];
                let (buffer, _errors) = parser.parse(data.as_slice(), None);
                consumer.buffered(buffer.len());
                buffer
            })
            .collect::<Vec<_>>();
        let timestamp = Timestamp::now();

        queue.lock().unwrap().extend(
            buffers
                .into_iter()
                .map(|buffer| (events.clone(), buffer, timestamp)),
        );
        barrier.wait();
    }
}

/// Builds the endpoints of the Nexmark generator.
struct NexmarkFactory;

impl InputTransportFactory for NexmarkFactory {
    fn endpoint(
        &self,
        config: &TransportConfig,
        redactor: Arc<SecretRedactor>,
    ) -> Option<AnyResult<Box<dyn TransportInputEndpoint>>> {
        match config {
            TransportConfig::Nexmark(config) => {
                Some(Ok(Box::new(NexmarkEndpoint::new(config.clone(), redactor))))
            }
            _ => None,
        }
    }
}

inventory::submit! {
    &NexmarkFactory as &dyn InputTransportFactory
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use dbsp_connectors::Parser;
    use dbsp_connectors::transport::input_transport_config_to_endpoint;
    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::{InputBuffer, ParseError, Splitter};
    use feldera_adapterlib::test::{MockInputConsumer, wait};
    use feldera_adapterlib::transport::InputReaderCommand;
    use feldera_types::config::TransportConfig;
    use feldera_types::program_schema::Relation;
    use feldera_types::secret_resolver::default_secrets_directory;
    use feldera_types::transport::nexmark::{NexmarkInputConfig, NexmarkTable};
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    use super::NexmarkEndpoint;
    use dbsp_connectors::TransportInputEndpoint;

    /// The parser of a replay that fails before it generates an event.
    struct UnusedParser;

    impl Parser for UnusedParser {
        fn parse(
            &mut self,
            _data: &[u8],
            _metadata: Option<ConnectorMetadata>,
        ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
            unreachable!("the replay fails before it generates an event")
        }

        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!("the replay fails before it generates an event")
        }

        fn splitter(&self) -> Box<dyn Splitter> {
            unreachable!("the endpoint needs no splitter")
        }

        fn fork(&self) -> Box<dyn Parser> {
            Box::new(UnusedParser)
        }
    }

    /// A replay of metadata that does not decode fails the Bid endpoint and
    /// closes it, so that the controller does not wait forever for the replay
    /// to finish.
    #[test]
    fn replay_of_invalid_metadata_closes_the_bid_endpoint() {
        let errors = Arc::new(Mutex::new(Vec::new()));
        let readers = [
            NexmarkTable::Person,
            NexmarkTable::Auction,
            NexmarkTable::Bid,
        ]
        .map(|table| {
            let consumer = MockInputConsumer::new();
            consumer.on_error(Some(Box::new({
                let errors = errors.clone();
                move |fatal, error| errors.lock().unwrap().push((fatal, error.to_string()))
            })));
            NexmarkEndpoint::new(
                NexmarkInputConfig {
                    table,
                    options: None,
                },
                Arc::default(),
            )
            .open(
                Box::new(consumer),
                Box::new(UnusedParser),
                Relation::empty(),
                None,
            )
            .unwrap()
        });
        let bid = &readers[2];
        assert!(!bid.is_closed());

        bid.request(InputReaderCommand::Replay {
            metadata: json!("not metadata"),
            data: rmpv::Value::Nil,
        });
        wait("the endpoint to close", || bid.is_closed()).unwrap();
        assert!(
            errors.lock().unwrap().iter().all(|(fatal, _)| *fatal),
            "{:?}",
            errors.lock().unwrap()
        );
    }

    /// The Nexmark factory passes the endpoint redactor to errors from invalid resume state.
    #[test]
    fn nexmark_factory_redacts_invalid_resume_state() {
        let value = "nexmark-invalid-resume-state";
        let reference = "${secret:kubernetes:nexmark/state}";
        let redactor = Arc::new(super::SecretRedactor::new());
        redactor.register(reference, value);
        let config = TransportConfig::Nexmark(NexmarkInputConfig {
            table: NexmarkTable::Bid,
            options: None,
        });
        let endpoint = input_transport_config_to_endpoint(
            &config,
            "test",
            default_secrets_directory(),
            None,
            &redactor,
        )
        .unwrap()
        .unwrap();
        let error = endpoint
            .open(
                Box::new(MockInputConsumer::new()),
                Box::new(UnusedParser),
                Relation::empty(),
                Some(json!(value)),
            )
            .err()
            .unwrap();
        let message = error.to_string();
        assert!(message.contains(reference), "{message}");
        assert!(!message.contains(value), "{message}");
    }

    /// The shared transport factory builds a Nexmark endpoint through the factory that this
    /// crate registers.
    #[test]
    fn the_shared_factory_builds_a_nexmark_endpoint() {
        let config: TransportConfig =
            serde_json::from_value(json!({ "name": "nexmark", "config": { "table": "bid" } }))
                .unwrap();
        let endpoint = input_transport_config_to_endpoint(
            &config,
            "test",
            default_secrets_directory(),
            None,
            &Arc::default(),
        )
        .unwrap();
        assert!(endpoint.is_some());
    }
}
