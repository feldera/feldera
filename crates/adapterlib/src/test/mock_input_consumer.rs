use crate::ConnectorMetadata;
use crate::catalog::StagedBuffers;
use crate::format::{BufferSize, InputBuffer, ParseError, Parser, Splitter};
use crate::metrics::ConnectorMetrics;
use crate::transport::{InputConsumer, Resume, Watermark};
use anyhow::{Error as AnyError, anyhow};
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::config::FtModel;
use feldera_types::coordination::InputFloor;
use std::sync::{Arc, Mutex, MutexGuard};

pub type ErrorCallback = Box<dyn FnMut(bool, &AnyError) + Send>;

/// Inner state of `MockInputConsumer` shared by all clones of the consumer.
pub struct MockInputConsumerState {
    /// `eoi` has been received since the last `reset`.
    pub eoi: bool,

    /// Number of times `extended` has been called since the last `reset`.
    pub n_extended: usize,

    /// Value reported by `InputConsumer::max_batch_size`.
    ///
    /// Unlimited by default, so a test that wants an endpoint to split a parsed
    /// buffer across steps has to lower it.
    max_batch_size: usize,

    /// The last error received from the endpoint since the last `reset`.
    pub endpoint_error: Option<AnyError>,

    /// Each health update from the endpoint since the last `reset`, in order.
    pub health: Vec<ConnectorHealth>,

    /// Callback to invoke on transport error.
    ///
    /// Panics on error if `None`.
    error_cb: Option<ErrorCallback>,

    pub transaction_in_progress: bool,

    /// True if the pipeline resumed a transaction that the endpoint had started,
    /// so that the endpoint can continue it (see
    /// `InputConsumer::resume_transaction`).  False by default, as in a
    /// pipeline that restarts from a checkpoint.
    pub resumes_transaction: bool,

    /// What `InputConsumer::resumes_open_transactions` reports.  False by
    /// default, as for the static engine.
    pub resumes_open_transactions: bool,

    /// True if the transaction in progress is one that every host requests
    /// (see `InputConsumer::start_transaction_on_all_hosts`).
    pub transaction_on_all_hosts: bool,

    /// What `InputConsumer::paused_by_user` reports.
    pub paused_by_user: bool,

    /// What `InputConsumer::open_transaction` reports.  `None`, the default,
    /// acts like a single-host pipeline.  `Some(None)` acts like a multihost
    /// pipeline with no transaction open, so that a connector that requests
    /// a transaction waits for it.
    pub open_transaction: Option<Option<i64>>,

    /// The endpoint's custom metrics, captured from `set_custom_metrics`.
    ///
    /// Lets a test read a connector's own in-process counters (e.g. a
    /// consumer-created/deleted count) instead of polling an external
    /// service for the same fact. The in-process value is available the
    /// instant the connector's own call returns, with no network round
    /// trip, so a test built on it is not sensitive to how fast that
    /// external service happens to respond under load.
    custom_metrics: Option<Arc<dyn ConnectorMetrics>>,

    /// The last share reported through `InputConsumer::set_input_share`, as
    /// `(mine, total)`.
    pub input_share: Option<(usize, usize)>,

    /// The floors reported through `InputConsumer::report_input_floor`, as
    /// the coordinator sees them, that is, the `unflushed` floors.
    pub reported_floors: Vec<InputFloor>,

    /// Whether `InputConsumer::report_input_floor` acts like a host whose
    /// coordinator sets the global floor, instead of a single host.
    pub coordinated: bool,

    /// The last size reported through `InputConsumer::set_held`.
    pub held: BufferSize,

    /// What `InputConsumer::pipeline_fault_tolerance` reports.
    pub fault_tolerance: Option<FtModel>,
}

impl MockInputConsumerState {
    fn new() -> Self {
        Self {
            eoi: false,
            n_extended: 0,
            max_batch_size: usize::MAX,
            endpoint_error: None,
            health: Vec::new(),
            error_cb: None,
            transaction_in_progress: false,
            resumes_transaction: false,
            resumes_open_transactions: false,
            transaction_on_all_hosts: false,
            paused_by_user: false,
            open_transaction: None,
            custom_metrics: None,
            input_share: None,
            reported_floors: Vec::new(),
            coordinated: false,
            held: BufferSize::empty(),
            fault_tolerance: Some(FtModel::ExactlyOnce),
        }
    }

    /// Reset all fields to defaults.
    pub fn reset(&mut self) {
        self.eoi = false;
        self.n_extended = 0;
        self.endpoint_error = None;
        self.health.clear();
        self.transaction_in_progress = false;
        self.transaction_on_all_hosts = false;
        // `custom_metrics` and `input_share` are not reset: the endpoint sets
        // them when it opens or changes phase, not on every step.
    }
}

/// An implementation of `InputConsumer`
#[derive(Clone)]
pub struct MockInputConsumer(Arc<Mutex<MockInputConsumerState>>);

impl Default for MockInputConsumer {
    fn default() -> Self {
        Self::new()
    }
}

impl MockInputConsumer {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(MockInputConsumerState::new())))
    }

    pub fn reset(&self) {
        self.state().reset();
    }

    /// Caps the records an endpoint may hand to the circuit per step.
    pub fn set_max_batch_size(&self, max_batch_size: usize) {
        self.state().max_batch_size = max_batch_size;
    }

    pub fn state(&self) -> MutexGuard<'_, MockInputConsumerState> {
        self.0.lock().unwrap()
    }

    pub fn on_error(&self, error_cb: Option<ErrorCallback>) {
        self.state().error_cb = error_cb;
    }

    pub fn get_error(&self) -> Option<String> {
        self.state().endpoint_error.as_ref().map(|e| e.to_string())
    }

    /// The named value of one of the endpoint's custom metrics, read from
    /// its own counters rather than from whatever external service it
    /// talks to.
    ///
    /// Returns `None` if the endpoint never called `set_custom_metrics`, or
    /// if `name` is not one of the metrics it reports.
    pub fn custom_metric(&self, name: &str) -> Option<f64> {
        self.state()
            .custom_metrics
            .as_ref()?
            .metrics()
            .into_iter()
            .find(|(metric_name, ..)| *metric_name == name)
            .map(|(_, _, _, value)| value)
    }
}

impl InputConsumer for MockInputConsumer {
    fn report_input_floor(
        &self,
        unflushed: InputFloor,
        unadmitted: InputFloor,
    ) -> Option<InputFloor> {
        let mut state = self.state();
        state.reported_floors.push(unflushed);
        (!state.coordinated).then_some(unadmitted)
    }

    fn set_held(&self, held: BufferSize) {
        self.state().held = held;
    }

    fn error(&self, fatal: bool, error: AnyError, _tag: Option<&'static str>) {
        let mut state = self.state();

        if let Some(error_cb) = &mut state.error_cb {
            error_cb(fatal, &error);
        } else {
            panic!(
                "mock_input_consumer: {} transport error '{error}'",
                if fatal { "fatal" } else { "non-fatal" }
            );
        }
        state.endpoint_error = Some(error);
    }

    fn eoi(&self) {
        let mut state = self.state();
        state.eoi = true;
    }

    fn max_batch_size(&self) -> usize {
        self.state().max_batch_size
    }

    fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
        self.state().fault_tolerance
    }

    fn parse_errors(&self, _errors: Vec<ParseError>) {}

    fn buffered(&self, _amt: BufferSize) {}

    fn replayed(&self, _num_records: BufferSize, _hash: u64) {}

    fn request_step(&self) {}

    fn extended(&self, _amt: BufferSize, _resume: Option<Resume>, _watermark: Vec<Watermark>) {
        self.state().n_extended += 1;
    }

    fn start_transaction(&self, _label: Option<&str>) {
        let mut state = self.state();
        state.transaction_in_progress = true;
        state.transaction_on_all_hosts = false;
    }

    fn start_transaction_on_all_hosts(&self, _label: Option<&str>) {
        let mut state = self.state();
        state.transaction_in_progress = true;
        state.transaction_on_all_hosts = true;
    }

    fn resume_transaction(&self, _label: Option<&str>) -> bool {
        let mut state = self.state();
        if state.resumes_transaction {
            state.transaction_in_progress = true;
            state.transaction_on_all_hosts = false;
        }
        state.resumes_transaction
    }

    fn resumes_open_transactions(&self) -> bool {
        self.state().resumes_open_transactions
    }

    fn commit_transaction(&self) {
        let mut state = self.state();
        state.transaction_in_progress = false;
        state.transaction_on_all_hosts = false;
    }

    fn update_connector_health(&self, health: ConnectorHealth) {
        self.state().health.push(health);
    }

    fn open_transaction(&self) -> Option<Option<i64>> {
        self.state().open_transaction
    }

    fn paused_by_user(&self) -> bool {
        self.state().paused_by_user
    }

    fn set_custom_metrics(&self, metrics: Arc<dyn ConnectorMetrics>) {
        self.state().custom_metrics = Some(metrics);
    }

    fn set_input_share(&self, mine: usize, total: usize) {
        self.state().input_share = Some((mine, total));
    }

    fn completion_watcher(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<feldera_types::coordination::Completion>> {
        None
    }
}

pub struct MockInputParserState {
    /// All data received from the endpoint since the last `reset`.
    pub data: Vec<u8>,

    /// The last result returned by the parser.
    pub parser_result: Option<Vec<ParseError>>,

    /// Parser to push data to.
    parser: Box<dyn Parser>,

    /// Callback to invoke on transport or parser error.
    ///
    /// Panics on error if `None`.
    error_cb: Option<ErrorCallback>,
}

impl MockInputParserState {
    fn new(parser: Box<dyn Parser>) -> Self {
        Self {
            data: Vec::new(),
            parser_result: None,
            parser,
            error_cb: None,
        }
    }
}

#[derive(Clone)]
pub struct MockInputParser(Arc<Mutex<MockInputParserState>>);

impl MockInputParser {
    /// Returns a parser that records the data it receives and passes it on to `parser`.
    pub fn new(parser: Box<dyn Parser>) -> Self {
        Self(Arc::new(Mutex::new(MockInputParserState::new(parser))))
    }

    /// Reset all fields to defaults.
    pub fn reset(&self) {
        let mut state = self.0.lock().unwrap();
        state.data.clear();
        state.parser_result = None;
    }

    pub fn state(&self) -> MutexGuard<'_, MockInputParserState> {
        self.0.lock().unwrap()
    }

    pub fn on_error(&self, error_cb: Option<ErrorCallback>) {
        let mut state = self.0.lock().unwrap();
        state.error_cb = error_cb;
    }
}

impl Parser for MockInputParser {
    fn parse(
        &mut self,
        data: &[u8],
        metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        let mut state = self.0.lock().unwrap();
        state.data.extend_from_slice(data);
        let (buffer, errors) = state.parser.parse(data, metadata);

        for error in errors.iter() {
            // println!("parser returned '{:?}'", state.parser_result);
            if let Some(error_cb) = &mut state.error_cb {
                error_cb(false, &anyhow!(error.clone()));
            } else {
                panic!("mock_input_consumer: parse error '{error}'");
            }
        }

        state.parser_result = Some(errors.clone());
        (buffer, errors)
    }

    fn fork(&self) -> Box<dyn Parser> {
        let state = self.0.lock().unwrap();
        Box::new(Self::new(state.parser.fork()))
    }

    fn splitter(&self) -> Box<dyn Splitter> {
        let state = self.0.lock().unwrap();
        state.parser.splitter()
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.0.lock().unwrap().parser.stage(buffers)
    }
}
