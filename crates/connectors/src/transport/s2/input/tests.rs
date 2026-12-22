use super::*;
use crate::format::{InputBuffer, Splitter};
use feldera_adapterlib::ConnectorMetadata;
use feldera_adapterlib::catalog::StagedBuffers;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::format::ParseError;
use feldera_types::adapter_stats::{ConnectorHealth, ConnectorHealthStatus};
use feldera_types::config::FtModel;
use rmpv::Value as RmpValue;
use s2_sdk::{
    error::{ErrorCode, ProtocolError, ReadError, ReadUnwrittenError, ServerError},
    types::{
        AppendRecord, CommandRecord, FencingToken, ReadRetryPolicy, ReadStart, SequencedRecord,
        StreamPosition,
    },
};
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};

/// The input reports the endpoint reference when the SDK rejects the endpoint scheme.
#[test]
fn open_redacts_basin_on_invalid_endpoint() {
    let value = "private-input-basin";
    let reference = "${secret:kubernetes:s2-input/basin}";
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(reference, value);
    let mut config = basic_config(S2StartFrom::Beginning);
    config.basin = value.to_string();
    config.endpoint = Some("bad scheme://localhost".to_string());
    let endpoint = S2InputEndpoint::new(config, redactor).unwrap();
    let error = crate::transport::tests::input_open_error(&endpoint);
    let diagnostic = error.downcast_ref::<ConnectorDiagnostic>().unwrap();
    assert_eq!(
        diagnostic.message(),
        format!(
            "S2 initialization failed for stream 'stream' in basin '{reference}': invalid endpoint scheme: only http and https are supported"
        )
    );
}

/// Fatal session errors go through the endpoint redactor.
#[tokio::test]
async fn runtime_error_redacts_the_endpoint_value() {
    let value = "private-host.example";
    let reference = "${secret:kubernetes:s2-input/host}";
    let redactor = Arc::new(SecretRedactor::new());
    redactor.register(reference, value);

    let err = ReadError::from(ServerError::from_error_code(
        ErrorCode::StreamNotFound,
        format!("unknown {value}"),
    ));
    let h = TestHarness::spawn(
        vec![Ok(FakeSession::events(vec![Err(err)]))],
        S2StartFrom::Beginning,
        resolved_meta(0..0),
        MockParser::default(),
        redactor,
    );
    h.consumer.state().allow_errors = true;
    h.send(InputReaderCommand::Extend);
    wait_for(|| h.consumer.state().errors.len() == 1).await;
    let (is_fatal, text) = h.consumer.state().errors[0].clone();
    assert!(is_fatal);
    assert!(text.contains(reference) && !text.contains(value), "{text}");
    h.join().await;
}

#[tokio::test]
async fn checkpoint_resume_heartbeat_anchoring_and_health_recovery() {
    // 1. Empty unresolved checkpoint keeps configured `start_from`; resolved `0..0` opens `SeqNum(0)`.
    for (meta, start_from, expected_start, replay_empty) in [
        (
            unresolved_meta(),
            S2StartFrom::SeqNum(5),
            ReadStart::SeqNum(5),
            true,
        ),
        (
            resolved_meta(0..0),
            S2StartFrom::Tail,
            ReadStart::SeqNum(0),
            false,
        ),
    ] {
        let h = TestHarness::spawn(
            vec![Ok(FakeSession::pending())],
            start_from,
            meta,
            MockParser::default(),
            Arc::default(),
        );
        if replay_empty {
            h.send(replay_cmd(0..0, false));
        }
        h.send(InputReaderCommand::Extend);
        wait_for(|| h.stream.read_inputs().len() == 1).await;
        let input = &h.stream.read_inputs()[0];
        assert_eq!(input.start(), expected_start);
        assert_eq!(input.retry_policy(), ReadRetryPolicy::Unbounded);
        h.disconnect_and_join().await;
    }

    // 2. Relative starts (Tail, TailOffset(0), TailOffset(5)) anchor on initial Heartbeat,
    //    request a step, survive Pause/Extend as absolute SeqNum, and clear Unhealthy once.
    for (start_from, expected_initial) in [
        (S2StartFrom::Tail, ReadStart::TAIL),
        (S2StartFrom::TailOffset(0), ReadStart::TailOffset(0)),
        (S2StartFrom::TailOffset(5), ReadStart::TailOffset(5)),
    ] {
        let h = TestHarness::spawn(
            vec![
                Ok(FakeSession::pending()),
                Ok(FakeSession::events_then_pending(vec![
                    Ok(ReadEvent::Heartbeat(StreamPosition::new(7, 100))),
                    Ok(ReadEvent::Heartbeat(StreamPosition::new(7, 200))),
                ])),
                Ok(FakeSession::pending()),
            ],
            start_from,
            unresolved_meta(),
            MockParser::default(),
            Arc::default(),
        );
        h.health
            .mark_unhealthy(|u| h.consumer.update_connector_health(u), "transient");

        // Queue before first heartbeat stays unresolved; Pause cancels unresolved session.
        h.send(InputReaderCommand::Extend);
        h.send(queue_cmd());
        wait_for(|| h.consumer.state().extended.len() == 1).await;
        assert_eq!(h.consumer.state().extended[0].seq_num_range, 0..0);
        assert!(!h.consumer.state().extended[0].position_resolved);
        assert_eq!(h.consumer.state().step_requests, 0);

        // Pause + Extend re-applies relative start, anchors on heartbeat, and clears Unhealthy once.
        h.send(InputReaderCommand::Pause);
        h.send(InputReaderCommand::Extend);
        wait_for(|| h.consumer.state().step_requests == 1 && h.consumer.state().health.len() == 2)
            .await;
        assert_eq!(h.stream.read_inputs()[1].start(), expected_initial);
        h.send(queue_cmd());
        wait_for(|| h.consumer.state().extended.len() == 2).await;
        assert_eq!(h.consumer.state().extended[1].seq_num_range, 7..7);
        assert!(h.consumer.state().extended[1].position_resolved);
        assert_eq!(h.consumer.state().health.len(), 2);
        assert!(matches!(
            h.consumer.state().health[1].status,
            ConnectorHealthStatus::Healthy
        ));

        // Subsequent Pause + Extend resumes from anchored SeqNum(7).
        h.send(InputReaderCommand::Pause);
        h.send(InputReaderCommand::Extend);
        wait_for(|| h.stream.read_inputs().len() == 3).await;
        assert_eq!(h.stream.read_inputs()[2].start(), ReadStart::SeqNum(7));
        h.disconnect_and_join().await;
    }
}

#[tokio::test]
async fn flush_queue_frontier_and_command_records() {
    let parser = MockParser::with_buffers();
    let h = TestHarness::spawn_with_consumer(
        vec![Ok(FakeSession::events_then_pending(vec![
            Ok(ReadEvent::Record(fence_record(5, "tok"))),
            Ok(ReadEvent::Record(data_record(6, b"a"))),
            Ok(ReadEvent::Record(trim_record(7, 5))),
            Ok(ReadEvent::Record(data_record(8, b"b"))),
        ]))],
        S2StartFrom::SeqNum(5),
        unresolved_meta(),
        parser.clone(),
        RecordingConsumer::new(0),
        Arc::default(),
    );

    h.send(InputReaderCommand::Extend);
    wait_for(|| parser.data() == b"ab").await;

    // Leading command record (seq 5) and data records (6, 8) are queued while max_batch_size == 0.
    // The empty fence record drains (5..6), then data record 6 blocks at max_batch_size == 0 so
    // the second Queue stays at flushed frontier 6..6 rather than jumping to read cursor 9..9.
    h.send(queue_cmd());
    wait_for(|| h.consumer.state().extended.len() == 1).await;
    assert_eq!(h.consumer.state().extended[0].seq_num_range, 5..6);
    assert!(h.consumer.state().extended[0].position_resolved);

    h.send(queue_cmd());
    wait_for(|| h.consumer.state().extended.len() == 2).await;
    assert_eq!(h.consumer.state().extended[1].seq_num_range, 6..6);

    // Once capacity opens, remaining records 6..9 drain and advance the frontier to 9..9.
    h.consumer.state().max_batch_size = usize::MAX;
    h.send(queue_cmd());
    h.send(queue_cmd());
    wait_for(|| h.consumer.state().extended.len() == 4).await;
    assert_eq!(h.consumer.state().extended[2].seq_num_range, 6..9);
    assert_eq!(h.consumer.state().extended[3].seq_num_range, 9..9);
    assert_eq!(parser.data(), b"ab");
    h.disconnect_and_join().await;
}

#[tokio::test]
async fn live_fatal_conditions() {
    let cases = vec![
        Err(fatal_error()),
        Ok(FakeSession::events(vec![Ok(ReadEvent::Record(
            data_record(1, b"gap"),
        ))])),
        Ok(FakeSession::events(vec![
            Ok(ReadEvent::Record(data_record(0, b"a"))),
            Ok(ReadEvent::Record(data_record(0, b"dup"))),
        ])),
        Ok(FakeSession::events(vec![Err(ReadError::from(
            ProtocolError::new("tail behind last record"),
        ))])),
        Ok(FakeSession::events(vec![Ok(ReadEvent::Heartbeat(
            StreamPosition::new(1, 0),
        ))])),
        Ok(FakeSession::events(vec![])),
    ];
    for action in cases {
        let h = TestHarness::spawn(
            vec![action],
            S2StartFrom::Beginning,
            resolved_meta(0..0),
            MockParser::default(),
            Arc::default(),
        );
        h.consumer.state().allow_errors = true;
        h.send(InputReaderCommand::Extend);
        wait_for(|| h.consumer.state().errors.len() == 1).await;
        assert!(h.consumer.state().errors[0].0);
        assert_eq!(h.stream.read_inputs().len(), 1);
        h.join().await;
    }
}

#[tokio::test]
async fn replay_deferred_commands_disconnect_and_fatal_conditions() {
    // 1. Bounded replay across command-only range preserves deferred Extend/Queue in order.
    {
        let parser = MockParser::default();
        let h = TestHarness::spawn(
            vec![
                Ok(FakeSession::events(vec![
                    Ok(ReadEvent::Record(data_record(5, b"a"))),
                    Ok(ReadEvent::Record(fence_record(6, "tok"))),
                ])),
                Ok(FakeSession::events(vec![Ok(ReadEvent::Record(
                    trim_record(7, 5),
                ))])),
                Ok(FakeSession::pending()),
            ],
            S2StartFrom::Beginning,
            unresolved_meta(),
            parser.clone(),
            Arc::default(),
        );
        h.send(replay_cmd(5..7, true));
        h.send(replay_cmd(7..8, true));
        h.send(InputReaderCommand::Extend);
        h.send(queue_cmd());
        wait_for(|| {
            h.consumer.state().replayed == 2
                && h.consumer.state().extended.len() == 1
                && h.stream.read_inputs().len() == 3
        })
        .await;
        assert_eq!(parser.data(), b"a");
        let inputs = h.stream.read_inputs();
        assert_eq!(
            (inputs[0].start(), inputs[0].count()),
            (ReadStart::SeqNum(5), Some(2))
        );
        assert_eq!(
            (inputs[1].start(), inputs[1].count()),
            (ReadStart::SeqNum(7), Some(1))
        );
        assert_eq!(
            (inputs[2].start(), inputs[2].count()),
            (ReadStart::SeqNum(8), None)
        );
        assert_eq!(h.consumer.state().extended[0].seq_num_range, 8..8);
        h.disconnect_and_join().await;
    }

    // 2. Disconnect cancels an in-flight pending replay promptly.
    {
        let h = TestHarness::spawn(
            vec![Ok(FakeSession::pending())],
            S2StartFrom::Beginning,
            unresolved_meta(),
            MockParser::default(),
            Arc::default(),
        );
        h.send(replay_cmd(0..3, true));
        wait_for(|| h.stream.read_inputs().len() == 1).await;
        h.disconnect_and_join().await;
    }

    // 3. Fatal replay cases (gap, heartbeat jump, short EOF, ReadUnwritten, inverted range, flush error).
    let cases = [
        (
            vec![Ok(FakeSession::events(vec![Ok(ReadEvent::Record(
                data_record(1, b"gap"),
            ))]))],
            0..1,
            MockParser::default(),
        ),
        (
            vec![Ok(FakeSession::events(vec![Ok(ReadEvent::Heartbeat(
                StreamPosition::new(2, 0),
            ))]))],
            0..2,
            MockParser::default(),
        ),
        (
            vec![Ok(FakeSession::events(vec![Ok(ReadEvent::Record(
                data_record(0, b"short"),
            ))]))],
            0..2,
            MockParser::default(),
        ),
        (
            vec![Err(ReadError::from(ReadUnwrittenError::new(
                StreamPosition::new(0, 0),
            )))],
            0..1,
            MockParser::default(),
        ),
        (
            vec![],
            std::ops::Range { start: 5, end: 3 },
            MockParser::default(),
        ),
        (
            vec![Ok(FakeSession::events(vec![
                Ok(ReadEvent::Record(data_record(0, b"boom"))),
                Ok(ReadEvent::Record(data_record(1, b"after"))),
            ]))],
            0..2,
            MockParser::failing_flush(),
        ),
    ];
    for (idx, (actions, range, parser)) in cases.into_iter().enumerate() {
        let h = TestHarness::spawn(
            actions,
            S2StartFrom::Beginning,
            unresolved_meta(),
            parser,
            Arc::default(),
        );
        let consumer = h.consumer.clone();
        consumer.state().allow_errors = true;
        h.send(replay_cmd(range, true));
        h.join().await;
        let state = consumer.state();
        assert_eq!(
            state.errors.len(),
            1,
            "replay fatal case {idx} expected 1 fatal error"
        );
        assert!(state.errors[0].0, "replay fatal case {idx} must be fatal");
        assert_eq!(state.replayed, 0);
    }
}

struct TestHarness {
    stream: FakeS2Stream,
    consumer: RecordingConsumer,
    health: Arc<HealthTracker>,
    sender: UnboundedSender<InputReaderCommand>,
    handle: JoinHandle<()>,
}

impl TestHarness {
    fn spawn(
        actions: Vec<Result<FakeSession, ReadError>>,
        start_from: S2StartFrom,
        metadata: S2CheckpointMetadata,
        parser: MockParser,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        Self::spawn_with_consumer(
            actions,
            start_from,
            metadata,
            parser,
            RecordingConsumer::new(usize::MAX),
            redactor,
        )
    }

    fn spawn_with_consumer(
        actions: Vec<Result<FakeSession, ReadError>>,
        start_from: S2StartFrom,
        metadata: S2CheckpointMetadata,
        parser: MockParser,
        consumer: RecordingConsumer,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        let stream = FakeS2Stream::new(actions);
        let health = Arc::new(HealthTracker::default());
        let (sender, receiver) = unbounded_channel();
        let handle = tokio::spawn(S2Reader::run_worker(
            S2InputEndpoint::new(basic_config(start_from), redactor).unwrap(),
            metadata,
            stream.clone(),
            Box::new(consumer.clone()),
            Box::new(parser),
            receiver,
            health.clone(),
            Arc::new(AtomicBool::new(true)),
            || {},
        ));
        Self {
            stream,
            consumer,
            health,
            sender,
            handle,
        }
    }

    fn send(&self, cmd: InputReaderCommand) {
        self.sender.send(cmd).unwrap();
    }

    async fn join(self) {
        timeout(Duration::from_secs(2), self.handle)
            .await
            .expect("worker task timed out")
            .unwrap();
    }

    async fn disconnect_and_join(self) {
        self.send(InputReaderCommand::Disconnect);
        self.join().await;
    }
}

fn basic_config(start_from: S2StartFrom) -> S2InputConfig {
    S2InputConfig {
        basin: "basin".to_string(),
        stream: "stream".to_string(),
        auth_token: "token".into(),
        endpoint: None,
        start_from,
    }
}

fn unresolved_meta() -> S2CheckpointMetadata {
    S2CheckpointMetadata {
        seq_num_range: 0..0,
        position_resolved: false,
    }
}

fn resolved_meta(seq_num_range: std::ops::Range<u64>) -> S2CheckpointMetadata {
    S2CheckpointMetadata {
        seq_num_range,
        position_resolved: true,
    }
}

fn queue_cmd() -> InputReaderCommand {
    InputReaderCommand::Queue {
        checkpoint_requested: false,
    }
}

fn replay_cmd(seq_num_range: std::ops::Range<u64>, position_resolved: bool) -> InputReaderCommand {
    InputReaderCommand::Replay {
        metadata: serde_json::to_value(S2CheckpointMetadata {
            seq_num_range,
            position_resolved,
        })
        .unwrap(),
        data: RmpValue::Nil,
    }
}

fn fatal_error() -> ReadError {
    ReadError::from(ServerError::from_error_code(
        ErrorCode::StreamNotFound,
        "not found",
    ))
}

fn data_record(seq_num: u64, body: &[u8]) -> SequencedRecord {
    SequencedRecord::new(seq_num, body.to_vec(), Vec::new(), seq_num)
}

fn fence_record(seq_num: u64, token: &str) -> SequencedRecord {
    let append = AppendRecord::from(CommandRecord::fence(token.parse::<FencingToken>().unwrap()));
    SequencedRecord::new(
        seq_num,
        append.body().clone(),
        append.headers().to_vec(),
        seq_num,
    )
}

fn trim_record(seq_num: u64, trim_point: u64) -> SequencedRecord {
    let append = AppendRecord::from(CommandRecord::trim(trim_point));
    SequencedRecord::new(
        seq_num,
        append.body().clone(),
        append.headers().to_vec(),
        seq_num,
    )
}

async fn wait_for(mut predicate: impl FnMut() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !predicate() {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("timed out waiting for condition");
}

struct FakeSession {
    events: VecDeque<Result<ReadEvent, ReadError>>,
    pending_after: bool,
}

impl FakeSession {
    fn events(events: Vec<Result<ReadEvent, ReadError>>) -> Self {
        Self {
            events: events.into(),
            pending_after: false,
        }
    }

    fn events_then_pending(events: Vec<Result<ReadEvent, ReadError>>) -> Self {
        Self {
            events: events.into(),
            pending_after: true,
        }
    }

    fn pending() -> Self {
        Self::events_then_pending(Vec::new())
    }
}

impl S2ReadSession for FakeSession {
    async fn next_event(&mut self) -> Option<Result<ReadEvent, ReadError>> {
        if let Some(item) = self.events.pop_front() {
            Some(item)
        } else if self.pending_after {
            std::future::pending().await
        } else {
            None
        }
    }
}

#[derive(Clone)]
struct FakeS2Stream {
    actions: Arc<Mutex<VecDeque<Result<FakeSession, ReadError>>>>,
    read_inputs: Arc<Mutex<Vec<ReadInput>>>,
}

impl FakeS2Stream {
    fn new(actions: Vec<Result<FakeSession, ReadError>>) -> Self {
        Self {
            actions: Arc::new(Mutex::new(actions.into())),
            read_inputs: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn read_inputs(&self) -> Vec<ReadInput> {
        self.read_inputs.lock().unwrap().clone()
    }
}

impl S2StreamClient for FakeS2Stream {
    type Session = FakeSession;

    fn read_session(&self, input: ReadInput) -> Result<Self::Session, ReadError> {
        self.read_inputs.lock().unwrap().push(input);
        self.actions
            .lock()
            .unwrap()
            .pop_front()
            .expect("missing fake S2 session")
    }
}

#[derive(Clone)]
struct RecordingConsumer(Arc<Mutex<ConsumerState>>);

struct ConsumerState {
    errors: Vec<(bool, String)>,
    health: Vec<ConnectorHealth>,
    extended: Vec<S2CheckpointMetadata>,
    replayed: usize,
    step_requests: usize,
    allow_errors: bool,
    max_batch_size: usize,
}

impl RecordingConsumer {
    fn new(max_batch_size: usize) -> Self {
        Self(Arc::new(Mutex::new(ConsumerState {
            errors: Vec::new(),
            health: Vec::new(),
            extended: Vec::new(),
            replayed: 0,
            step_requests: 0,
            allow_errors: false,
            max_batch_size,
        })))
    }

    fn state(&self) -> MutexGuard<'_, ConsumerState> {
        self.0.lock().unwrap()
    }
}

impl InputConsumer for RecordingConsumer {
    fn max_batch_size(&self) -> usize {
        self.state().max_batch_size
    }
    fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::ExactlyOnce)
    }
    fn parse_errors(&self, _errors: Vec<ParseError>) {}
    fn buffered(&self, _amt: BufferSize) {}
    fn replayed(&self, _num_records: BufferSize, _hash: u64) {
        self.state().replayed += 1;
    }
    fn request_step(&self) {
        self.state().step_requests += 1;
    }
    fn extended(&self, _amt: BufferSize, _resume: Option<Resume>, watermarks: Vec<Watermark>) {
        let metadata = watermarks.into_iter().find_map(|w| w.metadata).unwrap();
        self.state()
            .extended
            .push(serde_json::from_value(metadata).unwrap());
    }
    fn eoi(&self) {}
    fn start_transaction(&self, _label: Option<&str>) {}
    fn commit_transaction(&self) {}
    fn error(&self, fatal: bool, error: AnyError, _tag: Option<&'static str>) {
        assert!(
            error.downcast_ref::<ConnectorDiagnostic>().is_some(),
            "S2 input error must be ConnectorDiagnostic: {error:?}"
        );
        let mut state = self.state();
        assert!(state.allow_errors, "unexpected error: {error}");
        state.errors.push((fatal, error.to_string()));
    }
    fn update_connector_health(&self, health: ConnectorHealth) {
        self.state().health.push(health);
    }
    fn completion_watcher(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<feldera_types::coordination::Completion>> {
        None
    }
}

#[derive(Clone, Default)]
struct MockParser {
    data: Arc<Mutex<Vec<u8>>>,
    emit_buffers: bool,
    fail_flush: bool,
}

impl MockParser {
    fn with_buffers() -> Self {
        Self {
            emit_buffers: true,
            ..Self::default()
        }
    }

    fn failing_flush() -> Self {
        Self {
            emit_buffers: true,
            fail_flush: true,
            ..Self::default()
        }
    }

    fn data(&self) -> Vec<u8> {
        self.data.lock().unwrap().clone()
    }
}

impl Parser for MockParser {
    fn parse(
        &mut self,
        data: &[u8],
        _metadata: Option<ConnectorMetadata>,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        self.data.lock().unwrap().extend_from_slice(data);
        let buf = self.emit_buffers.then(|| {
            Box::new(MockBuffer {
                records: 1,
                fail_flush: self.fail_flush,
            }) as Box<dyn InputBuffer>
        });
        (buf, Vec::new())
    }
    fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        unimplemented!()
    }
    fn splitter(&self) -> Box<dyn Splitter> {
        unimplemented!()
    }
    fn fork(&self) -> Box<dyn Parser> {
        Box::new(self.clone())
    }
}

struct MockBuffer {
    records: usize,
    fail_flush: bool,
}

impl InputBuffer for MockBuffer {
    fn flush(&mut self) -> AnyResult<()> {
        if self.fail_flush {
            return Err(anyhow!("simulated flush failure"));
        }
        self.records = 0;
        Ok(())
    }
    fn len(&self) -> BufferSize {
        BufferSize {
            records: self.records,
            bytes: self.records,
        }
    }
    fn hash(&self, _hasher: &mut dyn Hasher) {}
    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        let taken = self.records.min(n);
        if taken == 0 {
            return None;
        }
        self.records -= taken;
        Some(Box::new(MockBuffer {
            records: taken,
            fail_flush: self.fail_flush,
        }))
    }
}
