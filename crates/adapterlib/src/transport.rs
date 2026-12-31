use anyhow::{Error as AnyError, Result as AnyResult};
use dyn_clone::DynClone;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::config::FtModel;
use feldera_types::coordination::{Completion, InputFloor, InputShard, OrderKey};
use feldera_types::program_schema::Relation;
use feldera_types::transaction::TransactionId;
use jiff::Timestamp;
use rmpv::{Value as RmpValue, ext::Error as RmpDecodeError};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value as JsonValue;
use std::collections::VecDeque;
use std::fmt::Display;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::error::TryRecvError;
use xxhash_rust::xxh3::Xxh3Default;

use crate::PipelineState;
use crate::catalog::InputCollectionHandle;
use crate::diagnostic::ConnectorDiagnostic;
use crate::format::{BufferSize, InputBuffer, ParseError, Parser};
use crate::metrics::ConnectorMetrics;
use crate::utils::long_operation::LongOperationWarning;

/// Step number for fault-tolerant circuits.
///
/// The step number increases by 1 each time the circuit runs; that is, it
/// tracks the global clock for the outermost circuit.  The first step is
/// numbered zero.
///
/// A [fault-tolerant](crate#fault-tolerance) output transport divides output
/// into steps numbered sequentially.  If a given step is written multiple
/// times, the endpoint must discard the later writes.
pub type Step = u64;

/// A configured input endpoint.
///
/// In a multihost pipeline, an input endpoint must not wait for another host
/// while it is created or connected, for the reason given in the documentation
/// of [OutputEndpoint].
pub trait InputEndpoint: Send {
    /// This endpoint's level of fault tolerance, if any:
    ///
    /// - An endpoint that returns `None` does not support suspend and resume or
    ///   any kind of fault tolerance and has no further constraints.
    ///
    /// - An endpoint that returns `Some(FtModel::AtLeastOnce)` can support
    ///   suspend and resume and at-least-once fault tolerance.  Such an
    ///   endpoint must pass `Some(Resume::*)` to [InputConsumer::extended] for
    ///   at least some steps (see [Resume] for details).
    ///
    /// - An endpoint that returns `Some(FtModel::ExactlyOnce)` can support
    ///   suspend and resume, at-least-once fault tolerance, and exactly once
    ///   fault tolerance.  Such an endpoint must pass `Some(Resume::Replay
    ///   {..})` to [InputConsumer::extended] for every step (see [Resume] for
    ///   details).
    fn fault_tolerance(&self) -> Option<FtModel>;

    /// The features that this endpoint can resume from.
    ///
    /// When an endpoint changes the meaning of its resume info, so that an
    /// older version would resume from it incorrectly, it gives the change a
    /// feature name and lists it here.  While its resume info depends on the
    /// change, it records the name in it with [require_resume_features].  The
    /// controller then refuses to open an endpoint, with an error, if the
    /// resume info requires a feature that the endpoint does not list (see
    /// [take_resume_features]).
    fn resume_features(&self) -> &'static [&'static str] {
        &[]
    }
}

pub trait TransportInputEndpoint: InputEndpoint {
    /// Creates a new input endpoint. The endpoint should use `parser` to parse
    /// data into records. Returns an [`InputReader`] for reading the endpoint's
    /// data.  The endpoint will use `consumer` to report its progress.
    ///
    /// The `resume_info` parameter is used when resuming the pipeline from a
    /// checkpoint. It contains resume metadata that the endpoint returned via the
    /// [`InputConsumer::extended`] function before suspending. When specified,
    /// it tells a fault-tolerant input reader to seek past the data already read
    /// in the step whose metadata is given by the value.
    ///
    /// The reader is initially paused.
    fn open(
        &self,
        consumer: Box<dyn InputConsumer>,
        parser: Box<dyn Parser>,
        schema: Relation,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>>;
}

/// What a host of a distributed integrated input connector needs to know to
/// read its part of the input.
#[derive(Clone, Debug)]
pub struct DistributedInput {
    /// The part of the input that this host reads.
    pub shard: InputShard,

    /// The value that host 0 chose for all the hosts to use, if the transport
    /// needs a choice and this host is not host 0 (see
    /// `CoordinationActivate::input_choices`).
    pub choice: Option<JsonValue>,
}

#[doc(hidden)]
pub trait IntegratedInputEndpoint: InputEndpoint {
    fn open(
        self: Box<Self>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>>;
}

/// Commands for an [InputReader] to execute.
///
/// # Transitions
///
/// The following diagram shows the possible order in which the controller can
/// issue commands to [InputReader]s:
///
/// ```text
///   ┌─⯇─ (start) ─⯈──┐
///   │      │         │
///   │      │  ┌───┐  │
///   │      ▼  ▼   │  │
///   ├─⯇─ Replay ──┘  │
///   │      │         │
///   │      ▼         │
///   ├─⯇─ Extend⯇─────┤
///   │      │         │
///   │      │ ┌───┐   │
///   │      ▼ ▼   │   │
///   ├─⯇─ Queue ──┘   │
///   │      │         │
///   │      ▼         │
///   ├─⯇─ Pause ─⯈────┘
///   │      │
///   │      ▼
///   └───⯈Disconnect
///          │
///          ▼
///        (end)
/// ```
///
/// # Stalls
///
/// When the controller issues a [InputReaderCommand::Replay] or
/// [InputReaderCommand::Queue] command to an input adapter, it waits for the
/// input adapter to respond to them.  Until it receives a reply, the next step
/// cannot proceed. An input adapter that does not respond to one of these
/// commands will stall the entire pipeline.  However, the controller also uses
/// [InputReader::is_closed] to detect that an input adapter has died due to an
/// error or reaching end-of-input, so input adapters for which it is difficult
/// to handle errors gracefully can report that they have died using
/// `is_closed`, if necessary, as described in more detail below.
///
/// ## End-of-input handling
///
/// If an input adapter reaches the end of its input, and it isn't implemented
/// to wait for and pass along further input, then it should:
///
/// - Make sure that it has already indicated that it has buffered all of its
///   data, via [InputConsumer::buffered].
///
/// - Call [InputConsumer::eoi] to indicate that it has reached end of input.
///
/// - Respond to [InputReaderCommand::Queue] until it has queued all of its
///   input and has none left.
///
/// - Optionally, at this point, it may exit and start returning `true` from
///   `InputReader::is_closed`.
///
/// ## Error handling
///
/// If an input adapter encounters a fatal error that keeps it from continuing
/// to obtain input, then it should report the error via [InputConsumer::error]
/// with `true` for `fatal`.  Afterward, it may exit and start returning `true`
/// from `InputReader::is_closed`.
///
/// ## Additional requirement
///
/// An input adapter should ensure that, if it flushes any records to the
/// circuit in response to [InputReaderCommand::Replay] or
/// [InputReaderCommand::Queue], then it finishes up and responds to the
/// consumer using [InputConsumer::replayed] or [InputConsumer::extended],
/// respectively.  If it instead dies mid-way, then the controller will not
/// record the step properly and fault tolerance replay will be incorrect.
#[derive(Debug)]
pub enum InputReaderCommand {
    /// Tells the input reader to replay the step described by `metadata` and
    /// `data` by reading and flushing buffers for the data in the step, and
    /// then [InputConsumer::replayed] to signal completion.
    ///
    /// The input reader should report the data that it queues to
    /// [InputConsumer::buffered] as it does the replay.
    ///
    /// The input reader doesn't have to process other commands while it does
    /// the replay.
    ///
    /// # Constraints
    ///
    /// Only fault-tolerant input readers need to accept this. It will be issued
    /// zero or more times, before any other command.
    Replay { metadata: JsonValue, data: RmpValue },

    /// Tells the input reader to accept further input. The first time it
    /// receives this command, the reader should start from the resume point
    /// passed as `resume_info` when the endpoint was opened, if any, and
    /// otherwise from the beginning of input.
    ///
    /// The input reader should report the data that it queues to
    /// [InputConsumer::buffered] as it queues it.
    ///
    /// # Constraints
    ///
    /// The controller will not call this function:
    ///
    /// - Twice on a given reader without an intervening
    ///   [InputReaderCommand::Pause].
    ///
    /// - If it requested a replay (with [InputReaderCommand::Replay]) and the reader
    ///   hasn't yet reported that the replay is complete.
    Extend,

    /// Tells the input reader to stop reading more input.
    ///
    /// The controller uses this to limit the number of buffered records and to
    /// respond to user requests to pause the pipeline.
    ///
    /// # Constraints
    ///
    /// The controller issues this only after a paired
    /// [InputReaderCommand::Extend].
    Pause,

    /// Tells the input reader to flush input buffers to the circuit.
    ///
    /// The input reader can call [InputConsumer::max_batch_size] to find out
    /// how many records it should flush. When it's done, it must call
    /// [InputConsumer::extended] to report it.
    ///
    /// The `checkpoint_requested` flag indicates that the controller is trying
    /// to checkpoint or suspend the pipeline. This serves as a hint to the reader
    /// to try to clear the checkpoint barrier by returning [Resume::Seek] or
    /// [Resume::Replay] if possible. For instance, if the reader has multiple
    /// buffers queued, it can choose to stop flushing them after reaching the first
    /// buffer that corresponds to a seekable position in the input stream.
    ///
    /// # Constraints
    ///
    /// The controller won't issue this command before it first issues [InputReaderCommand::Extend].
    Queue { checkpoint_requested: bool },

    /// Tells the reader it's going to be dropped soon and should clean up.
    ///
    /// The reader can continue to queue some data buffers afterward if that's
    /// the easiest implementation.
    ///
    /// # Constraints
    ///
    /// The controller calls this only once and won't call any other functions
    /// for a given reader after it calls this one.
    Disconnect,
}

impl InputReaderCommand {
    /// Returns this command translated to a [NonFtInputReaderCommand], or
    /// `None` if that is not possible (because this command is only for
    /// fault-tolerant endpoints).
    pub fn as_nonft(&self) -> Option<NonFtInputReaderCommand> {
        match self {
            InputReaderCommand::Replay { .. } => None,
            InputReaderCommand::Queue { .. } => Some(NonFtInputReaderCommand::Queue),
            InputReaderCommand::Extend => {
                Some(NonFtInputReaderCommand::Transition(PipelineState::Running))
            }
            InputReaderCommand::Pause => {
                Some(NonFtInputReaderCommand::Transition(PipelineState::Paused))
            }
            InputReaderCommand::Disconnect => Some(NonFtInputReaderCommand::Transition(
                PipelineState::Terminated,
            )),
        }
    }
}

/// A subset of [InputReaderCommand] that only includes the commands for
/// non-fault-tolerant connectors.
#[derive(Debug)]
pub enum NonFtInputReaderCommand {
    /// Equivalent to [InputReaderCommand::Queue].
    Queue,

    /// Equivalencies:
    ///
    /// - `Transition(PipelineState::Paused)`: [InputReaderCommand::Pause].
    ///
    /// - `Transition(PipelineState::Running)`: [InputReaderCommand::Extend].
    ///
    /// - `Transition(PipelineState::Terminated)`: [InputReaderCommand::Disconnect].
    Transition(PipelineState),
}

#[doc(hidden)]
pub struct InputQueueEntry<A, B> {
    /// Data buffer to push to the circuit.
    buffer: Option<B>,

    /// Time when data in this buffer was received from the transport endpoint.
    /// It is used to track the processing latency in different stages of the pipeline.
    timestamp: Timestamp,

    /// Start a transaction with the given label before pushing the buffer to the circuit
    /// unless a transaction is already in progress.
    start_transaction: Option<Option<String>>,

    /// Whether the transaction in `start_transaction` must contain the input of
    /// every host of a distributed connector (see
    /// [InputConsumer::start_transaction_on_all_hosts]).
    on_all_hosts: bool,

    /// Commit the transaction after pushing the buffer to the circuit if there is a transaction in progress.
    commit_transaction: bool,

    /// Auxiliary data associated with the buffer.
    aux: A,

    /// For a synchronized queue (see [InputQueue::synchronized]), the key at
    /// which the buffer's range of keys starts, so that every record in the
    /// buffer has a key of at least this one.  `None` for an entry that has
    /// no records to order, such as one with only auxiliary data.
    lower: Option<OrderKey>,

    /// Whether the queue's floor admits the entry.  The queue reports the
    /// buffer's records to the consumer as buffered only then, so that the
    /// pipeline does not take steps for records that it may not flush yet.
    admitted: bool,
}

impl<A, B> InputQueueEntry<A, B> {
    #[doc(hidden)]
    pub fn new_with_aux(timestamp: Timestamp, aux: A) -> Self {
        Self {
            buffer: None,
            timestamp,
            start_transaction: None,
            on_all_hosts: false,
            commit_transaction: false,
            aux,
            lower: None,
            admitted: false,
        }
    }

    #[doc(hidden)]
    pub fn with_buffer(self, buffer: Option<B>) -> Self {
        Self { buffer, ..self }
    }

    /// Start a transaction with the given label before pushing the buffer to the circuit
    /// unless a transaction is already in progress.
    pub fn with_start_transaction(self, start_transaction: Option<Option<String>>) -> Self {
        Self {
            start_transaction,
            on_all_hosts: false,
            ..self
        }
    }

    /// Like [Self::with_start_transaction], for a transaction that must contain
    /// the input of every host of a distributed connector (see
    /// [InputConsumer::start_transaction_on_all_hosts]).
    pub fn with_start_transaction_on_all_hosts(self, label: Option<String>) -> Self {
        Self {
            start_transaction: Some(label),
            on_all_hosts: true,
            ..self
        }
    }

    /// Commit the transaction after pushing the buffer to the circuit if there is a transaction in progress.
    pub fn with_commit_transaction(self, commit_transaction: bool) -> Self {
        Self {
            commit_transaction,
            ..self
        }
    }
}

/// Returns true if `floor` admits an entry whose range of keys starts at
/// `lower`, or that has no records to order if `lower` is `None`.
fn admits(floor: &InputFloor, lower: Option<&OrderKey>) -> bool {
    lower.is_none_or(|lower| floor.admits(lower))
}

/// A thread-safe queue for collecting and flushing input buffers.
///
/// Commonly used by `InputReader` implementations for staging buffers from
/// worker threads.
pub struct InputQueue<A = (), B = Box<dyn InputBuffer>> {
    #[allow(clippy::type_complexity)]
    pub queue: Mutex<VecDeque<InputQueueEntry<A, B>>>,
    pub consumer: Box<dyn InputConsumer>,
    pub transaction_in_progress: AtomicBool,

    /// A transaction boundary that the connector requested and the pipeline
    /// has not reached yet.  The queue flushes nothing until it does.
    pending_boundary: Mutex<Pending>,

    /// For a synchronized queue (see [Self::synchronized]), the global floor
    /// `F`.  `None` for a queue that is not synchronized.
    floor: Mutex<Option<InputFloor>>,

    /// For a synchronized queue, the key that [Self::push_entry] gives the
    /// entries pushed now as their `lower` key (see [Self::set_push_lower]).
    push_lower: Mutex<Option<OrderKey>>,

    /// For a synchronized queue, a floor on the keys of the records that the
    /// connector has not queued yet (see [Self::set_reading_floor]).
    reading: Mutex<InputFloor>,

    /// For a synchronized queue, the size of the entries that the floor does
    /// not admit yet (see [InputConsumer::set_held]).
    held: Mutex<BufferSize>,

    /// For a synchronized queue, the `lower` key of the entry that
    /// [Self::flush_with_aux_until] has taken off the queue but not flushed
    /// or put back yet, if any.  It still counts toward the floor of the
    /// records that are not flushed.
    in_flight: Mutex<Option<OrderKey>>,
}

/// How long a connector may wait for a transaction boundary before
/// [InputQueue] reports it.  It reports it again each time the wait doubles.
const BOUNDARY_WARNING_THRESHOLD: Duration = Duration::from_secs(60);

#[cfg(test)]
thread_local! {
    /// The time that [now] returns on this thread, if a test set one.
    static FAKE_NOW: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
}

/// Returns the current time, which a test can replace with `FAKE_NOW` so that
/// it does not depend on how fast it runs.
fn now() -> Instant {
    #[cfg(test)]
    if let Some(now) = FAKE_NOW.with(|now| now.get()) {
        return now;
    }
    Instant::now()
}

/// A pending transaction boundary, with how long the connector has waited.
struct Pending {
    boundary: PendingBoundary,
    wait: LongOperationWarning,
}

impl Pending {
    fn new(boundary: PendingBoundary) -> Self {
        Self {
            boundary,
            wait: LongOperationWarning::new_at(now(), BOUNDARY_WARNING_THRESHOLD),
        }
    }
}

/// A transaction boundary that the pipeline has not reached yet (see
/// [InputConsumer::open_transaction]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum PendingBoundary {
    /// No boundary is pending.
    #[default]
    None,

    /// The connector requested a transaction, which the pipeline has not
    /// opened yet.
    Open,

    /// The connector committed transaction `id`, which the pipeline has not
    /// closed yet.
    Close(TransactionId),
}

impl<A, B: InputBuffer> InputQueue<A, B> {
    pub fn new(consumer: Box<dyn InputConsumer>) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            consumer,
            transaction_in_progress: AtomicBool::new(false),
            pending_boundary: Mutex::new(Pending::new(PendingBoundary::None)),
            floor: Mutex::new(None),
            push_lower: Mutex::new(None),
            reading: Mutex::new(InputFloor::NotReady),
            held: Mutex::new(BufferSize::empty()),
            in_flight: Mutex::new(None),
        }
    }

    /// Returns this queue made synchronized, for a connector that reads its
    /// input in ranges of keys and orders it across hosts (see
    /// `TransportConfig::synchronizes_input` and the
    /// `feldera_types::coordination` module).
    ///
    /// A synchronized queue holds back each entry until its floor, initially
    /// [InputFloor::NotReady], admits the start of the entry's range (see
    /// [Self::set_input_floor]).  A flush stops at the first entry that the
    /// floor does not admit.  Otherwise, it works as for a queue that is not
    /// synchronized.  The entries that the floor holds back still count for
    /// backpressure (see [InputConsumer::set_held]).
    pub fn synchronized(self) -> Self {
        *self.floor.lock().unwrap() = Some(InputFloor::NotReady);
        self
    }

    /// Raises the floor of a synchronized queue to `floor`, and reports the
    /// records that it newly admits as buffered.  Returns true if the floor
    /// rose.  A floor that is not higher than the queue's does nothing.
    fn raise_floor(&self, floor: InputFloor) -> bool {
        let mut queue = self.queue.lock().unwrap();
        {
            let mut current = self.floor.lock().unwrap();
            if current.as_ref().is_none_or(|current| floor <= *current) {
                return false;
            }
            *current = Some(floor.clone());
        }
        let mut held = self.held.lock().unwrap();
        for entry in queue.iter_mut() {
            if !entry.admitted && admits(&floor, entry.lower.as_ref()) {
                entry.admitted = true;
                let len = Self::entry_len(entry);
                *held = held.saturating_sub(len);
                self.consumer.buffered(len);
            }
        }
        // Report under the `held` lock, so that the reports reach the
        // consumer in the order of the changes.  Otherwise, a stale total
        // could overwrite a newer one and keep the endpoint full.
        self.consumer.set_held(*held);
        true
    }

    /// Raises the floor of a synchronized queue to `floor` (see
    /// `raise_floor`), and reports the connector's own floor again,
    /// because the entries that it admits no longer hold it down.
    pub fn set_input_floor(&self, floor: InputFloor) {
        if self.raise_floor(floor) {
            self.report_input_floor();
        }
    }

    /// For a synchronized queue, records that every record that the
    /// connector has not queued yet has a key of at least `floor`, and
    /// reports the connector's floor (see [Self::report_input_floor]).
    pub fn set_reading_floor(&self, floor: InputFloor) {
        *self.reading.lock().unwrap() = floor;
        self.report_input_floor();
    }

    /// For a synchronized queue, reports the connector's floors to the
    /// consumer (see [InputConsumer::report_input_floor]): the lowest key of a
    /// record that the queue has not flushed, and of one that it has not
    /// admitted, either queued or not read yet.  If the consumer answers with
    /// the global floor at once, raises the floor to it, and repeats until the
    /// floor stays the same.  A queue that is not synchronized does nothing.
    ///
    /// The connector queues its ranges in key order, so the lowest key of a
    /// queued entry is that of the first one that has a key, or of the entry
    /// that a flush has taken off the queue, if it has one.
    pub fn report_input_floor(&self) {
        if self.input_floor().is_none() {
            return;
        }
        loop {
            let (unflushed, unadmitted) = {
                let queue = self.queue.lock().unwrap();
                let reading = self.reading.lock().unwrap().clone();
                let in_flight = self.in_flight.lock().unwrap().clone();
                let first = |unadmitted_only: bool| {
                    queue
                        .iter()
                        .filter(|entry| !unadmitted_only || !entry.admitted)
                        .find_map(|entry| entry.lower.clone())
                        .map_or(reading.clone(), |lower| {
                            reading.clone().min(InputFloor::Key(lower))
                        })
                };
                let unflushed = match in_flight {
                    Some(lower) => first(false).min(InputFloor::Key(lower)),
                    None => first(false),
                };
                (unflushed, first(true))
            };
            match self.consumer.report_input_floor(unflushed, unadmitted) {
                Some(floor) if self.raise_floor(floor.clone()) => (),
                _ => break,
            }
        }
    }

    /// For a synchronized queue of a connector that reads its input in
    /// ranges in key order, runs `read`, which queues one range, all of
    /// whose keys are at least `lower`.
    ///
    /// Sets the reading floor to `lower` before reading, because the connector
    /// has queued all of the ranges before this one, and tags the range's
    /// entries with `lower`.  Thus, once the global floor reaches `lower`, the
    /// range's entries are admitted as `read` queues them.
    ///
    /// The range must be no wider than the `LATENESS` of the column that
    /// orders it, so that admitting it at floor `lower` makes none of the
    /// records that no host has flushed yet late (see the
    /// `feldera_types::coordination` module).
    pub async fn read_synchronized_range<T>(
        &self,
        lower: OrderKey,
        read: impl Future<Output = T>,
    ) -> T {
        self.set_push_lower(Some(lower.clone()));
        self.set_reading_floor(InputFloor::Key(lower));
        let result = read.await;
        self.set_push_lower(None);
        result
    }

    /// Returns the floor of a synchronized queue, or `None` if the queue is
    /// not synchronized.
    pub fn input_floor(&self) -> Option<InputFloor> {
        self.floor.lock().unwrap().clone()
    }

    /// Gives the entries that [Self::push_entry] pushes from now on the
    /// `lower` key `lower`, until the next call.
    pub fn set_push_lower(&self, lower: Option<OrderKey>) {
        *self.push_lower.lock().unwrap() = lower;
    }

    fn entry_len(entry: &InputQueueEntry<A, B>) -> BufferSize {
        entry
            .buffer
            .as_ref()
            .map_or(BufferSize::empty(), |buffer| buffer.len())
    }

    /// Returns true if the front entry of `queue` may be flushed now: always
    /// for a queue that is not synchronized, and once the floor admits it for
    /// one that is.
    fn front_admitted(&self, queue: &VecDeque<InputQueueEntry<A, B>>) -> bool {
        queue.front().is_some_and(|entry| entry.admitted)
    }

    fn set_pending_boundary(&self, boundary: PendingBoundary) {
        *self.pending_boundary.lock().unwrap() = Pending::new(boundary);
    }

    /// Returns true if the connector must not flush now, because the pipeline
    /// has not reached the transaction boundary that the connector requested.
    ///
    /// The wait ends without anything here doing more, because:
    ///
    /// - The connector's request is already with the pipeline: the queue
    ///   passes a request to the consumer before it starts to wait.  A
    ///   multihost host reports its connectors' requests to the coordinator.
    ///
    /// - The coordinator opens a transaction whenever a host reports a request,
    ///   and adds the connector to an open transaction when it sees the
    ///   request.  It commits the transaction when no host reports a request
    ///   for it any more.
    ///
    /// - After a request, the connector waits until it is in the open
    ///   transaction (see [InputConsumer::joined_transaction]), not only until
    ///   a transaction is open.  The coordinator may already have decided to
    ///   commit that transaction without the connector.
    ///
    /// - The records that wait still count as buffered, so the host requests
    ///   another step, which flushes them once the boundary is reached.
    ///
    /// - The coordinator commits a transaction with steps that flush no input,
    ///   so no records can land in a transaction that is committing.
    ///
    fn awaiting_boundary(&self) -> bool {
        let mut pending = self.pending_boundary.lock().unwrap();
        if pending.boundary == PendingBoundary::None {
            return false;
        }
        let reached = match pending.boundary {
            PendingBoundary::None => true,
            PendingBoundary::Open => self
                .consumer
                .joined_transaction()
                .is_none_or(|joined| joined.is_some()),
            // A transaction that opens right after the commit is a different
            // transaction, so its records may land in it.  This checks the open
            // transaction, not membership: the coordinator may stop counting the
            // connector in the transaction before it commits.
            PendingBoundary::Close(id) => self
                .consumer
                .open_transaction()
                .is_none_or(|open| open != Some(id)),
        };
        if reached {
            *pending = Pending::new(PendingBoundary::None);
        }
        !reached
    }

    /// If the connector has input that waits for a transaction boundary, and
    /// has waited longer than [BOUNDARY_WARNING_THRESHOLD], reports it to the
    /// consumer as a non-fatal error, and again each time the wait doubles.
    ///
    /// A connector with nothing queued holds nothing back, so a long wait is
    /// normal: for example, a connector that commits its part of a
    /// transaction early waits for the transaction's other connectors to
    /// finish theirs.
    ///
    /// The caller must not hold the lock on `queue`.
    fn report_long_wait(&self) {
        if self.queue.lock().unwrap().is_empty() {
            return;
        }
        let mut pending = self.pending_boundary.lock().unwrap();
        let boundary = pending.boundary;
        if boundary == PendingBoundary::None {
            return;
        }
        pending.wait.check_at(now(), |elapsed| {
            let waiting_for = match boundary {
                PendingBoundary::Close(id) => format!("to commit transaction {id}"),
                _ => "to open the transaction that it requested".to_string(),
            };
            self.consumer.error(
                false,
                anyhow::anyhow!(
                    "this connector has waited {} seconds for the pipeline {waiting_for}, and it reads no more input until then",
                    elapsed.as_secs()
                ),
                Some("transaction_boundary"),
            );
        });
    }

    pub fn push_entry(&self, mut entry: InputQueueEntry<A, B>, errors: Vec<ParseError>) {
        self.consumer.parse_errors(errors);
        let len = Self::entry_len(&entry);

        let mut queue = self.queue.lock().unwrap();
        if entry.lower.is_none() {
            entry.lower = self.push_lower.lock().unwrap().clone();
        }
        entry.admitted = match &*self.floor.lock().unwrap() {
            None => true,
            Some(floor) => admits(floor, entry.lower.as_ref()),
        };
        let admitted = entry.admitted;
        queue.push_back(entry);
        if admitted {
            self.consumer.buffered(len);
        } else {
            let mut held = self.held.lock().unwrap();
            *held += len;
            // Report under the `held` lock (see [Self::raise_floor]).
            self.consumer.set_held(*held);
        }

        // The endpoint pushed an empty buffer. This likely indicates that the accompanying aux data
        // needs to be processed by the endpoint after preceding buffers have been flushed. However,
        // since we didn't report any buffered records, the controller may never perform another step,
        // so we nudge it to do it.
        if len.records == 0 {
            self.consumer.request_step();
        }
    }

    /// Appends `buffer`, to the queue, and associates it with `aux`.  Reports
    /// to the controller that `errors` have occurred during parsing.
    pub fn push_with_aux(
        &self,
        (buffer, errors): (Option<B>, Vec<ParseError>),
        timestamp: Timestamp,
        aux: A,
    ) {
        let entry = InputQueueEntry::new_with_aux(timestamp, aux).with_buffer(buffer);

        self.push_entry(entry, errors);
    }

    /// Runs `release` on the auxiliary data of every queued entry, leaving the
    /// entries themselves queued.
    ///
    /// A reader that is shutting down calls this to release whatever the
    /// auxiliary data owns, so that a producer waiting on a queued entry is
    /// told rather than left waiting.
    ///
    /// The entries stay queued because their records were reported to the
    /// consumer by [`Self::push_entry`] and only a flush credits them back
    /// through [`InputConsumer::extended`]. Discarding them would leave the
    /// endpoint charged with records no step can consume, and the controller
    /// keeps stepping for as long as an endpoint it polls reports records
    /// buffered.
    ///
    /// `release` runs under the queue lock, so it must not queue anything.
    pub fn release_aux(&self, mut release: impl FnMut(&mut A)) {
        for entry in self.queue.lock().unwrap().iter_mut() {
            release(&mut entry.aux);
        }
    }

    /// Flushes a batch of records to the circuit and returns the auxiliary data
    /// that was associated with those records.
    ///
    /// This always flushes whole buffers to the circuit (with `flush`),
    /// since auxiliary data is associated with a whole buffer rather than with
    /// individual records. If the auxiliary data type `A` is `()`, then
    /// [InputQueue<()>::flush] avoids that and so is a better choice.
    #[allow(clippy::type_complexity)]
    pub fn flush_with_aux(&self) -> (BufferSize, Option<Xxh3Default>, Vec<(Timestamp, A)>) {
        self.flush_with_aux_until(&|_| false)
    }

    /// Flushes a batch of records to the circuit and returns the auxiliary data
    /// that was associated with those records.
    ///
    /// Stops after flushing at least `max_batch_size` records or after flushing a
    /// buffer whose auxiliary data satisfies the `stop_at` predicate, whichever
    /// happens first.
    ///
    /// This always flushes whole buffers to the circuit (with `flush`),
    /// since auxiliary data is associated with a whole buffer rather than with
    /// individual records. If the auxiliary data type `A` is `()`, then
    /// [InputQueue<()>::flush] avoids that and so is a better choice.
    #[allow(clippy::type_complexity)]
    pub fn flush_with_aux_until(
        &self,
        stop_at: &dyn Fn(&A) -> bool,
    ) -> (BufferSize, Option<Xxh3Default>, Vec<(Timestamp, A)>) {
        let mut total = BufferSize::empty();
        let mut hasher = self.consumer.hasher();
        let n = self.consumer.max_batch_size();
        let mut consumed_aux = Vec::new();

        let mut stop = false;

        while !stop && total.records < n && !self.awaiting_boundary() {
            let Some(InputQueueEntry {
                buffer,
                timestamp,
                aux,
                start_transaction,
                on_all_hosts,
                commit_transaction,
                lower,
                admitted,
            }) = ({
                let mut queue = self.queue.lock().unwrap();
                if self.front_admitted(&queue) {
                    let entry = queue.pop_front();
                    // Until the entry is flushed or put back, a report of the
                    // floor must still see it.
                    if let Some(entry) = &entry {
                        self.in_flight.lock().unwrap().clone_from(&entry.lower);
                    }
                    entry
                } else {
                    None
                }
            })
            else {
                break;
            };

            if let Some(label) = start_transaction {
                self.start_transaction(label.as_deref(), on_all_hosts);
                if self.awaiting_boundary() {
                    // Keep the entry, without its request, for when the
                    // transaction opens.
                    self.queue.lock().unwrap().push_front(InputQueueEntry {
                        buffer,
                        timestamp,
                        aux,
                        start_transaction: None,
                        on_all_hosts: false,
                        commit_transaction,
                        lower,
                        admitted,
                    });
                    *self.in_flight.lock().unwrap() = None;
                    stop = true;
                    break;
                }
            }

            if let Some(mut buffer) = buffer {
                total += buffer.len();
                if let Some(hasher) = hasher.as_mut() {
                    buffer.hash(hasher);
                }
                stop = !self.consumer.check_flush(buffer.flush());
            }
            *self.in_flight.lock().unwrap() = None;

            stop |= stop_at(&aux);
            consumed_aux.push((timestamp, aux));

            if commit_transaction && self.commit_transaction() {
                break;
            }
        }

        // Process any entries with aux data only.
        let mut queue = self.queue.lock().unwrap();
        while !stop
            && !self.awaiting_boundary()
            && self.front_admitted(&queue)
            && queue
                .front()
                .is_some_and(|InputQueueEntry { buffer, .. }| buffer.is_none())
        {
            let Some(InputQueueEntry {
                timestamp,
                aux,
                start_transaction,
                on_all_hosts,
                commit_transaction,
                lower,
                admitted,
                ..
            }) = queue.pop_front()
            else {
                break;
            };

            if let Some(label) = start_transaction {
                self.start_transaction(label.as_deref(), on_all_hosts);
                if self.awaiting_boundary() {
                    queue.push_front(InputQueueEntry {
                        buffer: None,
                        timestamp,
                        aux,
                        start_transaction: None,
                        on_all_hosts: false,
                        commit_transaction,
                        lower,
                        admitted,
                    });
                    break;
                }
            }

            stop = stop_at(&aux);
            consumed_aux.push((timestamp, aux));

            if commit_transaction && self.commit_transaction() {
                break;
            }
        }
        drop(queue);
        self.report_long_wait();
        // Flushing can raise the lowest key that is not flushed.
        self.report_input_floor();

        (total, hasher, consumed_aux)
    }

    pub fn len(&self) -> usize {
        self.queue.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn start_transaction(&self, label: Option<&str>, on_all_hosts: bool) -> bool {
        if self
            .transaction_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            if on_all_hosts {
                self.consumer.start_transaction_on_all_hosts(label);
            } else {
                self.consumer.start_transaction(label);
            }
            self.set_pending_boundary(PendingBoundary::Open);
            true
        } else {
            false
        }
    }

    /// Starts a transaction now, instead of when the queue flushes an entry
    /// that starts one ([`InputQueueEntry::with_start_transaction`]), and
    /// reports whether the pipeline accepted it
    /// ([`InputConsumer::try_start_transaction`]).
    ///
    /// The transaction stays open until the queue flushes an entry that
    /// commits it ([`InputQueueEntry::with_commit_transaction`]).  Until
    /// then, an entry that starts a transaction does nothing.
    ///
    /// # Arguments
    ///
    /// * `label` - An optional label for the transaction, for debugging.
    /// * `on_all_hosts` - True if the transaction must contain the input of
    ///   every host of a distributed connector.
    ///
    /// # Returns
    ///
    /// An error, with nothing done, if the connector has a transaction in
    /// progress already or if the pipeline refuses the request.
    pub fn try_start_transaction(&self, label: Option<&str>, on_all_hosts: bool) -> AnyResult<()> {
        if self
            .transaction_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            anyhow::bail!("the connector has not committed the transaction that it started");
        }
        if let Err(error) = self.consumer.try_start_transaction(label, on_all_hosts) {
            self.transaction_in_progress.store(false, Ordering::Release);
            return Err(error);
        }
        self.set_pending_boundary(PendingBoundary::Open);
        Ok(())
    }

    /// Continues, after a restart, the transaction that the connector had started and not
    /// committed, if the pipeline resumed it ([`InputConsumer::resume_transaction`]). Call it
    /// while the controller opens the connector at a position inside such a transaction,
    /// before the connector queues input.
    ///
    /// # Arguments
    ///
    /// * `label` - The label of the transaction.
    ///
    /// # Returns
    ///
    /// True if the connector continues the transaction: it stays open until a later entry
    /// commits it, and a start entry before that does nothing. False, with nothing done, if
    /// the pipeline resumed no such transaction or a transaction is in progress already: the
    /// connector then starts a transaction when it next has input for one.
    pub fn resume_transaction(&self, label: Option<&str>) -> bool {
        if self
            .transaction_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        if !self.consumer.resume_transaction(label) {
            self.transaction_in_progress.store(false, Ordering::Release);
            return false;
        }
        self.set_pending_boundary(PendingBoundary::Open);
        true
    }

    fn commit_transaction(&self) -> bool {
        if self
            .transaction_in_progress
            .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.consumer.commit_transaction();
            self.pending_close();
            true
        } else {
            false
        }
    }

    /// Records that the connector committed the transaction that is open now,
    /// if any.
    fn pending_close(&self) {
        self.set_pending_boundary(match self.consumer.open_transaction() {
            Some(Some(id)) => PendingBoundary::Close(id),
            _ => PendingBoundary::None,
        });
    }
}

impl InputQueue<(), Box<dyn InputBuffer>> {
    /// Appends `buffer`, if nonempty,` to the queue.  Reports to the controller
    /// that `errors` occurred during parsing.
    pub fn push(
        &self,
        (buffer, errors): (Option<Box<dyn InputBuffer>>, Vec<ParseError>),
        timestamp: Timestamp,
    ) {
        self.push_with_aux((buffer, errors), timestamp, ())
    }

    /// Flushes a batch of records to the circuit and reports to the consumer
    /// that it was done.
    ///
    /// Only non-fault-tolerant input adapters can use this.
    pub fn queue(&self) {
        // This does not hold back entries that a synchronized queue's floor
        // does not admit, so a synchronized queue must use
        // [InputQueue::flush_with_aux_until].
        debug_assert!(
            self.input_floor().is_none(),
            "a synchronized InputQueue must flush with flush_with_aux_until"
        );
        let mut total = BufferSize::empty();
        let n = self.consumer.max_batch_size();
        let mut consumed = Vec::new();

        while total.records < n && !self.awaiting_boundary() {
            let Some(InputQueueEntry {
                buffer,
                timestamp,
                start_transaction,
                on_all_hosts,
                commit_transaction,
                ..
            }) = self.queue.lock().unwrap().pop_front()
            else {
                break;
            };

            if let Some(label) = start_transaction {
                self.start_transaction(label.as_deref(), on_all_hosts);
                if self.awaiting_boundary() {
                    // Keep the entry, without its request, for when the
                    // transaction opens.
                    self.queue.lock().unwrap().push_front(InputQueueEntry {
                        buffer,
                        timestamp,
                        start_transaction: None,
                        on_all_hosts: false,
                        commit_transaction,
                        aux: (),
                        lower: None,
                        admitted: true,
                    });
                    break;
                }
            }

            if let Some(mut buffer) = buffer {
                let mut taken = buffer.take_some(n - total.records);
                total += taken.len();
                consumed.push(Watermark::new(timestamp, None));
                if !self.consumer.check_flush(taken.flush()) {
                    break;
                }
                drop(taken);
                if !buffer.is_empty() {
                    self.queue.lock().unwrap().push_front(InputQueueEntry {
                        buffer: Some(buffer),
                        timestamp,
                        start_transaction: None,
                        on_all_hosts: false,
                        commit_transaction,
                        aux: (),
                        lower: None,
                        admitted: true,
                    });
                    break;
                }
            }

            if commit_transaction {
                self.commit_transaction();
                break;
            }
        }
        self.report_long_wait();
        self.consumer.extended(total, None, consumed);
    }
}

/// Reads data from an endpoint.
///
/// Use [`TransportInputEndpoint::open`] to obtain an [`InputReader`].
pub trait InputReader: Send + Sync {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync>;

    /// Requests the input reader to execute `command`.
    fn request(&self, command: InputReaderCommand);

    /// Returns true if the endpoint is closed, meaning that it has already
    /// acted on all of the commands that it ever will.  An endpoint closes
    /// after [InputReaderCommand::Disconnect] or after a fatal error.
    ///
    /// An endpoint should not close just because it came to the end of its
    /// input.  An endpoint that calls [InputConsumer::eoi] must keep acting on
    /// commands until it is told to [InputReaderCommand::Disconnect].
    /// (Otherwise, the controller removes the endpoint, so it no longer
    /// appears in statistics, cannot be paused or started or issue completion
    /// tokens, and is left out of checkpoints.  When the pipeline resumes from
    /// such a checkpoint, the endpoint appears to be new, so the pipeline
    /// waits for approval and the endpoint starts reading again from the
    /// beginning.)
    ///
    /// The controller waits for an endpoint to act on a command such as
    /// [InputReaderCommand::Queue] until it acts on it or closes, even after
    /// it asks the endpoint to [InputReaderCommand::Disconnect].  An endpoint
    /// that stops acting on commands without closing makes the controller wait
    /// forever.
    ///
    /// An endpoint is often implemented in terms of a channel to a thread. In
    /// such a case, this can be implemented in terms of `is_closed` on the
    /// channel's sender.
    fn is_closed(&self) -> bool;

    fn replay(&self, metadata: JsonValue, data: RmpValue) {
        self.request(InputReaderCommand::Replay { metadata, data });
    }

    fn extend(&self) {
        self.request(InputReaderCommand::Extend);
    }

    fn pause(&self) {
        self.request(InputReaderCommand::Pause);
    }

    fn queue(&self, checkpoint_requested: bool) {
        self.request(InputReaderCommand::Queue {
            checkpoint_requested,
        });
    }

    fn disconnect(&self) {
        self.request(InputReaderCommand::Disconnect);
    }

    /// Takes a future that completes when the reader's worker and cleanup have
    /// finished. The controller registers it when opening the reader and waits
    /// for it in blocking shutdown, including for readers removed earlier.
    ///
    /// Taking this future must not initiate shutdown or block. Readers without
    /// asynchronous cleanup need not implement this hook.
    fn take_completion(&self) -> Option<futures::future::BoxFuture<'static, ()>> {
        None
    }

    /// Returns the approximate amount of memory used by the connector's
    /// underlying implementation.  For the Kafka connectors, for example, this
    /// is the amount of memory used by librdkafka.  Not all connectors use a
    /// substantial amount of memory, so the default implementation returns 0.
    fn memory(&self) -> usize {
        0
    }

    /// For a distributed connector whose hosts must all use a value that one
    /// host chooses before they read input, returns the value that this host
    /// chose, if this host is the one that chooses it (see
    /// `TransportConfig::needs_input_choice`).  The reader must choose the
    /// value before its endpoint's `open` returns.
    ///
    /// The default implementation returns `None`.
    fn startup_choice(&self) -> Option<JsonValue> {
        None
    }

    /// For a synchronized input connector (see
    /// `TransportConfig::synchronizes_input`), raises the global floor `F` to
    /// the one that the coordinator computed: the reader may admit the records
    /// that `floor` allows (see the `feldera_types::coordination` module).  A
    /// floor that is not higher than the reader's does nothing.
    ///
    /// A reader that synchronizes its input starts with
    /// [InputFloor::NotReady].  The default implementation does nothing.
    fn set_input_floor(&self, _floor: InputFloor) {}

    /// Executes a connector-specific command, which the client sends to the
    /// connector's `/command` endpoint.
    ///
    /// The call itself must not block: a command that takes time does its work
    /// in the future that it returns.  The future must complete even if the
    /// reader closes first.
    ///
    /// # Arguments
    ///
    /// * `command` - The command, a JSON value whose structure the connector
    ///   defines.
    ///
    /// # Returns
    ///
    /// A future that yields the connector's answer to the command, or the
    /// reason why the connector did not execute it.  The default
    /// implementation, for a connector without commands, refuses every
    /// command.
    fn command(
        &self,
        _command: JsonValue,
    ) -> futures::future::BoxFuture<'static, Result<JsonValue, InputCommandError>> {
        Box::pin(std::future::ready(Err(InputCommandError::Invalid(
            "this connector does not support custom commands".to_string(),
        ))))
    }
}

/// The reason why an input connector did not execute a command (see
/// [InputReader::command]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InputCommandError {
    /// The command is not valid: the connector does not support it, or it
    /// cannot accept the command's arguments.  The same command fails again.
    Invalid(String),

    /// The command is valid, but the connector or the pipeline is in a state
    /// in which the connector cannot execute it.  The client can send the
    /// command again after the state changes.
    Conflict(String),

    /// The connector could not finish the command now, for a reason that can
    /// go away without the client: for example, a service that the connector
    /// depends on failed, or the pipeline did not act in time.  The message
    /// says whether the command took effect.
    Unavailable(String),
}

impl Display for InputCommandError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid(error) | Self::Conflict(error) | Self::Unavailable(error) => {
                f.write_str(error)
            }
        }
    }
}

impl std::error::Error for InputCommandError {}

/// Position in an input stream, including the timestamp when the data was ingested
/// from the transport endpoint and transport-specific metadata such as delta table
/// version or Kafka partition offsets.
#[derive(Clone, Debug)]
pub struct Watermark {
    pub timestamp: Timestamp,
    pub metadata: Option<JsonValue>,
}

impl Watermark {
    pub fn new(timestamp: Timestamp, metadata: Option<JsonValue>) -> Self {
        Self {
            timestamp,
            metadata,
        }
    }
}

/// Input stream consumer.
///
/// A transport endpoint pushes binary data downstream via an instance of this
/// trait.
pub trait InputConsumer: Send + Sync + DynClone {
    /// Returns the maximum number of records that an `InputReader` should queue
    /// in response to a [InputReaderCommand::Queue] command.
    ///
    /// Nothing keeps the endpoint from queuing more than this if necessary (for
    /// example, if for the sake of lateness it needs to group more than this
    /// number of records together).
    fn max_batch_size(&self) -> usize;

    /// Returns the level of fault tolerance that the pipeline supports, if any.
    ///
    /// An endpoint only needs to implement `min(endpoint_ft, pipeline_ft)`
    /// fault tolerance, where `endpoint_ft` is what the endpoint returns from
    /// `InputEndpoint::fault_tolerance` and `pipeline_ft` is what this function
    /// returns.  For example, if an input adapter supports
    /// `Some(FtModel::ExactlyOnce)`, but the pipeline's fault tolerance level
    /// is `None`, then the input adapter can simply pass `None` as `resume` to
    /// [InputConsumer::extended].  This optimization is, probably, worthwhile
    /// only to input adapters that log a copy of all of their data, instead of
    /// just metadata.
    fn pipeline_fault_tolerance(&self) -> Option<FtModel>;

    /// Returns a hasher, if the fault tolerance model calls for hashing, and
    /// `None` otherwise.
    ///
    /// This is just a convenience method.  Connectors can do hashing any way
    /// they like, as long as they do it the same way for new data and for
    /// replays.
    fn hasher(&self) -> Option<Xxh3Default> {
        match self.pipeline_fault_tolerance() {
            Some(FtModel::ExactlyOnce) => Some(Xxh3Default::new()),
            _ => None,
        }
    }

    /// Reports `errors` as parse errors.
    fn parse_errors(&self, errors: Vec<ParseError>);

    /// Reports that the input adapter has internally buffered `amt` records and
    /// bytes.
    ///
    /// Fault-tolerant input adapters should report buffered data during replay
    /// as well as in normal operation.
    fn buffered(&self, amt: BufferSize);

    /// Reports that the input adapter has completed flushing `amt` data to the
    /// circuit, that hash to `hash`, in response to an
    /// [InputReaderCommand::Replay] request.
    ///
    /// Only a fault-tolerant input adapter will invoke this.
    fn replayed(&self, amt: BufferSize, hash: u64);

    /// Reports that the input adapter has completed flushing `amt` data to the
    /// circuit, that hash to `hash`, in response to an
    /// [InputReaderCommand::Queue] request.
    ///
    /// If the step is one that the input adapter can restart after, or replay,
    /// then it should supply that as `resume` (see [Resume] for details).
    fn extended(&self, amt: BufferSize, resume: Option<Resume>, watermarks: Vec<Watermark>);

    /// Reports that the endpoint has reached end of input and that no more data
    /// will be received from the endpoint.
    ///
    /// If the endpoint has already indicated that it has buffered records then
    /// the controller will request them in future [InputReaderCommand::Queue]
    /// messages. The endpoint must not make further calls to
    /// [InputConsumer::buffered] or [InputConsumer::parse_errors].
    ///
    /// The endpoint must keep acting on commands after this call, until
    /// [InputReaderCommand::Disconnect], because the controller removes an
    /// endpoint that closes (see [InputReader::is_closed]).
    fn eoi(&self);

    /// Request the controller to schedule a step even if the connector hasn't queued
    /// any records.
    fn request_step(&self);

    /// The connector is initiating a transaction. `label` is an optional label for
    /// the transaction for debugging purposes.
    ///
    /// This function can be invoked in response to a `Queue` command.
    ///
    /// Any updates pushed by the connector after this function is invoked will be part
    /// of the transaction.
    ///
    /// The connector _must_ perform a matching call to `commit_transaction` to commit the
    /// transaction.
    ///
    /// Multiple connectors can initiate a transaction concurrently, in which case their
    /// updates will be combined into a single transaction. The transaction will be committed
    /// when all the connectors have committed it.
    fn start_transaction(&self, label: Option<&str>);

    /// Like [`start_transaction`](Self::start_transaction), for a transaction
    /// that must contain the input of every host of a distributed connector.
    /// Every host calls this, and the pipeline keeps the transaction open
    /// until all of the hosts have committed it.
    ///
    /// The default implementation calls `start_transaction`, which is right
    /// for a single-host pipeline.
    fn start_transaction_on_all_hosts(&self, label: Option<&str>) {
        self.start_transaction(label);
    }

    /// Like [`start_transaction`](Self::start_transaction), for a connector
    /// that starts a transaction when the client tells it to, outside of a
    /// `Queue` command, and that must know whether the pipeline accepted the
    /// request ([`InputQueue::try_start_transaction`]).
    ///
    /// The pipeline accepts the request only if the connector can have a new
    /// part in a transaction now.  It refuses the request while it commits a
    /// transaction, and while a transaction that the connector started
    /// before, and has committed its part of, is still open: the connector
    /// cannot join one transaction twice.
    ///
    /// In a multihost pipeline, an accepted request only reaches the
    /// coordinator, which opens the transaction later:
    /// [`joined_transaction`](Self::joined_transaction) reports when the
    /// connector is in it.
    ///
    /// # Arguments
    ///
    /// * `label` - An optional label for the transaction, for debugging.
    /// * `on_all_hosts` - True if the transaction must contain the input of
    ///   every host of a distributed connector, as with
    ///   [`start_transaction_on_all_hosts`](Self::start_transaction_on_all_hosts).
    ///
    /// # Returns
    ///
    /// An error, with nothing done, if the pipeline refuses the request.  The
    /// default implementation starts the transaction and never fails.
    fn try_start_transaction(&self, label: Option<&str>, on_all_hosts: bool) -> AnyResult<()> {
        if on_all_hosts {
            self.start_transaction_on_all_hosts(label);
        } else {
            self.start_transaction(label);
        }
        Ok(())
    }

    /// The connector asks to continue, after a restart, a transaction that it had started
    /// and not committed: the controller opened the connector at a position inside it.
    ///
    /// Only the pipeline knows whether that transaction is still open. A position alone does
    /// not say: a pipeline that restarts from a checkpoint has no open transaction, and a
    /// transaction can end without its connector, for example when the connector fails. The
    /// pipeline continues the transaction only if its engine resumed a transaction that the
    /// connector had started. The connector is then an initiator of the transaction, as after
    /// [`start_transaction`](Self::start_transaction), and must commit it with a matching
    /// call to `commit_transaction`.
    ///
    /// The connector invokes this function while the controller opens it, before it queues
    /// input ([`InputQueue::resume_transaction`]).
    ///
    /// # Arguments
    ///
    /// * `label` - The label of the transaction.
    ///
    /// # Returns
    ///
    /// True if the pipeline continues the transaction, and false, with nothing done, if it
    /// resumed no such transaction. By default the pipeline resumes none.
    fn resume_transaction(&self, _label: Option<&str>) -> bool {
        false
    }

    /// Whether a restart of the pipeline can resume a transaction that was open when the
    /// pipeline stopped, after the last position that the connector reported in it with
    /// [`extended`](Self::extended). By default it cannot.
    fn resumes_open_transactions(&self) -> bool {
        false
    }

    /// The connector is committing a transaction started by a previous `start_transaction` call.
    ///
    /// This function can be invoked in response to a `Queue` command after pushing all updates that
    /// belong to the the transaction, immediately before calling `extended`. The connector cannot
    /// queue any more updates after this function is invoked, until the next `Queue` command.
    fn commit_transaction(&self);

    /// Reports which transaction, if any, the records that the connector
    /// flushes now land in.  [InputQueue] uses this to keep each of a
    /// connector's records on the side of a transaction boundary that the
    /// connector requested.
    ///
    /// The answer differs between single-host and multihost pipelines:
    ///
    /// - A single-host pipeline acts on
    ///   [`start_transaction`](Self::start_transaction) and
    ///   [`commit_transaction`](Self::commit_transaction) at once, so records
    ///   that the connector flushes after a request already land on the
    ///   requested side of the boundary.  This returns `None`, and
    ///   [InputQueue] never holds records back.
    ///
    /// - A host of a multihost pipeline only reports its connectors' requests
    ///   to the coordinator, which opens and commits the transaction on every
    ///   host later, between steps.  Records flushed before then would land on
    ///   the wrong side of the boundary.  This returns `Some(Some(id))` while
    ///   transaction `id` is open and `Some(None)` while no transaction is
    ///   open.  After a request, [InputQueue] holds the connector's records
    ///   until the coordinator has acted on it: after a start, until a
    ///   transaction is open; after a commit of transaction `id`, until `id`
    ///   is no longer open.
    ///
    /// The default implementation returns `None`, which is right for a
    /// single-host pipeline.
    fn open_transaction(&self) -> Option<Option<TransactionId>> {
        None
    }

    /// Like [`open_transaction`](Self::open_transaction), but reports an open
    /// transaction only if the pipeline counts this connector in it.
    ///
    /// In a multihost pipeline, the coordinator decides which connectors are
    /// in a transaction, from requests that reach it late.  It may already
    /// have decided to commit the open transaction without the connector, so
    /// records that the connector flushes into it after a request would leave
    /// the rest of the connector's transaction for another one, or for none.
    /// [InputQueue] uses this to wait after a request until the connector is
    /// in the open transaction.
    ///
    /// The default implementation returns the same as `open_transaction`.
    fn joined_transaction(&self) -> Option<Option<TransactionId>> {
        self.open_transaction()
    }

    /// Returns true if the user paused the connector, with the `paused`
    /// setting of the connector or through the API.
    ///
    /// A connector does not need this to stop reading: the controller sends
    /// [`InputReaderCommand::Pause`] for that.  The controller also sends
    /// that command for a short time for reasons of its own, for example
    /// when the connector's queue is full, or when the coordinator of a
    /// multihost pipeline starts a transaction or makes a checkpoint.  This
    /// method tells a connector that the pause lasts until the user ends it.
    ///
    /// The default implementation returns false.
    fn paused_by_user(&self) -> bool {
        false
    }

    /// Register connector-specific metrics for Prometheus export.
    ///
    /// A connector may call this once during [`TransportInputEndpoint::open`]
    /// to provide an [`Arc<dyn ConnectorMetrics>`] whose [`ConnectorMetrics::metrics`]
    /// will be polled on every scrape.  The default implementation is a no-op,
    /// so connectors that have no custom metrics need not override it.
    fn set_custom_metrics(&self, _metrics: Arc<dyn ConnectorMetrics>) {}

    /// Reports that this host of a distributed connector reads `mine` of the
    /// `total` units, such as partitions or files, that the hosts divide, so
    /// that the controller can give this host the same fraction of the
    /// connector's backpressure thresholds.  A host that reads the rest of the
    /// input alone, such as the host that follows a table's log after the
    /// snapshot, reports `(1, 1)`.  The default implementation does nothing.
    fn set_input_share(&self, _mine: usize, _total: usize) {}

    /// For a synchronized input connector (see
    /// `TransportConfig::synchronizes_input`), reports this host's floors:
    ///
    /// - `unflushed`, the host's floor `f_h`: every record that the reader has
    ///   not flushed to the circuit yet, including the ones that it has not
    ///   read yet, has a key of at least `unflushed` (see the
    ///   `feldera_types::coordination` module).
    ///
    /// - `unadmitted`: every record that the reader has not admitted yet has a
    ///   key of at least `unadmitted`.
    ///
    /// Returns the global floor to use from now on, if this host decides it
    /// alone, because it reads all of the connector's input.  Otherwise,
    /// returns `None`, and the global floor arrives later through
    /// [InputReader::set_input_floor].  A host that decides alone flushes its
    /// records in the order that it admits them, so it may use `unadmitted`.
    /// Hosts that the coordinator synchronizes flush at their own pace, so
    /// they report `unflushed`.
    ///
    /// The default implementation returns `Some(unadmitted)`, as for a
    /// connector on a single host.
    fn report_input_floor(
        &self,
        _unflushed: InputFloor,
        unadmitted: InputFloor,
    ) -> Option<InputFloor> {
        Some(unadmitted)
    }

    /// For a synchronized input connector, reports the size of the records
    /// that the reader has queued but not admitted yet, because the floor
    /// holds them back.  They count toward the connector's queue limits, so
    /// that a host that reads ahead of the others pauses, but not toward the
    /// records that trigger a step, because a step cannot take them yet.
    ///
    /// The default implementation does nothing.
    fn set_held(&self, _held: BufferSize) {}

    /// Returns a watch receiver that fires each time pipeline step processing
    /// completes.  The value is the count of fully-processed steps
    /// (`total_completed_steps`): a record ingested in step `n` is done when
    /// the value exceeds `n`.
    ///
    /// Input adapters can use this to defer acknowledgment (e.g. a CDC
    /// connector holding a replication slot) until their data has been
    /// processed by the circuit and all output connectors.
    ///
    /// Returns `None` if the consumer does not support completion tracking.
    fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>>;

    /// Returns a watch receiver that fires each time a durable checkpoint
    /// completes.  The value is the count of checkpointed steps: a record
    /// ingested in step `n` is durably stored when the value exceeds `n`.
    ///
    /// Input adapters that require at-least-once delivery stronger than step
    /// completion (e.g. a CDC connector that must not advance its replication
    /// slot past the last checkpoint) can wait on this rather than on
    /// [`completion_watcher`][Self::completion_watcher].
    ///
    /// Returns `Some` only when fault tolerance is enabled for the pipeline
    /// (which implies storage is configured and checkpoints are scheduled).
    /// Returns `None` otherwise, in which case the connector should fall back
    /// to [`completion_watcher`][Self::completion_watcher].
    fn checkpoint_watcher(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        None
    }

    /// The step the controller is building, which is the step that data
    /// flushed in answer to the current [`InputReaderCommand::Queue`] lands in.
    ///
    /// An adapter that defers acknowledgment needs this rather than
    /// `total_completed_steps`, which is a minimum over the output connectors
    /// and so only a lower bound on the step being fed: a lagging output makes
    /// it name a step whose checkpoint predates the rows.
    ///
    /// A consumer that returns `Some` from [`completion_watcher`] or
    /// [`checkpoint_watcher`] must return `Some` here while handling a `Queue`
    /// command. Those two say that acknowledgment can be deferred, and this
    /// says what it waits for; an adapter offered the first two without this
    /// cannot tell which step holds its rows, and may refuse to run rather
    /// than acknowledge them against the wrong one.
    ///
    /// The value is meaningful only while handling a `Queue` command. Returns
    /// `None` if the consumer does not track steps.
    ///
    /// [`completion_watcher`]: Self::completion_watcher
    /// [`checkpoint_watcher`]: Self::checkpoint_watcher
    fn current_step(&self) -> Option<Step> {
        None
    }

    /// Reports an error of the endpoint.
    ///
    /// - With `fatal`, the endpoint stopped and will not queue any more data.
    ///   The endpoint must stop after it reports a fatal error: the consumer
    ///   records the error and, if the endpoint is in a transaction, commits
    ///   the input that the endpoint queued before, but does not stop the
    ///   endpoint.
    /// - Without `fatal`, the endpoint could not receive some data and lost
    ///   it, and it continues.
    ///
    /// A problem that the endpoint retries with no data loss is not an
    /// error: report it with [`Self::update_connector_health`].
    ///
    /// The optional `tag` groups errors of one kind, e.g., for rate limiting.
    fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>);

    /// Reports an endpoint failure as a diagnostic.
    ///
    /// The default forwards the message to [`Self::error`].
    fn report_diagnostic(
        &self,
        fatal: bool,
        diagnostic: ConnectorDiagnostic,
        tag: Option<&'static str>,
    ) {
        self.error(fatal, AnyError::new(diagnostic), tag)
    }

    /// Checks `result`, the outcome of flushing input to the circuit.
    ///
    /// A failed flush is a fatal error of the endpoint: this reports it with
    /// [`Self::error`] and returns `false`.
    fn check_flush(&self, result: AnyResult<()>) -> bool {
        match result {
            Ok(()) => true,
            Err(error) => {
                self.error(true, error, None);
                false
            }
        }
    }

    /// Updates the health status of the connector.
    ///
    /// An endpoint that cannot receive data now, but retries with no data
    /// loss, reports itself unhealthy while it retries and healthy again once
    /// it succeeds.  Data loss is an error, not a health status: report it
    /// with [`Self::error`].
    fn update_connector_health(&self, health: ConnectorHealth);
}

/// Information needed to restart after or replay input.
///
/// Feldera supports a few ways to checkpoint and resume a pipeline.  These
/// operations in turn require support from the pipeline's input adapters:
///
/// 1. To support suspend and resume, or at-least-once fault tolerance, the
///    input adapter must indicate, per step, how to restart from just after
///    that step, by passing `Some(Resume::*)` to [InputConsumer::extended].
///
///    Such input adapters might have steps for which seeking would be
///    impractical.  Such an input adapter may skip over those steps by passing
///    `Some(Resume::Barrier)` instead; the controller will not try to
///    checkpoint after them.
///
/// 2. To additionally support exactly once fault tolerance, the input adapter
///    must indicate, per step, both how to restart after the step and how to
///    replay exactly that step, by passing `Some(Resume::Replay { .. })` to
///    [InputConsumer::extended].
///
///    An input adapter that supports fault tolerance may not skip steps; that
///    is, it must supply `Some(Resume::Replay { .. })` for every step.
#[derive(Clone, Debug)]
pub enum Resume {
    /// The input adapter does not support resuming after this step.
    Barrier,

    /// The input adapter can resume just after this step, but it can't replay
    /// the step exactly.
    Seek {
        /// Metadata needed for the controller to restart the input adapter from
        /// just after this input step.
        seek: JsonValue,
    },

    /// The input adapter can replay this step exactly, or resume just after the
    /// step.
    ///
    /// Input adapters can use `seek` and `replay` in different combinations:
    ///
    /// - Some kinds of input adapters, for example the ones for files, or for
    ///   Kafka, can reread the input data that they used before.  These will
    ///   ordinarily just use `seek`, filling it with a pointer just past the
    ///   end of the data to be read. (Ordinarily, it would already know where
    ///   the start is from the previous step, so the start pointer isn't
    ///   usually needed.)
    ///
    ///   These input adapters can just set `replay` to [RmpValue::Nil].
    ///
    /// - Other kinds of input connectors can't seek back and reread the input
    ///   data that they used before. The best example is the HTTP input
    ///   connector, because which can't ask whatever client connected before to
    ///   repeat the same exact data that it input before.  These input
    ///   connectors have to save all the input data for replay, by putting into
    ///   the `replay` field.
    ///
    ///   These input adapters can just set `seek` to [JsonValue::Null].
    ///
    ///   (In theory, any input connector could substitute data for metadata,
    ///   but if the data can simply be reread using the metadata, we usually
    ///   consider that better because it saves time and space saving all the
    ///   data when in most cases it will never be reread.)
    Replay {
        /// Metadata needed for the controller to restart the input adapter from
        /// just after this input step.
        seek: JsonValue,

        /// The data needed for the controller to replay exactly this input step
        /// using [InputReaderCommand::Replay].
        replay: RmpValue,

        /// Hash of the input records in this step, for verification on replay.
        ///
        /// The input adapter can compute this in any way convenient to it, as
        /// long as it does so the same way for reading data initially and on
        /// replay.  On replay, the controller checks that the replayed value
        /// matches the original one and fails the circuit if it differs.
        hash: u64,
    },
}

impl Resume {
    pub fn is_barrier(&self) -> bool {
        matches!(self, Self::Barrier)
    }

    /// Returns the `seek` value, if any, in this [Resume].
    pub fn seek(&self) -> Option<&JsonValue> {
        match self {
            Resume::Barrier => None,
            Resume::Seek { seek } | Resume::Replay { seek, .. } => Some(seek),
        }
    }

    /// Consumes this [Resume] and returns just the `seek` value, if any.
    pub fn into_seek(self) -> Option<JsonValue> {
        match self {
            Resume::Barrier => None,
            Resume::Seek { seek } | Resume::Replay { seek, .. } => Some(seek),
        }
    }

    /// Returns the maximum fault tolerance level that this [Resume] can
    /// support.
    pub fn fault_tolerance(&self) -> FtModel {
        match self {
            &Resume::Barrier | Resume::Seek { .. } => FtModel::AtLeastOnce,
            Resume::Replay { .. } => FtModel::ExactlyOnce,
        }
    }

    /// If `hash` is provided, returns `Resume::Replay` with its hash value and
    /// `seek`; otherwise, returns `Resume::Seek` with `seek`.
    ///
    /// This is convenient for endpoints that only need to use metadata to
    /// support journaling. [InputConsumer::hasher] can be a convenient way to
    /// get a hasher.
    pub fn new_metadata_only(seek: JsonValue, hash: Option<u64>) -> Self {
        match hash {
            Some(hash) => Self::Replay {
                seek,
                replay: RmpValue::Nil,
                hash,
            },
            None => Self::Seek { seek },
        }
    }

    /// If `hash` is provided, returns `Resume::Replay` with its hash value and
    /// whatever `replay` returns; otherwise, returns `Resume::Seek`.
    ///
    /// This is convenient for endpoints that support journaling by journaling
    /// all the data (and that don't need to journal any metadata).
    /// [InputConsumer::hasher] can be a convenient way to get a hasher.
    pub fn new_data_only<F>(replay: F, hash: Option<u64>) -> Self
    where
        F: FnOnce() -> RmpValue,
    {
        let seek = JsonValue::Null;
        match hash {
            Some(hash) => Self::Replay {
                seek,
                replay: replay(),
                hash,
            },
            None => Self::Seek { seek },
        }
    }
}

dyn_clone::clone_trait_object!(InputConsumer);

/// Helper function to parse resume info passed to [`InputConsumer::extended`].
pub fn parse_resume_info<M>(metadata: &JsonValue) -> AnyResult<M>
where
    M: DeserializeOwned,
{
    serde_json_path_to_error::from_value::<M>(metadata.clone())
            .map_err(|e| anyhow::anyhow!("unable to parse checkpointed connector state (checkpointed state: {metadata}; parse error: {e})"))
}

/// The key, in an object of resume info, that lists the features that a
/// reader of the resume info must support (see
/// [InputEndpoint::resume_features]).
pub const REQUIRED_FEATURES_KEY: &str = "required_features";

/// Records in `resume_info`, which must be a JSON object, that resuming from
/// it requires each of `features` (see [InputEndpoint::resume_features]).
///
/// # Panics
///
/// If `resume_info` is not an object.
pub fn require_resume_features(resume_info: &mut JsonValue, features: &[&str]) {
    let object = resume_info
        .as_object_mut()
        .expect("resume info with required features must be a JSON object");
    let required = object
        .entry(REQUIRED_FEATURES_KEY)
        .or_insert_with(|| JsonValue::Array(Vec::new()))
        .as_array_mut()
        .expect("required features must be an array");
    for feature in features {
        if !required.iter().any(|f| f == feature) {
            required.push(JsonValue::from(*feature));
        }
    }
}

/// Checks that each feature that `resume_info` requires (see
/// [require_resume_features]) is in `known`, and returns `resume_info` without
/// the list.
///
/// Returns an error if `resume_info` requires a feature that is not in
/// `known`, or if the list is not an array of strings.
pub fn take_resume_features(
    resume_info: Option<JsonValue>,
    known: &[&str],
) -> AnyResult<Option<JsonValue>> {
    let Some(mut resume_info) = resume_info else {
        return Ok(None);
    };
    let Some(required) = resume_info
        .as_object_mut()
        .and_then(|object| object.remove(REQUIRED_FEATURES_KEY))
    else {
        return Ok(Some(resume_info));
    };
    let required = required
        .as_array()
        .and_then(|required| required.iter().map(JsonValue::as_str).collect::<Option<Vec<_>>>())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "the checkpointed connector state has an invalid '{REQUIRED_FEATURES_KEY}': {required}"
            )
        })?;
    let unknown = required
        .into_iter()
        .filter(|feature| !known.contains(feature))
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        anyhow::bail!(
            "the checkpointed connector state requires {}, which this version of Feldera does not support.  A newer version of Feldera wrote the checkpoint.  Resume the pipeline with that version, or a later one.",
            unknown
                .iter()
                .map(|feature| format!("'{feature}'"))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    Ok(Some(resume_info))
}

/// What an output endpoint had put on the transport at a particular moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TransmittedTotals {
    /// The records.
    pub records: u64,
    /// The bytes.
    pub bytes: u64,
}

/// The controller side of an output endpoint.
///
/// [`OutputEndpoint::connect`] hands the endpoint one of these. The endpoint
/// keeps it and calls it from any thread, for example from a delivery callback
/// that the transport library runs on its own thread, to report what happens
/// outside the [`OutputEndpoint`] methods. This is the output counterpart of
/// the reporting methods of [`InputConsumer`].
pub trait OutputEndpointCallbacks: Send + Sync {
    /// Reports an asynchronous error, i.e., an error that happens outside the
    /// context of the [`OutputEndpoint::push_buffer`] method. For instance, a
    /// reliable message bus like Kafka may notify the endpoint about a failure
    /// to deliver a previously sent message via an async callback.
    ///
    /// - With `fatal`, the endpoint stopped and will not send any more data.
    ///   The endpoint must stop after it reports a fatal error: the controller
    ///   only records the error.
    /// - Without `fatal`, the endpoint could not send some data and lost it,
    ///   and it continues.
    ///
    /// A problem that the endpoint retries with no data loss is not an
    /// error: report it with [`Self::update_connector_health`].
    ///
    /// The optional `tag` groups errors of one kind, e.g., for rate limiting.
    fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>);

    /// Reports an endpoint diagnostic through [`Self::error`] by default.
    fn report_diagnostic(
        &self,
        fatal: bool,
        diagnostic: ConnectorDiagnostic,
        tag: Option<&'static str>,
    ) {
        self.error(fatal, AnyError::new(diagnostic), tag)
    }

    /// Updates the health status of the connector.
    ///
    /// An endpoint that retries an operation for a long time, such as a sink
    /// that waits for a broker to come back, reports itself unhealthy while it
    /// waits and healthy again once it succeeds. The status is visible in the
    /// pipeline statistics.
    ///
    /// Unhealthy means no data loss.  Data loss is an error, not a health
    /// status: report it with [`Self::error`].
    fn update_connector_health(&self, health: ConnectorHealth);

    /// Registers connector-specific metrics for Prometheus export.
    ///
    /// An endpoint may call this once to provide an [`Arc<dyn ConnectorMetrics>`]
    /// whose [`ConnectorMetrics::metrics`] will be polled on every scrape.
    fn set_custom_metrics(&self, metrics: Arc<dyn ConnectorMetrics>);

    /// Returns the last transaction that the pipeline replays from its
    /// fault-tolerance journal, or `None` if it replays no transaction.
    ///
    /// The answer is final before the first [`OutputEndpoint::batch_start`].
    /// A fault-tolerant endpoint that cannot find which transactions it
    /// already wrote uses it to tell whether a replay could write output
    /// twice.
    fn last_replay_transaction(&self) -> Option<u64> {
        None
    }

    /// Reports output that reached the transport outside the controller's
    /// encoder, as from a connector that runs in a process of its own.
    ///
    /// The controller counts what its encoder pushes to an endpoint by itself,
    /// so an endpoint that the encoder feeds does not call this. The default
    /// does nothing.
    ///
    /// # Arguments
    ///
    /// * `num_bytes` - The bytes that reached the transport.
    /// * `num_records` - The records that reached the transport.
    fn transmitted(&self, num_bytes: usize, num_records: usize) {
        let _ = (num_bytes, num_records);
    }

    /// Returns what the endpoint has transmitted, as the controller's
    /// statistics count it: what its encoder pushed, and what
    /// [`Self::transmitted`] reported.
    ///
    /// An engine that keeps where a connector's output got to can keep these
    /// totals with it, so that the statistics lose nothing after a restart.
    /// The default returns `None`.
    ///
    /// # Returns
    ///
    /// The counts, or `None` if they are not known, as for an endpoint that
    /// the controller has removed.
    fn total_transmitted(&self) -> Option<TransmittedTotals> {
        None
    }
}

/// Command handler API exposed by connectors.
///
/// Connectors can support arbitrary connector-specific commands that can be
/// invoked via the `/command` endpoint. These commands take and return arbitrary
/// JSON values.
///
/// This API is not part of trait `Output[Input]Endpoint` because it can be invoked
/// from any thread, and requires `Send + Sync`, while the `OutputEndpoint` API is
/// not `Sync` and is meant to be called from the controller thread only.
///
/// The idea is that connectors that support custom commands create separate command
/// handler objects that implement this trait and are returned by
/// `OutputEndpoint::command_handler`.
pub trait CommandHandler: Send + Sync {
    /// Handle a command specified by the JSON objest.
    ///
    /// Fails if the connector does not support the command, the command is invalid,
    /// or command execution fails.
    fn command(&self, command: serde_json::Value) -> AnyResult<serde_json::Value>;
}

/// Distinguishes a full-materialized-view snapshot from an incremental delta
/// when pushed to an output connector.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum OutputBatchType {
    Delta,
    Snapshot,
}

/// A configured output transport endpoint.
///
/// Output endpoints come in two flavors:
///
/// * A [fault-tolerant](crate#fault-tolerance) endpoint accepts output that has
///   been divided into numbered steps.  If it is given output associated with a
///   step number that has already been output, then it discards the duplicate.
///   It must also keep data written to the output transport from becoming
///   visible to downstream readers until `batch_end` is called.  (This works
///   for output to Kafka, which supports transactional output.  If it is
///   difficult for some future fault-tolerant output endpoint, then the API
///   could be adjusted to support writing output only after it can become
///   immediately visible.)
///
/// * A non-fault-tolerant endpoint does not have a concept of steps and ignores
///   them.
///
/// # A batch ends when its destination holds it
///
/// The controller counts a batch as sent when [`OutputEndpoint::batch_end`]
/// has returned, and after it [`OutputEndpoint::steps_processed`] for a batch
/// that completes steps: the pipeline's progress moves, and a checkpoint can
/// cover the batch.  So an endpoint must not return from `batch_end` while a
/// part of the batch is still on its way.  An endpoint keeps this rule in one
/// of two ways.  Each `push_buffer` or `push_key` returns once the
/// destination has what it was given, as in the file, NATS, and S2
/// endpoints.  Or `batch_end` waits for everything that the batch sent: the
/// Kafka endpoints wait there for their acknowledgements or commit their
/// transaction, and the Redis, Delta, DynamoDB, and Postgres endpoints have
/// committed the batch when it returns.  Two endpoints differ.  A part of a
/// distributed Delta connector commits through its leader, in
/// `steps_processed`.  The destination of the HTTP endpoint is a client that
/// reads at its own pace, so the endpoint waits for the client only when the
/// client asked for backpressure.
///
/// An endpoint that cannot get a part of the batch to its destination returns
/// an error, or reports one through [`OutputEndpointCallbacks::error`].  The
/// controller reports the error, and does not send the batch again.
///
/// # Every wait must end when the pipeline goes down
///
/// Every method here runs on the controller's output thread for the endpoint.
/// That thread is an auxiliary thread of the DBSP runtime, and tearing the
/// pipeline down joins it.  So an unbounded wait in any of them - a retry loop,
/// a full queue, an acknowledgement from a client, a lock held by something
/// else - hangs the teardown, and the teardown can be the very thing that would
/// have released the wait.
///
/// An endpoint that waits on anything outside the pipeline therefore takes a
/// `CancellationToken` from `ControllerInner::shutdown_token`, and either polls
/// it between attempts or awaits it alongside the operation with
/// `CancellationToken::run_until_cancelled`.  The Delta, Kafka, DynamoDB and
/// HTTP sinks are worked examples.  `Encoder` implementations inherit the rule,
/// since they run on the same thread.
///
/// A bounded wait is not an exception worth making: "bounded" here has to mean
/// short enough to sit inside a shutdown, and a retry budget measured in
/// minutes does not.
///
/// # Initialization must not wait for another host
///
/// In a multihost pipeline, an endpoint must not wait for another host while
/// it is created or connected.  The coordinator can hold the other hosts back
/// until this host has initialized, so such a wait can last until it gives up.
/// An endpoint that needs another host, such as a part of a distributed
/// connector that needs its leader, waits for it in a step instead: the
/// pipeline runs its first step only after the coordinator has activated every
/// host.
pub trait OutputEndpoint: Send {
    fn command_handler(&self) -> Option<Arc<dyn CommandHandler>> {
        None
    }

    /// Finishes establishing the connection to the output endpoint.
    ///
    /// `callbacks` is the endpoint's channel back to the controller. If the
    /// endpoint encounters an error that it cannot handle during output, now or
    /// later, it must forward it through [`OutputEndpointCallbacks::error`].
    /// The endpoint may also report its health and register its metrics
    /// through the other methods, at connect time or later.
    fn connect(&mut self, callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()>;

    /// Maximum buffer size that this transport can transmit.
    /// The encoder should not generate buffers exceeding this size.
    fn max_buffer_size_bytes(&self) -> usize;

    /// Notifies the output endpoint that data subsequently written by
    /// `push_buffer` belong to the given `step`.
    ///
    /// A [fault-tolerant](crate#fault-tolerance) endpoint has additional
    /// requirements:
    ///
    /// 1. If data for the given step has been written before, the endpoint
    ///    should discard it.
    ///
    /// 2. The output batch must not be made visible to downstream readers
    ///    before the next call to `batch_end`.
    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) -> AnyResult<()> {
        Ok(())
    }

    fn push_buffer(&mut self, buffer: &[u8]) -> AnyResult<()>;

    /// Output a message consisting of a key/value pair, with optional headers.
    ///
    /// This API is implemented by Kafka and other transports that transmit
    /// messages consisting of key and value fields and is invoked by
    /// Kafka-specific data formats that rely on this message structure,
    /// e.g., Debezium. If a given transport does not implement this API, it
    /// should return an error.
    ///
    /// `headers` contains a list of key/optional_value pairs to be appended
    /// to Kafka message headers.
    fn push_key(
        &mut self,
        key: Option<&[u8]>,
        val: Option<&[u8]>,
        headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()>;

    /// Notifies the output endpoint that output for the current step is
    /// complete.
    ///
    /// Returns once the destination holds the batch, or with an error; see
    /// the rule on [`OutputEndpoint`].
    ///
    /// A fault-tolerant output endpoint may now make the output batch visible
    /// to readers.
    fn batch_end(&mut self) -> AnyResult<()> {
        Ok(())
    }

    /// Notifies the output endpoint that it has received the output of the
    /// first `count` steps of the pipeline, which the output thread reports
    /// before it counts those steps as processed.  The output thread does not
    /// call it if the pipeline stopped while the endpoint sent that output.
    fn steps_processed(&mut self, _count: Step) {}

    /// Whether this endpoint is [fault tolerant](crate#fault-tolerance).
    fn is_fault_tolerant(&self) -> bool;

    /// Returns the approximate amount of memory used by the connector's
    /// underlying implementation.  For the Kafka connectors, for example, this
    /// is the amount of memory used by librdkafka.  Not all connectors use a
    /// substantial amount of memory, so the default implementation returns 0.
    fn memory(&self) -> usize {
        0
    }
}

/// An [UnboundedReceiver] wrapper for [InputReaderCommand] for fault-tolerant connectors.
///
/// A fault-tolerant connector wants to receive, in order:
///
/// - Zero or more [InputReaderCommand::Replay]s.
///
/// - Zero or more other commands.
///
/// This helps with that.
// This is used by Kafka and Nexmark but both of those are optional.
pub struct InputCommandReceiver<M, D> {
    receiver: UnboundedReceiver<InputReaderCommand>,
    /// Commands given back with [Self::put_back], read before the receiver.
    buffer: VecDeque<InputReaderCommand>,
    _phantom: PhantomData<(M, D)>,
}

/// Error type returned by some [InputCommandReceiver] methods.
///
/// We could just use `anyhow` and that would probably be just as good though.
#[derive(Debug)]
pub enum InputCommandReceiverError {
    Disconnected,
    JsonDecodeError(serde_json_path_to_error::Error),
    RmpDecodeError(RmpDecodeError),
}

impl std::error::Error for InputCommandReceiverError {}

impl Display for InputCommandReceiverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InputCommandReceiverError::Disconnected => write!(f, "sender disconnected"),
            InputCommandReceiverError::RmpDecodeError(e) => e.fmt(f),
            InputCommandReceiverError::JsonDecodeError(e) => e.fmt(f),
        }
    }
}

impl From<RmpDecodeError> for InputCommandReceiverError {
    fn from(value: RmpDecodeError) -> Self {
        Self::RmpDecodeError(value)
    }
}

impl From<serde_json_path_to_error::Error> for InputCommandReceiverError {
    fn from(value: serde_json_path_to_error::Error) -> Self {
        Self::JsonDecodeError(value)
    }
}

// This is used by Kafka and Nexmark but both of those are optional.
impl<M, D> InputCommandReceiver<M, D> {
    pub fn new(receiver: UnboundedReceiver<InputReaderCommand>) -> Self {
        Self {
            receiver,
            buffer: VecDeque::new(),
            _phantom: PhantomData,
        }
    }

    #[doc(hidden)]
    pub fn blocking_recv_replay(&mut self) -> Result<Option<(M, D)>, InputCommandReceiverError>
    where
        M: for<'a> Deserialize<'a>,
        D: for<'a> Deserialize<'a>,
    {
        let command = self.blocking_recv()?;
        self.take_replay(command)
    }

    #[doc(hidden)]
    pub async fn recv_replay(&mut self) -> Result<Option<(M, D)>, InputCommandReceiverError>
    where
        M: for<'a> Deserialize<'a>,
        D: for<'a> Deserialize<'a>,
    {
        let command = self.recv().await?;
        self.take_replay(command)
    }

    fn take_replay(
        &mut self,
        command: InputReaderCommand,
    ) -> Result<Option<(M, D)>, InputCommandReceiverError>
    where
        M: for<'a> Deserialize<'a>,
        D: for<'a> Deserialize<'a>,
    {
        match command {
            InputReaderCommand::Replay { metadata, data } => Ok(Some((
                serde_json_path_to_error::from_value::<M>(metadata)?,
                rmpv::ext::from_value::<D>(data)?,
            ))),
            other => {
                self.put_back(other);
                Ok(None)
            }
        }
    }

    #[doc(hidden)]
    pub async fn recv(&mut self) -> Result<InputReaderCommand, InputCommandReceiverError> {
        match self.buffer.pop_front() {
            Some(value) => Ok(value),
            None => self
                .receiver
                .recv()
                .await
                .ok_or(InputCommandReceiverError::Disconnected),
        }
    }

    #[doc(hidden)]
    pub fn blocking_recv(&mut self) -> Result<InputReaderCommand, InputCommandReceiverError> {
        match self.buffer.pop_front() {
            Some(value) => Ok(value),
            None => self
                .receiver
                .blocking_recv()
                .ok_or(InputCommandReceiverError::Disconnected),
        }
    }

    #[doc(hidden)]
    pub fn try_recv(&mut self) -> Result<Option<InputReaderCommand>, InputCommandReceiverError> {
        if let Some(command) = self.buffer.pop_front() {
            Ok(Some(command))
        } else {
            match self.receiver.try_recv() {
                Ok(command) => Ok(Some(command)),
                Err(TryRecvError::Empty) => Ok(None),
                Err(TryRecvError::Disconnected) => Err(InputCommandReceiverError::Disconnected),
            }
        }
    }

    /// Returns `value` to the front of the command stream. To return several
    /// commands in their original order, put them back last one first.
    #[doc(hidden)]
    pub fn put_back(&mut self, value: InputReaderCommand) {
        self.buffer.push_front(value);
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use tokio::sync::mpsc::unbounded_channel;

    /// Output diagnostics forward the message, fatal flag, and tag to the error callback.
    #[test]
    fn output_diagnostic_forwards_message_fatal_and_tag() {
        #[derive(Default)]
        struct Callbacks(Mutex<Vec<(String, bool, Option<&'static str>)>>);

        impl OutputEndpointCallbacks for Callbacks {
            fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>) {
                self.0.lock().unwrap().push((error.to_string(), fatal, tag));
            }

            fn update_connector_health(&self, _health: ConnectorHealth) {}
            fn set_custom_metrics(&self, _metrics: Arc<dyn ConnectorMetrics>) {}
        }

        let callbacks = Callbacks::default();
        callbacks.report_diagnostic(
            true,
            ConnectorDiagnostic::fixed("write failed"),
            Some("write"),
        );
        callbacks.report_diagnostic(false, ConnectorDiagnostic::fixed("retrying"), None);
        assert_eq!(
            *callbacks.0.lock().unwrap(),
            [
                ("write failed".to_string(), true, Some("write")),
                ("retrying".to_string(), false, None)
            ]
        );
    }

    /// Resume info keeps its required features through a round trip, and
    /// passes the check only if every one of them is known.
    #[test]
    fn resume_features() {
        let mut info = serde_json::json!({"cursor": 3});
        require_resume_features(&mut info, &["a"]);
        require_resume_features(&mut info, &["a", "b"]);
        assert_eq!(
            info,
            serde_json::json!({"cursor": 3, "required_features": ["a", "b"]})
        );

        let plain = serde_json::json!({"cursor": 3});
        assert_eq!(
            take_resume_features(Some(info.clone()), &["b", "a", "c"]).unwrap(),
            Some(plain.clone())
        );
        let error = take_resume_features(Some(info), &["a"]).unwrap_err();
        assert!(error.to_string().contains("'b'"), "{error}");
        assert!(!error.to_string().contains("'a'"), "{error}");

        // Resume info without the list, including resume info that is not an
        // object, passes unchanged.
        for info in [plain, serde_json::json!(7), serde_json::Value::Null] {
            assert_eq!(
                take_resume_features(Some(info.clone()), &[]).unwrap(),
                Some(info)
            );
        }
        assert_eq!(take_resume_features(None, &[]).unwrap(), None);

        // A list that is not an array of strings is an error.
        for required in [serde_json::json!("a"), serde_json::json!([1])] {
            let info = serde_json::json!({"required_features": required});
            assert!(take_resume_features(Some(info), &["a"]).is_err());
        }
    }

    /// A fault-tolerant reader must not abandon an acknowledged replay step
    /// just because a control command arrives while the replay is in progress
    /// (see the `InputReaderCommand::Replay` docs: "The input reader doesn't
    /// have to process other commands while it does the replay."). The command
    /// receiver's single-slot buffer is what lets a reader park a control
    /// command and keep retrying the in-flight replay until it completes.
    ///
    /// This test drives the exact command interleaving the NATS input hit:
    /// a Replay, then a Pause arriving mid-replay. The Pause must stay
    /// buffered behind the replay (try_recv/put_back), never interrupt it, and
    /// only surface after the replay completes.
    #[test]
    fn control_command_does_not_interrupt_inflight_replay() {
        let (sender, receiver) = unbounded_channel();
        let mut commands = InputCommandReceiver::<serde_json::Value, rmpv::Value>::new(receiver);

        // A replay step, then a control command arriving while it is in flight.
        sender
            .send(InputReaderCommand::Replay {
                metadata: serde_json::json!({}),
                data: rmpv::Value::Nil,
            })
            .unwrap();
        sender.send(InputReaderCommand::Pause).unwrap();

        // The reader is mid-replay and polls for a *control* command without
        // consuming the replay. It must see the Replay first (FIFO), buffer it
        // back, and not yet observe the Pause.
        let first = commands.try_recv().unwrap().expect("a command is queued");
        assert!(matches!(first, InputReaderCommand::Replay { .. }));
        commands.put_back(first);

        // Polling again returns the buffered Replay, not the Pause — the
        // control command stays behind the in-flight replay.
        let again = commands.try_recv().unwrap().expect("buffered command");
        assert!(matches!(again, InputReaderCommand::Replay { .. }));
        commands.put_back(again);

        // Once the replay completes, the buffered command is drained and the
        // Pause is finally delivered.
        let replay = commands.try_recv().unwrap().unwrap();
        assert!(matches!(replay, InputReaderCommand::Replay { .. }));
        let pause = commands.try_recv().unwrap().unwrap();
        assert!(matches!(pause, InputReaderCommand::Pause));
    }
}

/// Tests that a connector's records land inside the transaction that it
/// requests, when the pipeline opens and closes transactions later than the
/// connector asks, as a multihost pipeline does.
#[cfg(test)]
mod transaction_boundary_tests {
    use std::hash::Hasher;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use anyhow::Error as AnyError;
    use feldera_types::adapter_stats::ConnectorHealth;
    use feldera_types::config::FtModel;
    use feldera_types::coordination::Completion;

    use feldera_types::transaction::TransactionId;

    use super::{InputConsumer, InputQueue, InputQueueEntry, Resume, Watermark};
    use crate::format::{BufferSize, InputBuffer, ParseError};
    use jiff::Timestamp;

    /// What the pipeline does with the connector's requests.
    #[derive(Default)]
    struct PipelineState {
        /// The transaction that the pipeline has open, if any.  Only the test
        /// changes this, as the coordinator would, after the connector asks.
        open: Option<TransactionId>,

        /// True if the pipeline acts on the connector's requests at once, as a
        /// single-host pipeline does.
        immediate: bool,

        /// Each record that the connector flushed, with whether a
        /// transaction was open when it did.
        flushed: Vec<(u32, bool)>,

        /// Non-fatal errors that the connector reported.
        errors: Vec<String>,

        /// Fatal errors that the connector reported.
        fatal_errors: Vec<String>,

        last_error_tag: Option<&'static str>,

        /// The number of requests that every host makes.
        on_all_hosts: usize,

        /// The number of requests to start a transaction.
        starts: usize,

        /// The number of requests to commit a transaction.
        commits: usize,

        /// True if the pipeline resumed a transaction that the connector had started.
        resumed: bool,

        /// True if the pipeline refuses a transaction that the connector
        /// starts with [InputConsumer::try_start_transaction].
        refuses_start: bool,
    }

    /// A consumer that, like a host of a multihost pipeline, only records the
    /// connector's transaction requests.
    #[derive(Clone, Default)]
    struct Pipeline(Arc<Mutex<PipelineState>>);

    impl Pipeline {
        fn set_open(&self, open: Option<TransactionId>) {
            self.0.lock().unwrap().open = open;
        }

        /// Returns the records flushed so far, and forgets them.
        fn take_flushed(&self) -> Vec<(u32, bool)> {
            std::mem::take(&mut self.0.lock().unwrap().flushed)
        }

        fn starts(&self) -> usize {
            self.0.lock().unwrap().starts
        }

        fn commits(&self) -> usize {
            self.0.lock().unwrap().commits
        }
    }

    impl InputConsumer for Pipeline {
        fn max_batch_size(&self) -> usize {
            usize::MAX
        }
        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            None
        }
        fn parse_errors(&self, _errors: Vec<ParseError>) {}
        fn buffered(&self, _amt: BufferSize) {}
        fn replayed(&self, _amt: BufferSize, _hash: u64) {}
        fn extended(&self, _amt: BufferSize, _resume: Option<Resume>, _watermarks: Vec<Watermark>) {
        }
        fn eoi(&self) {}
        fn request_step(&self) {}
        fn start_transaction(&self, _label: Option<&str>) {
            let mut state = self.0.lock().unwrap();
            state.starts += 1;
            if state.immediate {
                state.open = Some(1);
            }
        }
        fn start_transaction_on_all_hosts(&self, label: Option<&str>) {
            self.0.lock().unwrap().on_all_hosts += 1;
            self.start_transaction(label);
        }
        fn try_start_transaction(
            &self,
            label: Option<&str>,
            on_all_hosts: bool,
        ) -> anyhow::Result<()> {
            if self.0.lock().unwrap().refuses_start {
                anyhow::bail!("the pipeline refuses the transaction");
            }
            if on_all_hosts {
                self.start_transaction_on_all_hosts(label);
            } else {
                self.start_transaction(label);
            }
            Ok(())
        }
        fn resume_transaction(&self, label: Option<&str>) -> bool {
            let resumed = self.0.lock().unwrap().resumed;
            if resumed {
                self.start_transaction(label);
            }
            resumed
        }
        fn commit_transaction(&self) {
            let mut state = self.0.lock().unwrap();
            state.commits += 1;
            if state.immediate {
                state.open = None;
            }
        }
        fn open_transaction(&self) -> Option<Option<TransactionId>> {
            let state = self.0.lock().unwrap();
            (!state.immediate).then_some(state.open)
        }
        fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
            None
        }
        fn error(&self, fatal: bool, error: AnyError, tag: Option<&'static str>) {
            let mut state = self.0.lock().unwrap();
            state.last_error_tag = tag;
            let errors = if fatal {
                &mut state.fatal_errors
            } else {
                &mut state.errors
            };
            errors.push(error.to_string());
        }
        fn update_connector_health(&self, _health: ConnectorHealth) {}
    }

    #[test]
    fn report_diagnostic_forwards_message_fatal_and_tag() {
        let consumer = Pipeline::default();
        let diagnostic = crate::diagnostic::ConnectorDiagnostic::fixed("read failed");
        consumer.report_diagnostic(true, diagnostic.clone(), Some("read"));
        {
            let state = consumer.0.lock().unwrap();
            assert_eq!(state.fatal_errors, [diagnostic.message()]);
            assert_eq!(state.last_error_tag, Some("read"));
        }
        consumer.report_diagnostic(false, diagnostic.clone(), None);
        let state = consumer.0.lock().unwrap();
        assert_eq!(state.errors, [diagnostic.message()]);
        assert_eq!(state.last_error_tag, None);
    }

    /// Records with consecutive IDs.
    struct Records {
        ids: Vec<u32>,
        pipeline: Pipeline,
    }

    impl InputBuffer for Records {
        fn flush(&mut self) -> anyhow::Result<()> {
            let mut state = self.pipeline.0.lock().unwrap();
            let open = state.open.is_some();
            state
                .flushed
                .extend(self.ids.drain(..).map(|id| (id, open)));
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.ids.len(),
                bytes: self.ids.len(),
            }
        }
        fn hash(&self, _hasher: &mut dyn Hasher) {}
        fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
            let n = n.min(self.ids.len());
            (n > 0).then(|| {
                Box::new(Records {
                    ids: self.ids.drain(..n).collect(),
                    pipeline: self.pipeline.clone(),
                }) as Box<dyn InputBuffer>
            })
        }
    }

    /// A queue entry with records `ids`.
    fn records(pipeline: &Pipeline, ids: &[u32]) -> InputQueueEntry<(), Box<dyn InputBuffer>> {
        InputQueueEntry::new_with_aux(Timestamp::now(), ()).with_buffer(Some(Box::new(Records {
            ids: ids.to_vec(),
            pipeline: pipeline.clone(),
        })
            as Box<dyn InputBuffer>))
    }

    /// Records that the circuit refuses to take.
    struct Refused(usize);

    impl InputBuffer for Refused {
        fn flush(&mut self) -> anyhow::Result<()> {
            anyhow::bail!("the circuit refused {} records", self.0)
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.0,
                bytes: self.0,
            }
        }
        fn hash(&self, _hasher: &mut dyn Hasher) {}
        fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
            let n = n.min(self.0);
            self.0 -= n;
            (n > 0).then(|| Box::new(Refused(n)) as Box<dyn InputBuffer>)
        }
    }

    /// A queue entry with `n` records that the circuit refuses.
    fn refused(n: usize) -> InputQueueEntry<(), Box<dyn InputBuffer>> {
        InputQueueEntry::new_with_aux(Timestamp::now(), ())
            .with_buffer(Some(Box::new(Refused(n)) as Box<dyn InputBuffer>))
    }

    /// A queue entry with no records.
    fn marker() -> InputQueueEntry<(), Box<dyn InputBuffer>> {
        InputQueueEntry::new_with_aux(Timestamp::now(), ())
    }

    /// The two ways that a connector flushes its queue.
    #[derive(Clone, Copy, Debug)]
    enum Flush {
        WithAux,
        Queue,
    }

    impl Flush {
        fn flush(self, queue: &InputQueue) {
            match self {
                Flush::WithAux => {
                    queue.flush_with_aux();
                }
                Flush::Queue => queue.queue(),
            }
        }
    }

    const FLUSHES: [Flush; 2] = [Flush::WithAux, Flush::Queue];

    /// `check_flush` passes a successful flush and reports a failed one as fatal.
    #[test]
    fn check_flush_reports_a_failure_as_fatal() {
        let pipeline = Pipeline::default();
        assert!(pipeline.check_flush(Ok(())));
        assert!(!pipeline.check_flush(Err(anyhow::anyhow!("the circuit is gone"))));
        let state = pipeline.0.lock().unwrap();
        assert_eq!(state.fatal_errors, ["the circuit is gone"]);
        assert!(state.errors.is_empty());
    }

    /// A failed flush is a fatal error, and the queue flushes nothing after it.
    #[test]
    fn a_failed_flush_is_fatal_and_stops_the_queue() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(records(&pipeline, &[1]), Vec::new());
            queue.push_entry(refused(2), Vec::new());
            queue.push_entry(records(&pipeline, &[3]), Vec::new());

            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, false)], "{flush:?}");
            assert_eq!(
                pipeline.0.lock().unwrap().fatal_errors,
                ["the circuit refused 2 records"],
                "{flush:?}"
            );
            assert_eq!(queue.len(), 1, "{flush:?}");
        }
    }

    /// A connector that continues its transaction after a restart, in a
    /// pipeline that resumed the transaction, is its initiator at once: a
    /// second continuation and a start entry do nothing, and a later commit
    /// entry commits the transaction.
    #[test]
    fn a_continued_transaction_commits_with_a_later_entry() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.0.lock().unwrap().immediate = true;
            pipeline.0.lock().unwrap().resumed = true;
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            assert!(queue.resume_transaction(Some("window")), "{flush:?}");
            assert!(!queue.resume_transaction(Some("window")), "{flush:?}");
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction(Some(Some("window".into()))),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());

            flush.flush(&queue);
            assert_eq!(pipeline.starts(), 1, "{flush:?}");
            assert_eq!(pipeline.commits(), 1, "{flush:?}");
            assert_eq!(pipeline.take_flushed(), [(1, true)], "{flush:?}");
        }
    }

    /// A connector that starts its transaction outside of a flush is its
    /// initiator at once: a second start and a start entry do nothing, and a
    /// later commit entry commits the transaction.
    #[test]
    fn a_transaction_started_at_once_commits_with_a_later_entry() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.0.lock().unwrap().immediate = true;
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.try_start_transaction(Some("window"), false).unwrap();
            assert_eq!(pipeline.starts(), 1, "{flush:?}");
            assert!(
                queue.try_start_transaction(Some("window"), false).is_err(),
                "{flush:?}"
            );
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction(Some(Some("window".into()))),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());

            flush.flush(&queue);
            assert_eq!(pipeline.starts(), 1, "{flush:?}");
            assert_eq!(pipeline.commits(), 1, "{flush:?}");
            assert_eq!(pipeline.take_flushed(), [(1, true)], "{flush:?}");

            // The connector can start the next transaction.
            queue.try_start_transaction(Some("next"), false).unwrap();
            assert_eq!(pipeline.starts(), 2, "{flush:?}");
        }
    }

    /// A transaction that the pipeline refuses leaves the connector without
    /// one: its next start entry starts a transaction as usual.
    #[test]
    fn a_refused_transaction_changes_nothing() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.0.lock().unwrap().immediate = true;
            pipeline.0.lock().unwrap().refuses_start = true;
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            let error = queue
                .try_start_transaction(Some("window"), false)
                .unwrap_err();
            assert!(error.to_string().contains("refuses"), "{flush:?}: {error}");
            assert_eq!(pipeline.starts(), 0, "{flush:?}");

            queue.push_entry(records(&pipeline, &[1]), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, false)], "{flush:?}");

            queue.push_entry(
                records(&pipeline, &[2]).with_start_transaction(Some(Some("window".into()))),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.starts(), 1, "{flush:?}");
            assert_eq!(pipeline.commits(), 1, "{flush:?}");
            assert_eq!(pipeline.take_flushed(), [(2, true)], "{flush:?}");
        }
    }

    /// Records after a transaction that the connector started at once wait
    /// until the pipeline has opened the transaction, and the request can
    /// name every host.
    #[test]
    fn records_wait_for_a_transaction_started_at_once() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.try_start_transaction(Some("window"), true).unwrap();
            assert_eq!(pipeline.0.lock().unwrap().on_all_hosts, 1, "{flush:?}");
            queue.push_entry(records(&pipeline, &[1, 2]), Vec::new());

            // The pipeline has not opened the transaction yet.
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [], "{flush:?}");

            pipeline.set_open(Some(1));
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true), (2, true)], "{flush:?}");
        }
    }

    /// A pipeline that resumed no transaction of the connector continues
    /// none: the connector's request does nothing, and its next start entry
    /// starts a transaction as usual.
    #[test]
    fn a_pipeline_that_resumed_no_transaction_continues_none() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.0.lock().unwrap().immediate = true;
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            assert!(!queue.resume_transaction(Some("window")), "{flush:?}");
            assert_eq!(pipeline.starts(), 0, "{flush:?}");

            queue.push_entry(records(&pipeline, &[1]), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, false)], "{flush:?}");

            queue.push_entry(
                records(&pipeline, &[2]).with_start_transaction(Some(Some("window".into()))),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.starts(), 1, "{flush:?}");
            assert_eq!(pipeline.commits(), 1, "{flush:?}");
            assert_eq!(pipeline.take_flushed(), [(2, true)], "{flush:?}");
        }
    }

    /// Records after a request to start a transaction wait until the
    /// transaction is open.
    #[test]
    fn records_wait_for_the_transaction_to_open() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(marker().with_start_transaction(Some(None)), Vec::new());
            queue.push_entry(records(&pipeline, &[1, 2]), Vec::new());

            // The pipeline has not opened the transaction yet.
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [], "{flush:?}");

            pipeline.set_open(Some(1));
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true), (2, true)], "{flush:?}");
        }
    }

    /// Records after a request to commit a transaction wait until the
    /// transaction is closed.
    #[test]
    fn records_wait_for_the_transaction_to_close() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.set_open(Some(1));
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction(Some(None)),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            queue.push_entry(records(&pipeline, &[2]), Vec::new());

            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true)], "{flush:?}");

            // The pipeline has not committed the transaction yet.
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [], "{flush:?}");

            pipeline.set_open(None);
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(2, false)], "{flush:?}");
        }
    }

    /// A transaction that opens right after the connector's commit is a
    /// different transaction, so the connector's next records may land in it.
    #[test]
    fn records_may_land_in_the_next_transaction() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.set_open(Some(1));
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction(Some(None)),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            queue.push_entry(records(&pipeline, &[2]), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true)], "{flush:?}");

            pipeline.set_open(Some(2));
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(2, true)], "{flush:?}");
        }
    }

    /// A connector that commits a transaction and then starts another, while
    /// the pipeline keeps the first one open for other participants, does not
    /// request the second one until the first one closes.  A coordinator
    /// ignores a request from a connector that already joined and committed
    /// the open transaction, so that the transaction can commit.
    #[test]
    fn next_request_waits_for_the_transaction_to_close() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.set_open(Some(1));
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            for id in [1, 2] {
                queue.push_entry(
                    records(&pipeline, &[id]).with_start_transaction(Some(None)),
                    Vec::new(),
                );
                queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            }

            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true)], "{flush:?}");
            assert_eq!(pipeline.starts(), 1, "{flush:?}");

            // Another participant keeps the transaction open.
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [], "{flush:?}");
            assert_eq!(pipeline.starts(), 1, "{flush:?}");

            // Once it closes, the connector requests the next transaction and
            // waits for it to open.
            pipeline.set_open(None);
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [], "{flush:?}");
            assert_eq!(pipeline.starts(), 2, "{flush:?}");

            pipeline.set_open(Some(2));
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(2, true)], "{flush:?}");
        }
    }

    /// A request that every host makes reaches the consumer as one.
    #[test]
    fn requests_on_all_hosts_are_marked() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.set_open(Some(1));
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction_on_all_hosts(None),
                Vec::new(),
            );
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            queue.push_entry(
                records(&pipeline, &[2]).with_start_transaction(None),
                Vec::new(),
            );
            flush.flush(&queue);
            pipeline.set_open(Some(2));
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true), (2, true)], "{flush:?}");
            assert_eq!(pipeline.0.lock().unwrap().on_all_hosts, 1, "{flush:?}");
        }
    }

    /// Makes the queue's clock read `start + elapsed` on this thread.
    fn set_clock(start: Instant, elapsed: Duration) {
        super::FAKE_NOW.with(|now| now.set(Some(start + elapsed)));
    }

    /// A connector that waits a long time for a boundary reports it.
    #[test]
    fn long_waits_are_reported() {
        let threshold = super::BOUNDARY_WARNING_THRESHOLD;
        let start = Instant::now();
        set_clock(start, Duration::ZERO);
        let pipeline = Pipeline::default();
        let queue = InputQueue::new(Box::new(pipeline.clone()));
        queue.push_entry(marker().with_start_transaction(Some(None)), Vec::new());
        queue.flush_with_aux();
        set_clock(start, threshold - Duration::from_nanos(1));
        queue.flush_with_aux();
        assert_eq!(pipeline.0.lock().unwrap().errors.len(), 0);

        set_clock(start, threshold);
        queue.flush_with_aux();
        let errors = std::mem::take(&mut pipeline.0.lock().unwrap().errors);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("to open the transaction"), "{errors:?}");

        // Not again until the wait doubles.
        set_clock(start, threshold * 2 - Duration::from_nanos(1));
        queue.flush_with_aux();
        assert_eq!(pipeline.0.lock().unwrap().errors.len(), 0);
        set_clock(start, threshold * 2);
        queue.flush_with_aux();
        assert_eq!(pipeline.0.lock().unwrap().errors.len(), 1);
    }

    /// A connector that waits for a boundary but holds nothing back does not
    /// report the wait.
    #[test]
    fn waits_without_input_are_not_reported() {
        let start = Instant::now();
        set_clock(start, Duration::ZERO);
        let pipeline = Pipeline::default();
        pipeline.set_open(Some(1));
        let queue = InputQueue::new(Box::new(pipeline.clone()));
        queue.push_entry(
            records(&pipeline, &[1])
                .with_start_transaction(Some(None))
                .with_commit_transaction(true),
            Vec::new(),
        );
        queue.flush_with_aux();
        assert_eq!(pipeline.take_flushed(), [(1, true)]);

        // The transaction stays open, but nothing waits for it to close.
        set_clock(start, super::BOUNDARY_WARNING_THRESHOLD);
        queue.flush_with_aux();
        assert_eq!(pipeline.0.lock().unwrap().errors.len(), 0);
    }

    /// A pipeline that acts on requests at once never holds records back.
    #[test]
    fn immediate_pipeline_never_waits() {
        for flush in FLUSHES {
            let pipeline = Pipeline::default();
            pipeline.0.lock().unwrap().immediate = true;
            let queue = InputQueue::new(Box::new(pipeline.clone()));
            queue.push_entry(
                records(&pipeline, &[1]).with_start_transaction(Some(None)),
                Vec::new(),
            );
            queue.push_entry(records(&pipeline, &[2]), Vec::new());
            queue.push_entry(marker().with_commit_transaction(true), Vec::new());
            queue.push_entry(records(&pipeline, &[3]), Vec::new());
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(1, true), (2, true)], "{flush:?}");
            flush.flush(&queue);
            assert_eq!(pipeline.take_flushed(), [(3, false)], "{flush:?}");
        }
    }
}

/// A model-based test of transaction boundaries in a multihost pipeline, which
/// learns of a connector's requests only after a delay.
///
/// The model has one or two hosts, each of which runs the real [InputQueue]
/// for its part of one connector, as for a distributed connector.  A
/// coordinator sees each host's requests after a random delay.  It opens a
/// transaction when it sees a request or when another participant needs
/// one, counts the connector in the open transaction once it sees a host
/// request it, and commits the transaction once neither the connector nor the
/// other participant is in it.  It tells each host that the connector is in
/// the transaction only once it has seen that host's own request.  A random
/// sequence of actions interleaves the hosts, their queues, the other
/// participant, and the coordinator, and then a fair drain runs every action
/// until nothing is left.
#[cfg(test)]
mod transaction_boundary_model_tests {
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::hash::Hasher;
    use std::sync::{Arc, Mutex};

    use anyhow::Error as AnyError;
    use feldera_types::adapter_stats::ConnectorHealth;
    use feldera_types::config::FtModel;
    use feldera_types::coordination::Completion;
    use feldera_types::transaction::TransactionId;
    use proptest::prelude::*;

    use super::{InputConsumer, InputQueue, InputQueueEntry, Resume, Watermark};
    use crate::format::{BufferSize, InputBuffer, ParseError};
    use jiff::Timestamp;

    /// What one host reports, and what the coordinator has seen of it.
    #[derive(Default)]
    struct HostWorld {
        /// Changes to the host's request that the coordinator has not seen yet.
        updates: VecDeque<bool>,

        /// Whether the coordinator believes that the host requests a
        /// transaction.
        seen_request: bool,

        /// Each record that the host flushed, with the transaction it landed
        /// in.
        flushed: Vec<(u32, Option<TransactionId>)>,
    }

    #[derive(Default)]
    struct World {
        hosts: Vec<HostWorld>,

        /// The transaction that the coordinator has open on the hosts.
        open: Option<TransactionId>,

        /// Whether another participant holds a transaction open.
        other: bool,

        /// Whether the coordinator counts the connector in the open
        /// transaction.
        membership: Membership,

        /// The last transaction ID that the coordinator used.
        last_id: TransactionId,

        /// The number of records that a flush may take.
        max_batch_size: usize,
    }

    /// Whether the coordinator counts the connector in the open transaction.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    enum Membership {
        /// The coordinator has not seen any host request it.
        #[default]
        NotMember,

        /// The coordinator saw a host request it, and has not seen every host
        /// withdraw.
        Member,

        /// The connector joined and left, and cannot join again.
        Left,
    }

    /// The model's world, shared by all of its hosts.
    #[derive(Clone, Default)]
    struct Shared(Arc<Mutex<World>>);

    impl Shared {
        fn world(&self) -> std::sync::MutexGuard<'_, World> {
            self.0.lock().unwrap()
        }

        /// The coordinator sees the oldest change to host `host`'s request.
        fn deliver(&self, host: usize) -> bool {
            let mut world = self.world();
            let host = &mut world.hosts[host];
            match host.updates.pop_front() {
                Some(request) => {
                    host.seen_request = request;
                    true
                }
                None => false,
            }
        }

        /// The coordinator opens a transaction, updates the connector's
        /// membership, or commits the transaction, if it should.
        fn coordinate(&self) -> bool {
            let mut world = self.world();
            let requested = world.hosts.iter().any(|host| host.seen_request);
            if world.open.is_none() {
                if !requested && !world.other {
                    return false;
                }
                world.last_id += 1;
                world.open = Some(world.last_id);
                world.membership = if requested {
                    Membership::Member
                } else {
                    Membership::NotMember
                };
                return true;
            }
            let membership = match (world.membership, requested) {
                (Membership::NotMember, true) => Membership::Member,
                (Membership::Member, false) => Membership::Left,
                (membership, _) => membership,
            };
            let mut changed = membership != world.membership;
            world.membership = membership;
            if membership != Membership::Member && !world.other {
                world.open = None;
                world.membership = Membership::NotMember;
                changed = true;
            }
            changed
        }
    }

    /// One host, as its connector's [InputQueue] sees it.
    #[derive(Clone)]
    struct Host {
        shared: Shared,
        index: usize,
    }

    impl InputConsumer for Host {
        fn max_batch_size(&self) -> usize {
            self.shared.world().max_batch_size
        }
        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            None
        }
        fn parse_errors(&self, _errors: Vec<ParseError>) {}
        fn buffered(&self, _amt: BufferSize) {}
        fn replayed(&self, _amt: BufferSize, _hash: u64) {}
        fn extended(&self, _amt: BufferSize, _resume: Option<Resume>, _watermarks: Vec<Watermark>) {
        }
        fn eoi(&self) {}
        fn request_step(&self) {}
        fn start_transaction(&self, _label: Option<&str>) {
            self.shared.world().hosts[self.index]
                .updates
                .push_back(true);
        }
        fn commit_transaction(&self) {
            self.shared.world().hosts[self.index]
                .updates
                .push_back(false);
        }
        fn open_transaction(&self) -> Option<Option<TransactionId>> {
            Some(self.shared.world().open)
        }
        fn joined_transaction(&self) -> Option<Option<TransactionId>> {
            let world = self.shared.world();
            Some(world.open.filter(|_| {
                world.membership == Membership::Member && world.hosts[self.index].seen_request
            }))
        }
        fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
            None
        }
        fn error(&self, _fatal: bool, _error: AnyError, _tag: Option<&'static str>) {}
        fn update_connector_health(&self, _health: ConnectorHealth) {}
    }

    struct Records {
        ids: Vec<u32>,
        host: Host,
    }

    impl InputBuffer for Records {
        fn flush(&mut self) -> anyhow::Result<()> {
            let mut world = self.host.shared.world();
            let open = world.open;
            world.hosts[self.host.index]
                .flushed
                .extend(self.ids.drain(..).map(|id| (id, open)));
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.ids.len(),
                bytes: self.ids.len(),
            }
        }
        fn hash(&self, _hasher: &mut dyn Hasher) {}
        fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
            let n = n.min(self.ids.len());
            (n > 0).then(|| {
                Box::new(Records {
                    ids: self.ids.drain(..n).collect(),
                    host: self.host.clone(),
                }) as Box<dyn InputBuffer>
            })
        }
    }

    /// One queue entry that the connector pushes.
    #[derive(Clone, Debug)]
    struct Entry {
        n_records: u32,
        start: bool,
        commit: bool,
    }

    /// Returns a strategy for a connector's entries: plain records, and
    /// transactions whose start and commit entries may or may not have records.
    fn entries() -> impl Strategy<Value = Vec<Entry>> {
        let plain = (1u32..3).prop_map(|n_records| {
            vec![Entry {
                n_records,
                start: false,
                commit: false,
            }]
        });
        let transaction = (0u32..3, prop::collection::vec(1u32..3, 0..3), 0u32..3).prop_map(
            |(first, middle, last)| {
                let mut entries = vec![Entry {
                    n_records: first,
                    start: true,
                    commit: false,
                }];
                entries.extend(middle.into_iter().map(|n_records| Entry {
                    n_records,
                    start: false,
                    commit: false,
                }));
                entries.push(Entry {
                    n_records: last,
                    start: false,
                    commit: true,
                });
                entries
            },
        );
        prop::collection::vec(prop_oneof![plain, transaction], 0..6)
            .prop_map(|segments| segments.into_iter().flatten().collect())
    }

    /// An action, for host `usize` if it has one.
    #[derive(Clone, Copy, Debug)]
    enum Action {
        Push(usize),
        FlushWithAux(usize),
        Queue(usize),
        Deliver(usize),
        Coordinate,
        /// Another participant starts or stops holding a transaction open.
        ToggleOther,
    }

    fn action(n_hosts: usize) -> impl Strategy<Value = Action> {
        let host = 0..n_hosts;
        prop_oneof![
            host.clone().prop_map(Action::Push),
            host.clone().prop_map(Action::FlushWithAux),
            host.clone().prop_map(Action::Queue),
            host.prop_map(Action::Deliver),
            Just(Action::Coordinate),
            Just(Action::ToggleOther),
        ]
    }

    /// One host's connector, with the records that it has yet to push.
    struct Connector {
        host: Host,
        queue: InputQueue,
        pending: VecDeque<(Entry, Vec<u32>)>,
    }

    impl Connector {
        fn push(&mut self) -> bool {
            let Some((entry, ids)) = self.pending.pop_front() else {
                return false;
            };
            let buffer = (!ids.is_empty()).then(|| {
                Box::new(Records {
                    ids,
                    host: self.host.clone(),
                }) as Box<dyn InputBuffer>
            });
            self.queue.push_entry(
                InputQueueEntry::new_with_aux(Timestamp::now(), ())
                    .with_buffer(buffer)
                    .with_start_transaction(entry.start.then_some(None))
                    .with_commit_transaction(entry.commit),
                Vec::new(),
            );
            true
        }

        fn flush(&self, queue_flush: bool) -> bool {
            let n_flushed = || {
                self.host.shared.world().hosts[self.host.index]
                    .flushed
                    .len()
            };
            let before = n_flushed();
            if queue_flush {
                self.queue.queue();
            } else {
                self.queue.flush_with_aux();
            }
            n_flushed() > before
        }
    }

    /// Runs the model.  `queue_flush` selects [InputQueue::queue] instead of
    /// [InputQueue::flush_with_aux] for flushes in the drain.
    fn run(
        host_entries: Vec<Vec<Entry>>,
        actions: Vec<Action>,
        max_batch_size: usize,
        queue_flush: bool,
    ) {
        let shared = Shared::default();
        {
            let mut world = shared.world();
            world.max_batch_size = max_batch_size;
            world.hosts = host_entries.iter().map(|_| HostWorld::default()).collect();
        }

        // Assign record IDs, and remember which connector transaction, if
        // any, each record belongs to.  A connector transaction is a host
        // and that host's sequence number for it.
        let mut next_id = 0;
        let mut owner = BTreeMap::new();
        let mut connectors = Vec::new();
        for (index, entries) in host_entries.into_iter().enumerate() {
            let host = Host {
                shared: shared.clone(),
                index,
            };
            let mut transaction = None;
            let mut n_transactions = 0;
            let mut pending = VecDeque::new();
            for entry in entries {
                if entry.start {
                    transaction = Some((index, n_transactions));
                    n_transactions += 1;
                }
                let ids = (next_id..next_id + entry.n_records).collect::<Vec<_>>();
                next_id += entry.n_records;
                for id in &ids {
                    owner.insert(*id, transaction);
                }
                if entry.commit {
                    transaction = None;
                }
                pending.push_back((entry, ids));
            }
            connectors.push(Connector {
                queue: InputQueue::new(Box::new(host.clone())),
                host,
                pending,
            });
        }

        for action in actions {
            match action {
                Action::Push(host) => {
                    connectors[host].push();
                }
                Action::FlushWithAux(host) => {
                    connectors[host].flush(false);
                }
                Action::Queue(host) => {
                    connectors[host].flush(true);
                }
                Action::Deliver(host) => {
                    shared.deliver(host);
                }
                Action::Coordinate => {
                    shared.coordinate();
                }
                Action::ToggleOther => {
                    let mut world = shared.world();
                    world.other = !world.other;
                }
            }
        }

        // The other participant finishes, so that every transaction can commit.
        shared.world().other = false;

        // Drain fairly.  Every round makes progress until nothing is left,
        // so a round that makes none ends the drain.
        for _ in 0..10_000 {
            let mut progress = false;
            for (index, connector) in connectors.iter_mut().enumerate() {
                progress |= connector.push();
                progress |= connector.flush(queue_flush);
                while shared.deliver(index) {
                    progress = true;
                }
                progress |= !connector.queue.is_empty();
            }
            progress |= shared.coordinate();
            if !progress {
                break;
            }
        }

        // Liveness: everything got through.
        for connector in &connectors {
            assert!(connector.queue.is_empty(), "records stuck in the queue");
        }
        let world = shared.world();
        let flushed = world
            .hosts
            .iter()
            .flat_map(|host| host.flushed.iter().copied())
            .collect::<Vec<_>>();
        assert_eq!(flushed.len(), next_id as usize, "records lost");

        // Safety: each connector transaction lands in exactly one pipeline
        // transaction, which no other connector transaction of the same host
        // shares, and no later record of the same host lands in it.  (Records
        // before it may: another participant can hold the pipeline transaction
        // open before the connector joins it.  Different hosts' parts of the
        // connector may share a pipeline transaction.)
        let mut landed = BTreeMap::<(usize, usize), BTreeSet<Option<TransactionId>>>::new();
        let mut last_id = BTreeMap::<(usize, usize), u32>::new();
        for (id, open) in &flushed {
            if let Some(transaction) = owner[id] {
                landed.entry(transaction).or_default().insert(*open);
                let last = last_id.entry(transaction).or_default();
                *last = (*last).max(*id);
            }
        }
        let mut used = BTreeSet::new();
        for (&(host, sequence), opens) in &landed {
            assert_eq!(
                opens.len(),
                1,
                "connector transaction {sequence} of host {host} landed in {opens:?}"
            );
            let open = *opens.first().unwrap();
            assert!(
                open.is_some(),
                "connector transaction {sequence} of host {host} landed outside"
            );
            assert!(
                used.insert((host, open)),
                "two connector transactions of host {host} shared {open:?}"
            );
            for (id, later) in &world.hosts[host].flushed {
                assert!(
                    !(*id > last_id[&(host, sequence)] && owner[id].is_none() && *later == open),
                    "record {id} after connector transaction {sequence} of host {host} landed in {open:?}"
                );
            }
        }
    }

    /// Returns a strategy for one to `max_hosts` hosts' entries, actions for
    /// them, a batch size, and the flush to use in the drain.
    fn scenario(
        max_hosts: usize,
    ) -> impl Strategy<Value = (Vec<Vec<Entry>>, Vec<Action>, usize, bool)> {
        (1..=max_hosts).prop_flat_map(|n_hosts| {
            (
                prop::collection::vec(entries(), n_hosts),
                prop::collection::vec(action(n_hosts), 0..80),
                1usize..5,
                any::<bool>(),
            )
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        #[test]
        fn boundaries_hold_and_input_drains(
            (host_entries, actions, max_batch_size, queue_flush) in scenario(2),
        ) {
            run(host_entries, actions, max_batch_size, queue_flush);
        }
    }
}

#[cfg(test)]
mod synchronized_queue_tests {
    use std::hash::Hasher;
    use std::sync::{Arc, Mutex};

    use anyhow::Error as AnyError;
    use feldera_types::adapter_stats::ConnectorHealth;
    use feldera_types::config::FtModel;
    use feldera_types::coordination::{Completion, InputFloor, OrderKey};

    use super::{InputConsumer, InputQueue, InputQueueEntry, Resume, Watermark};
    use crate::format::{BufferSize, InputBuffer, ParseError};
    use jiff::Timestamp;

    /// What the connector reported: the records buffered and held, the IDs
    /// flushed, and the floors reported.
    #[derive(Default)]
    struct State {
        buffered: usize,
        held: usize,
        flushed: Vec<u32>,
        reported: Vec<InputFloor>,
    }

    /// A consumer with a batch size of 2.  If `coordinated`, a coordinator
    /// sets the global floor, so reporting a floor does not set it.
    #[derive(Clone, Default)]
    struct Consumer {
        state: Arc<Mutex<State>>,
        coordinated: bool,
    }

    impl Consumer {
        fn coordinated() -> Self {
            Self {
                coordinated: true,
                ..Self::default()
            }
        }

        fn state(&self) -> std::sync::MutexGuard<'_, State> {
            self.state.lock().unwrap()
        }
    }

    impl InputConsumer for Consumer {
        fn max_batch_size(&self) -> usize {
            2
        }
        fn pipeline_fault_tolerance(&self) -> Option<FtModel> {
            None
        }
        fn parse_errors(&self, _errors: Vec<ParseError>) {}
        fn buffered(&self, amt: BufferSize) {
            self.state().buffered += amt.records;
        }
        fn set_held(&self, held: BufferSize) {
            self.state().held = held.records;
        }
        fn report_input_floor(
            &self,
            unflushed: InputFloor,
            unadmitted: InputFloor,
        ) -> Option<InputFloor> {
            self.state().reported.push(unflushed);
            (!self.coordinated).then_some(unadmitted)
        }
        fn replayed(&self, _amt: BufferSize, _hash: u64) {}
        fn extended(&self, _amt: BufferSize, _resume: Option<Resume>, _watermarks: Vec<Watermark>) {
        }
        fn eoi(&self) {}
        fn request_step(&self) {}
        fn start_transaction(&self, _label: Option<&str>) {}
        fn commit_transaction(&self) {}
        fn completion_watcher(&self) -> Option<tokio::sync::watch::Receiver<Completion>> {
            None
        }
        fn error(&self, _fatal: bool, _error: AnyError, _tag: Option<&'static str>) {}
        fn update_connector_health(&self, _health: ConnectorHealth) {}
    }

    struct Records {
        ids: Vec<u32>,
        consumer: Consumer,
        /// Runs at the start of [InputBuffer::flush], while the queue has
        /// taken the entry off but not flushed it yet.
        on_flush: Option<Box<dyn FnMut() + Send>>,
    }

    impl InputBuffer for Records {
        fn flush(&mut self) -> anyhow::Result<()> {
            if let Some(on_flush) = &mut self.on_flush {
                on_flush();
            }
            self.consumer.state().flushed.append(&mut self.ids);
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize {
                records: self.ids.len(),
                bytes: self.ids.len(),
            }
        }
        fn hash(&self, _hasher: &mut dyn Hasher) {}
        fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
            unreachable!()
        }
    }

    fn key(key: u64) -> OrderKey {
        OrderKey::U64(key)
    }

    fn floor(key: u64) -> InputFloor {
        InputFloor::Key(OrderKey::U64(key))
    }

    /// Pushes one entry for each of records `ids`, in a range that starts at
    /// `lower`, to `queue`.
    fn push(queue: &InputQueue, consumer: &Consumer, lower: u64, ids: &[u32]) {
        queue.set_push_lower(Some(key(lower)));
        for id in ids {
            queue.push_entry(
                InputQueueEntry::new_with_aux(Timestamp::now(), ()).with_buffer(Some(Box::new(
                    Records {
                        ids: vec![*id],
                        consumer: consumer.clone(),
                        on_flush: None,
                    },
                )
                    as Box<dyn InputBuffer>)),
                Vec::new(),
            );
        }
        queue.set_push_lower(None);
    }

    /// Pushes an entry without records, as a connector's resume information.
    fn push_aux(queue: &InputQueue) {
        queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), ()),
            Vec::new(),
        );
    }

    /// A synchronized queue holds back records until its floor admits the
    /// start of their range.  It reports them as held until then, and as
    /// buffered after.  It flushes the admitted ones at the pace of the batch
    /// size.
    #[test]
    fn synchronized_queue_follows_its_floor() {
        let consumer = Consumer::coordinated();
        let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
        let state = || {
            let state = consumer.state();
            (state.buffered, state.held, state.flushed.clone())
        };

        // Range 0 has records 1 to 3, and range 10 has records 4 and 5.
        push(&queue, &consumer, 0, &[1, 2, 3]);
        push_aux(&queue);
        push(&queue, &consumer, 10, &[4, 5]);
        assert_eq!(state(), (0, 5, vec![]));
        queue.flush_with_aux();
        assert_eq!(state(), (0, 5, vec![]));

        // Floor 0 admits range 0, which flushes 2 records at a time.
        queue.set_input_floor(floor(0));
        assert_eq!(state(), (3, 2, vec![]));
        queue.flush_with_aux();
        assert_eq!(state(), (3, 2, vec![1, 2]));
        queue.flush_with_aux();
        assert_eq!(state(), (3, 2, vec![1, 2, 3]));
        assert_eq!(queue.len(), 2);

        // Floor 9 admits nothing more, and floor 10 admits range 10.
        queue.set_input_floor(floor(9));
        queue.flush_with_aux();
        assert_eq!(state(), (3, 2, vec![1, 2, 3]));
        queue.set_input_floor(floor(10));
        assert_eq!(state(), (5, 0, vec![1, 2, 3]));

        // Records pushed while the floor admits them count at once.
        push(&queue, &consumer, 10, &[6]);
        assert_eq!(state(), (6, 0, vec![1, 2, 3]));
        queue.flush_with_aux();
        queue.flush_with_aux();
        assert_eq!(state(), (6, 0, vec![1, 2, 3, 4, 5, 6]));
    }

    /// The floor of a synchronized queue never goes down, because the
    /// entries that it admitted stay admitted.
    #[test]
    fn floor_never_goes_down() {
        let consumer = Consumer::coordinated();
        let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
        queue.set_input_floor(floor(20));
        queue.set_input_floor(floor(5));
        assert_eq!(queue.input_floor(), Some(floor(20)));
        push(&queue, &consumer, 10, &[1]);
        assert_eq!(consumer.state().buffered, 1);
    }

    /// A synchronized queue that a coordinator synchronizes reports the
    /// lowest key that it has not flushed, whether admitted, queued, or not
    /// read yet.  Otherwise, another host could flush higher keys while the
    /// admitted records here wait for a later step, and the waterline could
    /// pass them.
    #[test]
    fn reports_the_lowest_unflushed_key() {
        let consumer = Consumer::coordinated();
        let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
        let last = || consumer.state().reported.last().cloned();
        push(&queue, &consumer, 0, &[1, 2, 3]);
        push(&queue, &consumer, 10, &[4]);
        queue.set_reading_floor(floor(20));
        assert_eq!(last(), Some(floor(0)));

        // Admitting range 0 does not raise the floor, and neither does
        // flushing part of it, with a batch size of 2.
        queue.set_input_floor(floor(0));
        assert_eq!(last(), Some(floor(0)));
        queue.flush_with_aux();
        assert_eq!(consumer.state().flushed, [1, 2]);
        assert_eq!(last(), Some(floor(0)));

        // Flushing all of range 0 does.
        queue.flush_with_aux();
        assert_eq!(last(), Some(floor(10)));
        queue.set_input_floor(floor(10));
        assert_eq!(last(), Some(floor(10)));
        queue.flush_with_aux();
        assert_eq!(last(), Some(floor(20)));
    }

    /// While a flush has taken an entry off the queue but not flushed it yet,
    /// a report of the floor still sees the entry.  Otherwise, a report from
    /// another thread at that moment would be too high, and the pipeline
    /// keeps the highest floor that it receives.
    #[test]
    fn an_entry_being_flushed_holds_the_floor() {
        let consumer = Consumer::coordinated();
        let queue = Arc::new(InputQueue::new(Box::new(consumer.clone())).synchronized());
        let seen = Arc::new(Mutex::new(None));
        queue.set_push_lower(Some(key(0)));
        queue.push_entry(
            InputQueueEntry::new_with_aux(Timestamp::now(), ()).with_buffer(Some(
                Box::new(Records {
                    ids: vec![1],
                    consumer: consumer.clone(),
                    on_flush: Some(Box::new({
                        let queue = queue.clone();
                        let consumer = consumer.clone();
                        let seen = seen.clone();
                        move || {
                            queue.report_input_floor();
                            *seen.lock().unwrap() = consumer.state().reported.last().cloned();
                        }
                    })),
                }) as Box<dyn InputBuffer>,
            )),
            Vec::new(),
        );
        queue.set_push_lower(None);
        push(&queue, &consumer, 10, &[2]);
        queue.set_reading_floor(floor(20));
        queue.set_input_floor(floor(0));
        queue.flush_with_aux();
        assert_eq!(*seen.lock().unwrap(), Some(floor(0)));
        assert_eq!(consumer.state().reported.last(), Some(&floor(10)));
    }

    /// Two hosts whose admitted records drain at different speeds make none
    /// of their records late.  Each record's ID is its timestamp, the ranges
    /// are 10 wide, as the LATENESS, and each step flushes up to 2 records
    /// from each host, as its batch size.  Host A has many records in range
    /// 0, so it needs several steps to flush them.
    #[test]
    fn hosts_that_drain_at_different_speeds_make_no_record_late() {
        const LATENESS: u32 = 10;
        let hosts = [
            (
                Consumer::coordinated(),
                vec![(0, vec![0, 2, 4, 6, 8]), (10, vec![10]), (20, vec![20])],
            ),
            (
                Consumer::coordinated(),
                vec![(0, vec![9]), (10, vec![19]), (20, vec![29])],
            ),
        ];
        let queues = hosts
            .iter()
            .map(|(consumer, ranges)| {
                let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
                // Each host reads all of its ranges at once, as a host that
                // reads ahead of the floor does.
                for (lower, ids) in ranges {
                    queue.set_reading_floor(floor(*lower));
                    push(&queue, consumer, *lower, ids);
                }
                queue.set_reading_floor(InputFloor::Done);
                queue
            })
            .collect::<Vec<_>>();

        let mut waterline = None;
        for _step in 0..20 {
            // The coordinator sends the lowest of the hosts' floors.
            let global = hosts
                .iter()
                .map(|(consumer, _)| consumer.state().reported.last().cloned().unwrap())
                .min()
                .unwrap();
            for queue in &queues {
                queue.set_input_floor(global.clone());
            }

            // Each host flushes a step's worth, and no record that it flushes
            // is below the waterline of the steps before.
            let mut flushed = Vec::new();
            for ((consumer, _), queue) in hosts.iter().zip(&queues) {
                let before = consumer.state().flushed.len();
                queue.flush_with_aux();
                flushed.extend_from_slice(&consumer.state().flushed[before..]);
            }
            for ts in &flushed {
                assert!(
                    waterline.is_none_or(|waterline| *ts >= waterline),
                    "record {ts} is late, below waterline {waterline:?}"
                );
            }
            if let Some(max) = flushed.iter().max() {
                waterline = waterline.max(Some(max.saturating_sub(LATENESS)));
            }
        }
        for (consumer, ranges) in &hosts {
            let n = ranges.iter().map(|(_, ids)| ids.len()).sum::<usize>();
            assert_eq!(consumer.state().flushed.len(), n);
        }
    }

    /// On a single host, where the consumer answers with the global floor at
    /// once, the floor rises to the reading floor and admits every range
    /// below it.
    #[test]
    fn single_host_admits_up_to_the_reading_floor() {
        let consumer = Consumer::default();
        let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
        push(&queue, &consumer, 0, &[1]);
        push(&queue, &consumer, 10, &[2]);
        push(&queue, &consumer, 20, &[3]);
        queue.set_reading_floor(floor(15));
        assert_eq!(queue.input_floor(), Some(floor(15)));
        assert_eq!(consumer.state().buffered, 2);
    }

    /// An entry without a lower key stays behind the entries that the floor
    /// holds back.
    #[test]
    fn order_kept_behind_held_entries() {
        let consumer = Consumer::coordinated();
        let queue = InputQueue::new(Box::new(consumer.clone())).synchronized();
        push(&queue, &consumer, 10, &[1]);
        push_aux(&queue);
        queue.flush_with_aux();
        assert_eq!(queue.len(), 2);
        queue.set_input_floor(floor(10));
        queue.flush_with_aux();
        assert_eq!(queue.len(), 0);
        assert_eq!(consumer.state().flushed, [1]);
    }

    /// A queue that is not synchronized ignores lower keys.
    #[test]
    fn unsynchronized_queue_ignores_lower_keys() {
        let consumer = Consumer::default();
        let queue = InputQueue::new(Box::new(consumer.clone()));
        push(&queue, &consumer, 10, &[1]);
        assert_eq!(consumer.state().buffered, 1);
        queue.flush_with_aux();
        assert_eq!(consumer.state().flushed, [1]);
    }
}
