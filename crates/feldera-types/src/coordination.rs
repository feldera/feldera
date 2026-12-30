//! Interface between the coordinator and the pipeline.
//!
//! To support multihost pipelines, a coordinator process interposes between the
//! pipeline manager and each of the pipeline processes.  To the pipeline
//! manager, the coordinator presents the same interface as a single-host
//! pipeline.  To the pipelines below it, the coordinator needs some additional
//! interface endpoints, defined in this module.  These endpoints use paths that
//! begin with `/coordination`.
//!
//! # Startup
//!
//! A pipeline within a multihost pipeline starts up as follows:
//!
//! 1. It enters a special [RuntimeStatus::Coordination] state, in which it
//!    waits for instructions from the coordinator.  It reports its status, and
//!    the coordination features that it supports (see
//!    [CoordinationCapabilities]), at `/coordination/status`.
//!
//! 2. The coordinator sends a [CoordinationActivate] request.  It tells the
//!    pipeline the addresses of all of the hosts, the checkpoint to start
//!    from, the input and output connectors that this host runs, and, for
//!    distributed input connectors, how their input is divided among the hosts
//!    ([CoordinationActivate::input_distribution]) and the values that
//!    host 0 chose for them ([CoordinationActivate::input_choices]).
//!
//! 3. The pipeline builds its circuit and restores the checkpoint.  If the
//!    pipeline changed since the checkpoint and the change needs approval, it
//!    waits for the coordinator to forward `/approve`.  An `/approve` that
//!    arrives before activation is remembered, so a host that the coordinator
//!    activates late does not wait again.
//!
//! 4. The pipeline initializes its connectors, and makes the values that its
//!    distributed input connectors chose available at
//!    `/coordination/input/choices` (see [InputChoices]).
//!
//! 5. Unless it must bootstrap, the pipeline runs one step, which needs every
//!    other host to be at this stage too.  Then it reports that it is paused,
//!    or bootstrapping.
//!
//! The pipeline exchanges no data with the other hosts before stage 5, so it
//! can do stages 1 to 4 while the other hosts have not started yet.  The
//! coordinator relies on that when a distributed input connector needs one
//! host to choose a value for all of them, such as a Delta Lake table's
//! version: it activates host 0 alone, waits until
//! `/coordination/input/choices` on host 0 succeeds, and then activates the
//! other hosts with those values.
//! It cannot wait for host 0 to be paused, because host 0 cannot get there
//! until the other hosts reach stage 5.
//!
//! The coordinator's documentation lists the stages of startup in order.
//!
//! [RuntimeStatus::Coordination]: crate::runtime_status::RuntimeStatus::Coordination
//!
//! # Steps
//!
//! Once it is activated, a multihost pipeline behaves differently from
//! single-host regarding running circuit steps.  The pipelines do not take any
//! steps on their own.  Rather, the coordinator is responsible for coordinating
//! individual steps.  The coordinator sends [StepRequest] to trigger steps,
//! while reading a stream of [StepStatus] updates to find out the effects.
//!
//! The coordinator is responsible for enabling and disabling input connector
//! buffering using `/start` and `/pause`.  In multihost mode, these control
//! buffering but not running steps.
//!
//! # Checkpointing
//!
//! The coordinator is responsible for coordinating checkpoints as well.  It
//! reads a stream of [CheckpointCoordination] updates from each pipeline to
//! track the status.  To execute a checkpoint, it calls
//! `/coordination/checkpoint/prepare` on each pipeline, with the same
//! `multihost_uuid` for every pipeline in the body, which each pipeline records
//! in its checkpoint's [CheckpointMetadata](crate::checkpoint::CheckpointMetadata)
//! so that the checkpoints of the pipelines can be matched.  The pipelines may
//! update their status to indicate that some of their input connectors have
//! barriers; if so, then the coordinator should force steps until the barriers
//! are cleared.  When all of the pipelines are ready, the coordinator uses
//! `/coordination/checkpoint/release` to trigger it.  Then the coordinator
//! waits for all of the checkpoints to complete, or for at least one to fail.
//!
//! # Transactions
//!
//! The coordinator is responsible for coordinating transactions.  It reads a
//! stream of [TransactionCoordination] updates from each pipeline.  It merges
//! the set of transactions requested by input connectors from these updates
//! with those requested through its own API from the pipeline manager, and in
//! turn uses the same API to start and commit transactions in the pipelines.
//! The pipelines only use transactions started through the API, as instructed
//! by the coordinator; they report input connector requested transactions
//! upward to the coordinator but do not otherwise act on them.
//!
//! ## Connector transactions
//!
//! An input connector's transaction must land in one pipeline transaction,
//! and the connector's input after it must not land in that one.  A pipeline
//! only reports a connector's request, so the connector's input queue holds
//! the connector's records back until the coordinator has acted on the
//! request:
//!
//! ```text
//!  connector            pipeline (host)                  coordinator
//!      |                       |                               |
//!      | start_transaction     |                               |
//!      |---------------------->| TransactionCoordination       |
//!      |  (records held)       |   requests: + c               |
//!      |                       |------------------------------>|
//!      |                       |                               | starts T, or
//!      |                       |                               | adds c to open T
//!      |                       | /start_transaction (if new T) |
//!      |                       |<------------------------------|
//!      |                       | StepRequest                   |
//!      |                       |   transaction_members: c, ... |
//!      |                       |<------------------------------|
//!      |  records flush into T |                               |
//!      |<----------------------|                               |
//!      | commit_transaction    |                               |
//!      |---------------------->| TransactionCoordination       |
//!      |  (records held)       |   requests: - c               |
//!      |                       |------------------------------>|
//!      |                       |                               | no member left:
//!      |                       |                               | commits T
//!      |                       | /commit_transaction, then     |
//!      |                       | steps that flush no input     |
//!      |                       |<------------------------------|
//!      |  records flush again, |                               |
//!      |  outside T            |                               |
//! ```
//!
//! After a request to start, the connector waits until it is in the open
//! transaction ([StepRequest::transaction_members]), not just until a
//! transaction is open.  The coordinator learns of requests late, through the
//! status stream, and once it has decided to commit a transaction, it ignores
//! new requests for it.  A connector that flushed into a transaction that was
//! open, but committing without it, would split its own transaction.  The
//! coordinator keeps a connector in the open transaction until no pipeline
//! reports a request for it, and never adds it again after that, so a member
//! cannot have the transaction commit underneath it.
//!
//! The coordinator tells each pipeline about the connectors that it counts in
//! the open transaction for that pipeline: those whose request it has seen
//! from that pipeline.  For a distributed connector, another host's request
//! does not count, because the coordinator might see that host withdraw
//! before it sees this host's request, and commit.  The exception is a
//! request that every host makes ([TransactionCoordination::all_hosts]): the
//! coordinator keeps that connector in the transaction until every host has
//! finished with it, so it counts the connector in for every host.
//!
//! After a request to commit, the connector waits until the transaction is no
//! longer open.
//!
//! # Synchronized inputs
//!
//! A table with `LATENESS` drops input that arrives too late.  Each host of a
//! distributed input connector reads its own part of the input at its own
//! pace, so without help, a host that gets ahead would make the input of the
//! other hosts late.  A synchronized input connector (see
//! `TransportConfig::synchronizes_input`) avoids that.  It gives each record an
//! [OrderKey], and the hosts admit their records to steps in key order, as
//! follows:
//!
//! ```text
//!  host h                                 coordinator
//!    |                                         |
//!    | InputFloors: f_h for each connector     |
//!    |---------------------------------------->|
//!    |                                         | F = min over hosts of f_h,
//!    |                                         |     never lower than before
//!    | StepRequest                             |
//!    |   input_floors: F for each connector    |
//!    |<----------------------------------------|
//!    | admits the records that F allows        |
//! ```
//!
//! Each host's floor `f_h` ([InputFloor]) promises that every record that the
//! host has not flushed to the circuit yet, including the ones that it has
//! admitted but not flushed and the ones that it has not read yet, has a key
//! of at least `f_h`.  The coordinator never lowers the global floor `F`, so
//! every record that no host has flushed yet has a key of at least `F`.
//!
//! A host admits a record when no record that is not flushed yet can be late
//! after it:
//!
//! | Connector | Admits | Why no record becomes late |
//! |---|---|---|
//! | Delta Lake, Iceberg | A range of keys that starts at or below `F` | A range is no wider than the table's `LATENESS`, so the waterline stays below `F` |
//! | Kafka | A record whose key is below `F` plus the table's `LATENESS` | The waterline stays below `F`, if the Kafka timestamps follow the `LATENESS` column |
//!
//! An admitted record stays admitted, so a host may flush it in any later
//! step, at the pace of the batch size.  Until it does, the record holds the
//! host's floor down, so that the other hosts do not flush records that
//! would make it late.  The steps do not need to agree on anything but `F`.
//! The coordinator only compares floors, so it does not need to know what the
//! keys mean.
//!
//! A host that reads all of a connector's input decides its floor alone, and
//! flushes its records in the order that it admits them, so it does not need
//! to wait for them to flush (see `InputConsumer::report_input_floor`).
//!
//! The coordinator lists the connectors that it synchronizes in
//! [CoordinationActivate::synchronized_inputs].  A pipeline refuses to start a
//! synchronized distributed connector that is not in that list, because it
//! would never receive a floor for it.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    net::SocketAddr,
};

use arrow_schema::Schema;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    config::{ConnectorConfig, InputEndpointConfig, OutputEndpointConfig, TransportConfig},
    program_schema::SqlIdentifier,
    runtime_status::{ExtendedRuntimeStatus, ExtendedRuntimeStatusError, RuntimeDesiredStatus},
    suspend::TemporarySuspendError,
    transaction::TransactionId,
    transport::delta_table::{DeltaTableUpdateMode, DeltaTableWriteMode},
};

/// `/coordination/status` update, streamed by pipeline to coordinator.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CoordinationStatus {
    pub incarnation_uuid: Uuid,
    pub status: Result<ExtendedRuntimeStatus, ExtendedRuntimeStatusError>,

    /// Coordination features that the pipeline supports.
    ///
    /// A pipeline that predates this field supports none of them.
    #[serde(default)]
    pub capabilities: CoordinationCapabilities,

    /// The output connectors that this pipeline can run as distributed
    /// connectors, by name: those that set
    /// [ConnectorConfig::distributed](crate::config::ConnectorConfig::distributed)
    /// and support it (see
    /// [ConnectorConfig::supports_output_distribution](crate::config::ConnectorConfig::supports_output_distribution)).
    /// The coordinator distributes a connector only if every host reports it
    /// here, and then names it in [CoordinationActivate::distributed_outputs].
    ///
    /// A pipeline that predates this field sends `None`.  It can distribute
    /// the output connectors that [legacy_output_distribution] accepts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distributable_outputs: Option<BTreeMap<String, DistributableOutput>>,
}

/// `/coordination/status` query.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CoordinationStatusQuery {
    /// If set, the pipeline writes a heartbeat to the `/coordination/status`
    /// response each time this many milliseconds pass without a status.  A
    /// heartbeat is a line with no text, that is, only a new-line character
    /// (`\n`), where a status is a line of JSON.  The coordinator, which reads
    /// the response, can then tell a connection that it lost from one that is
    /// only quiet.  A value below 100 counts as 100.
    ///
    /// A pipeline without [CoordinationCapabilities::status_heartbeat] ignores
    /// this.
    pub heartbeat_ms: Option<u64>,
}

/// Coordination features that a pipeline supports.
///
/// The coordinator uses these to refuse a configuration that a pipeline would
/// misinterpret.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CoordinationCapabilities {
    /// The pipeline obeys [CoordinationActivate::input_distribution].
    ///
    /// A pipeline without this capability ignores
    /// [ConnectorConfig::distributed](crate::config::ConnectorConfig::distributed),
    /// so each host would read all of the input of a distributed connector.
    #[serde(default)]
    pub distributed_inputs: bool,

    /// The pipeline reports the values that its distributed input connectors
    /// chose at `/coordination/input/choices`, and it obeys
    /// [CoordinationActivate::input_choices].
    #[serde(default)]
    pub input_choices: bool,

    /// The pipeline reports [StepStatus::request_seq].
    ///
    /// Without this capability, the coordinator cannot tell whether the
    /// pipeline acted on a step request.
    #[serde(default)]
    pub step_request_seq: bool,

    /// The pipeline reports the output assignment that a checkpoint recorded
    /// at `/coordination/checkpoint/output_assignment`.
    #[serde(default)]
    pub has_checkpoint_output_assignment: bool,

    /// The pipeline accepts [StepInputs::Paused] in a [StepRequest].
    ///
    /// A pipeline without this capability cannot parse a step request with
    /// that value.
    #[serde(default)]
    pub accepts_paused_step_inputs: bool,

    /// The pipeline obeys [CoordinationStatusQuery::heartbeat_ms].
    #[serde(default)]
    pub status_heartbeat: bool,

    /// The pipeline reports [InputFloors] at `/coordination/input/floors`,
    /// obeys [StepRequest::input_floors], and honors
    /// [CoordinationActivate::synchronized_inputs].
    ///
    /// A pipeline without this capability reads a synchronized distributed
    /// connector without regard for the other hosts.
    #[serde(default)]
    pub synchronized_inputs: bool,

    /// The pipeline obeys the `checkpoint` in the body of
    /// `/coordination/checkpoint/pull`, which names a multihost checkpoint that
    /// the coordinator resolved for every host.  A pipeline reports this only
    /// if its checkpoint synchronizer can pull such a checkpoint.
    ///
    /// A pipeline without this capability resolves the latest checkpoint in
    /// object storage by itself, so two hosts can restore different
    /// checkpoints if a push runs between their reads.
    #[serde(default)]
    pub pull_resolved_checkpoint: bool,
}

impl CoordinationCapabilities {
    /// The capabilities of this version of the pipeline.
    pub const fn current() -> Self {
        Self {
            distributed_inputs: true,
            input_choices: true,
            step_request_seq: true,
            has_checkpoint_output_assignment: true,
            accepts_paused_step_inputs: true,
            status_heartbeat: true,
            synchronized_inputs: true,
            // The pipeline clears this if its checkpoint synchronizer cannot
            // pull a resolved checkpoint.
            pull_resolved_checkpoint: true,
        }
    }
}

/// `/coordination/activate` request, sent by coordinator to pipeline to
/// transition out of [RuntimeDesiredStatus::Coordination].
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct CoordinationActivate {
    /// The socket address that "exchange" operators should use to reach each of
    /// the hosts in the multihost pipeline.
    ///
    /// The `usize` component of each tuple is the number of workers at that
    /// socket address.
    pub exchanges: Vec<(SocketAddr, usize)>,

    /// The local address for this pipeline.  This must be one of the addresses
    /// in `exchanges`.
    pub local_address: SocketAddr,

    /// The desired status for the pipeline to initially enter.
    pub desired_status: RuntimeDesiredStatus,

    /// The checkpoint that the pipeline should start from, if any.
    pub checkpoint: Option<Uuid>,

    /// Local input endpoint configuration.
    pub inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig>,

    /// Local output endpoint configuration.
    #[serde(default)]
    pub outputs: BTreeMap<Cow<'static, str>, OutputEndpointConfig>,

    /// Global assignment of output streams to workers.
    pub output_assignment: BTreeMap<String, usize>,

    /// The distributed input connectors, by name.
    ///
    /// Every host has each of these connectors in `inputs`, and each host
    /// reads a different part of the connector's input.  A connector that is
    /// not in this map reads all of its input on the one host that has it.
    #[serde(default)]
    pub input_distribution: BTreeMap<String, InputDistribution>,

    /// For distributed input connectors that need one value for all of their
    /// hosts before they read input, the value that host 0 chose.
    ///
    /// The coordinator activates host 0 first, reads its choices from
    /// `/coordination/input/choices` (see [InputChoices]), and then
    /// activates the other hosts with this map.  Host 0's own map is empty.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub input_choices: BTreeMap<String, JsonValue>,

    /// The base URL of each host's HTTP server, in host order, such as
    /// `https://pipeline-0.example:8080/`.
    ///
    /// The part of a distributed output connector on one host uses these to
    /// report to the connector's leader on another host.  Under mutual TLS, the
    /// server checks the caller's pipeline identity, not its address.  A
    /// coordinator that predates this field sends none, and then a multihost
    /// pipeline refuses a distributed output connector that commits through a
    /// leader.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub host_urls: Vec<String>,

    /// The output connectors that the coordinator gives to every host, as
    /// distributed connectors.  Each one is in the
    /// [CoordinationStatus::distributable_outputs] of every host.  The pipeline
    /// runs each of these connectors as a distributed connector, and every
    /// other connector as an ordinary one.
    ///
    /// A coordinator that predates this field sends `None`.  It distributes
    /// the output connectors that [legacy_output_distribution] accepts, so then
    /// the pipeline distributes the same ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub distributed_outputs: Option<BTreeSet<String>>,

    /// The distributed input connectors that the coordinator synchronizes
    /// across the hosts (see the module documentation), by name.
    ///
    /// A coordinator that predates this field sends none.  Then the pipeline
    /// refuses to start a synchronized distributed connector, because the
    /// coordinator would never send it a floor.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub synchronized_inputs: BTreeSet<String>,

    /// The incarnation UUID of the pipeline process that the coordinator means
    /// to activate, from that process's [CoordinationStatus].
    ///
    /// The pipeline refuses the request, with error code
    /// `IncarnationUuidMismatch`, if this is not its own incarnation UUID.  This
    /// happens if the pipeline restarted after the coordinator read its status:
    /// then the coordinator built the request from the old process's status,
    /// including its exchange address, which can be wrong for the new process.
    /// A coordinator that predates this field sends none, and then the pipeline
    /// does not check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incarnation_uuid: Option<Uuid>,
}

/// Returns true if a coordinator that predates
/// [CoordinationActivate::distributed_outputs] runs output connector `config`
/// on every host, and a pipeline that predates
/// [CoordinationStatus::distributable_outputs] runs it as a distributed
/// connector.
///
/// This rule is fixed.  Connectors that support distribution later go in
/// [CoordinationStatus::distributable_outputs] instead.
pub fn legacy_output_distribution(config: &ConnectorConfig) -> bool {
    config.distributed
        && match &config.transport {
            TransportConfig::NullOutput => true,
            TransportConfig::DeltaTableOutput(delta) => {
                delta.mode == DeltaTableWriteMode::Append
                    && delta.update_mode == DeltaTableUpdateMode::Cdc
            }
            _ => false,
        }
}

/// What a pipeline reports about an output connector that it can run as a
/// distributed connector (see [CoordinationStatus::distributable_outputs]).
///
/// This is empty for now.  Later versions can add what a connector needs from
/// its distribution, such as how to divide its output among the hosts, with
/// defaults that keep older coordinators and pipelines compatible.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DistributableOutput {}

/// `/coordination/input/choices` reply.
///
/// Maps from the name of each distributed input connector that needs a choice
/// (see `TransportConfig::needs_input_choice`) to the value that this host
/// chose for it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InputChoices {
    pub choices: BTreeMap<String, JsonValue>,
}

/// `/coordination/checkpoint/output_assignment` query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CheckpointOutputAssignmentQuery {
    /// The checkpoint, by its UUID.
    pub checkpoint: Uuid,
}

/// `/coordination/checkpoint/output_assignment` reply.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CheckpointOutputAssignment {
    /// The host that the checkpoint's activation assigned each output stream
    /// to (see [CoordinationActivate::output_assignment]), or `None` if the
    /// checkpoint recorded none, because it predates the record or the
    /// pipeline was not multihost.
    pub output_assignment: Option<BTreeMap<String, usize>>,
}

/// How the coordinator divides the input of a distributed input connector
/// among the hosts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InputDistribution {
    /// The ordinal of the connector's home host.
    ///
    /// This is the host that would have the connector if it were not
    /// distributed.  Unit 0 of the input goes to this host, unit 1 to the next
    /// host, and so on (see [InputShard::owner]).  Thus, a connector whose
    /// input has only one unit stays on its home host, and connectors whose
    /// inputs have few units go to different hosts.
    pub home: usize,
}

/// The part of a distributed input connector's input that one host reads.
///
/// A connector divides its input into numbered units, such as Kafka
/// partitions.  Each unit goes to exactly one host.
///
/// A connector can record its shard in its resume metadata, to detect a resume
/// on a host that reads a different shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputShard {
    /// The ordinal of this host, in `0..n_hosts`.
    host: usize,

    /// The number of hosts.
    n_hosts: usize,

    /// See [InputDistribution::home].  This is in `0..n_hosts`.
    home: usize,
}

impl InputShard {
    /// The only shard of a single-host pipeline.  It contains all of the
    /// input.
    pub const ALL: Self = Self {
        host: 0,
        n_hosts: 1,
        home: 0,
    };

    /// Returns the shard that host `host` of `n_hosts` reads under
    /// `distribution`, or an error if an ordinal is out of range.
    pub fn new(
        host: usize,
        n_hosts: usize,
        distribution: InputDistribution,
    ) -> Result<Self, String> {
        if host >= n_hosts {
            return Err(format!("host ordinal {host} is not less than {n_hosts}"));
        }
        if distribution.home >= n_hosts {
            return Err(format!(
                "home host ordinal {} is not less than {n_hosts}",
                distribution.home
            ));
        }
        Ok(Self {
            host,
            n_hosts,
            home: distribution.home,
        })
    }

    /// Returns the ordinal of this host.
    pub fn host(&self) -> usize {
        self.host
    }

    /// Returns the number of hosts that divide the input.
    pub fn n_hosts(&self) -> usize {
        self.n_hosts
    }

    /// Returns true if this host chooses the values that all of the hosts use
    /// (see [CoordinationActivate::input_choices]).
    pub fn is_leader(&self) -> bool {
        self.host == 0
    }

    /// Returns true if this host is the connector's home host (see
    /// [InputDistribution::home]).  A connector that has work that cannot be
    /// divided, such as following a Delta table's log, does it on this host.
    pub fn is_home(&self) -> bool {
        self.host == self.home
    }

    /// Returns the ordinal of the host that reads `unit`.
    pub fn owner(&self, unit: u64) -> usize {
        let n_hosts = self.n_hosts as u64;
        ((unit % n_hosts + self.home as u64) % n_hosts) as usize
    }

    /// Returns true if this host reads `unit`.
    pub fn contains(&self, unit: u64) -> bool {
        self.owner(unit) == self.host
    }
}

/// A step number.
pub type Step = u64;

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum StepAction {
    /// Wait for instructions from the coordinator.
    Idle,
    /// Wait for a triggering condition to occur, such as arrival of a
    /// sufficient amount of data on an input connector or if a transaction is
    /// committing.  If one does, execute a step.
    Trigger,
    /// Execute a step.
    Step,
}

/// `/coordination/step/status` update, streamed by pipeline to coordinator.
#[derive(Copy, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct StepStatus {
    /// The step that is running or will run next.
    pub step: Step,

    /// Current action.
    pub action: StepAction,

    /// Whether a transaction is open:
    ///
    /// - `None`: No transaction open or committing.
    ///
    /// - `Some(true)`: Transaction is open.
    ///
    /// - `Some(false)`: Transaction is committing.  The coordinator needs to
    ///   execute at least one more step to commit it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transaction_status: Option<bool>,

    /// If `action` is [StepAction::Idle], the number of input records that
    /// this host committed in the steps before `step`; otherwise, `None`.
    ///
    /// The input of a step commits when the step ends, except that the input
    /// of a transaction commits only when the transaction commits.  Thus, the
    /// input of an open transaction does not count yet.
    ///
    /// The coordinator adds up the counts that all of the hosts report for the
    /// same `step` to get the count for the whole pipeline.  A host that runs
    /// an older version does not report a count, so this is always `None` in
    /// the status that it sends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_committed_records: Option<u64>,

    /// The [StepRequest::seq] of the latest step request that the pipeline
    /// saw.  Once the pipeline reports a request's number, it does not start a
    /// step from an older request.
    ///
    /// This does not mean that the pipeline decided to stay idle for that
    /// request.  After the pipeline reports the number of a
    /// [StepAction::Trigger] request, it can still start the step from it, for
    /// example when input arrives.  Only a [StepAction::Idle] request keeps the
    /// pipeline from starting the step.  Thus, to cancel a step, the coordinator
    /// sends an [StepAction::Idle] request with a new number, then waits for
    /// the pipeline to report either that number or the step.
    ///
    /// `None` if the pipeline has not seen a request with a sequence
    /// number.  A pipeline without [CoordinationCapabilities::step_request_seq]
    /// always reports `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_seq: Option<u64>,
}

impl StepStatus {
    pub fn new(step: Step, action: StepAction, transaction_status: Option<bool>) -> Self {
        Self {
            step,
            action,
            transaction_status,
            total_committed_records: None,
            request_seq: None,
        }
    }

    /// Returns this status with `request_seq` set to `seq`.
    pub fn with_request_seq(self, seq: Option<u64>) -> Self {
        Self {
            request_seq: seq,
            ..self
        }
    }

    pub fn with_total_committed_records(self, total_committed_records: u64) -> Self {
        Self {
            total_committed_records: Some(total_committed_records),
            ..self
        }
    }

    pub fn is_triggered(&self, step: Step) -> bool {
        (self.step == step && self.action == StepAction::Step) || self.is_idle(step + 1)
    }
    pub fn is_idle(&self, step: Step) -> bool {
        self.step == step && self.action == StepAction::Idle
    }
}

/// `/coordination/step/request` request, sent by coordinator to pipeline to
/// control step behavior.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StepRequest {
    /// The action for the pipeline to take:
    ///
    /// - [Idle][]: Do not start a step.
    ///
    /// - [Trigger][]: Start a step if input arrives on an input endpoint or if
    ///   a transaction is committing.
    ///
    /// - [Step][]: Start a step.
    ///
    /// [Idle]: StepAction::Idle
    /// [Trigger]: StepAction::Trigger
    /// [Step]: StepAction::Step
    pub action: StepAction,

    /// The step to which `action` applies.
    ///
    /// `action` applies only if `step` is the pipeline's current step.
    /// Otherwise, the pipeline will not start a step.
    pub step: Step,

    /// Which input endpoints to use.
    ///
    /// This is not significant for [StepAction::Idle].
    pub inputs: StepInputs,

    /// The input connectors that the coordinator counts in the open
    /// transaction for this pipeline, if one is open.  A connector that
    /// requested a transaction does not flush input until it is in this set,
    /// because the coordinator may have decided to commit the open transaction
    /// without it.  The set differs from one pipeline to another (see the
    /// module documentation).
    ///
    /// `None` means that the coordinator predates this field.  Then a
    /// connector that requested a transaction flushes input as soon as any
    /// transaction is open.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_members: Option<BTreeSet<String>>,

    /// The coordinator's id for the open transaction, if one is open.  A
    /// pipeline reports it with each connector that it finishes in
    /// [TransactionCoordination::all_hosts_done], so that the coordinator can
    /// tell a report for the open transaction from one left over from an
    /// earlier transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_id: Option<TransactionId>,

    /// A number that the coordinator changes with each round of step
    /// requests.  The pipeline reports the number of the latest request that it
    /// saw in [StepStatus::request_seq].
    ///
    /// `None` means that the coordinator predates this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,

    /// The global floor `F` of each synchronized input connector (see the
    /// module documentation).  The pipeline admits only the records of such a
    /// connector that its floor allows.  A synchronized connector that is not
    /// in this map keeps the floor that it had, which starts as
    /// [InputFloor::NotReady].  A floor that is lower than the one that the
    /// connector has does not lower it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub input_floors: BTreeMap<String, InputFloor>,
}

impl StepRequest {
    pub fn new(step: Step, action: StepAction, inputs: StepInputs) -> Self {
        Self {
            step,
            action,
            inputs,
            transaction_members: None,
            transaction_id: None,
            seq: None,
            input_floors: BTreeMap::new(),
        }
    }

    /// Returns this request with `input_floors` set to `floors`.
    pub fn with_input_floors(self, floors: BTreeMap<String, InputFloor>) -> Self {
        Self {
            input_floors: floors,
            ..self
        }
    }

    /// Returns this request with `seq` set to `seq`.
    pub fn with_seq(self, seq: u64) -> Self {
        Self {
            seq: Some(seq),
            ..self
        }
    }

    /// Returns this request with `transaction_members` set to `members`.
    pub fn with_transaction_members(self, members: BTreeSet<String>) -> Self {
        Self {
            transaction_members: Some(members),
            ..self
        }
    }

    /// Returns this request with `transaction_id` set to `id`.
    pub fn with_transaction_id(self, id: Option<TransactionId>) -> Self {
        Self {
            transaction_id: id,
            ..self
        }
    }
    pub fn new_idle(step: Step) -> Self {
        Self::new(step, StepAction::Idle, StepInputs::All)
    }
}

/// The input endpoints to consider in a [StepRequest].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum StepInputs {
    /// Consider input arriving on any input endpoint to trigger a step.  For
    /// executing a step, use input from all the input endpoints.
    All,

    /// Consider input arriving only on input endpoints that are blocking a
    /// checkpoint to trigger a step.  For executing a step, use input only from
    /// input endpoints that are blocking a checkpoint.
    CheckpointBarriers,

    /// The pipeline is paused.  Allow only input arriving on HTTP input
    /// endpoints to trigger a step, and for executing a step, use input only
    /// from them.  While the pipeline is paused, they accept input only from
    /// requests with `force=true`.
    Paused,

    /// Do not consider any input as triggering a step.  For executing a step,
    /// do not use any input.
    ///
    /// This is for committing a transaction.
    None,
}

/// The ordering key of a record of a synchronized input connector.
///
/// A connector maps the value that orders its input, such as a timestamp, to
/// a key.  The map must be monotone: if one value is not greater than another,
/// then its key is not greater either.  It does not have to be exact: values
/// that map to the same key are admitted together.
///
/// The coordinator only compares keys.  All the hosts of a connector map keys
/// the same way, because they run the same program with the same connector
/// configuration.  Later versions can add variants, such as a byte string,
/// behind a new capability.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OrderKey {
    /// An unsigned integer key, such as a timestamp in microseconds.  A
    /// signed value maps to this with its sign bit flipped (see
    /// [OrderKey::from_i64]).
    U64(u64),
}

impl OrderKey {
    /// Returns the key for signed value `value`, ordered as `value` is.
    pub fn from_i64(value: i64) -> Self {
        Self::U64((value as u64) ^ (1 << 63))
    }
}

/// A floor on the keys of a synchronized input connector (see the module
/// documentation).
///
/// The variants are in increasing order.
#[derive(
    Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum InputFloor {
    /// Below every key.  A host reports this until it knows a floor, for
    /// example while one of its Kafka partitions has no records yet.
    #[default]
    NotReady,

    /// At this key.
    Key(OrderKey),

    /// Above every key.  A host reports this when it has no more input to
    /// admit, so that it does not hold back the others.
    Done,
}

impl InputFloor {
    /// Returns true if `key` is at or below this floor.
    pub fn admits(&self, key: &OrderKey) -> bool {
        match self {
            Self::NotReady => false,
            Self::Key(floor) => key <= floor,
            Self::Done => true,
        }
    }
}

/// `/coordination/input/floors` update, streamed by pipeline to coordinator.
///
/// Maps from the name of each synchronized input connector on this host to
/// the host's floor `f_h` for it (see the module documentation).  The
/// pipeline sends an update when a floor changes.  A connector that is not in
/// the map has floor [InputFloor::NotReady].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InputFloors {
    pub floors: BTreeMap<String, InputFloor>,
}

/// `/coordination/checkpoint/status`, streamed by pipeline to coordinator.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointCoordination {
    /// This pipeline can't checkpoint yet for the given reasons.  The problem
    /// is something other than the coordinator needing to step past a barrier
    /// or a transaction commit.
    Delayed(Vec<TemporarySuspendError>),

    /// This pipeline can't checkpoint yet for the given reasons.  The
    /// coordinator must run the pipeline for another step to help clear up the
    /// issue, either to step past a barrier or to complete a transaction
    /// commit.
    Barriers(Vec<TemporarySuspendError>),

    /// This pipeline is ready to write a checkpoint.
    Ready,

    /// This pipeline is writing a checkpoint.
    InProgress,

    /// Checkpoint failed.
    Error(String),

    /// The checkpoint is complete.
    Done,
}

/// `/coordination/transaction/status` update, streamed by pipeline to coordinator.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TransactionCoordination {
    /// Endpoints that want to join a transaction, with their optional labels.
    pub requests: HashMap<String, Option<String>>,

    /// The endpoints in `requests` whose transaction must contain the input
    /// of every host.
    ///
    /// Each host of a distributed input connector reads its own share of the
    /// input, and requests a transaction for it.  Some connectors need all of
    /// the shares in one transaction, for example to read a snapshot.  The
    /// hosts start and finish at different times, so a host can finish and
    /// withdraw its request before another host makes its request.  Without
    /// this field, the coordinator could then commit the transaction with
    /// only the first host's share.
    ///
    /// A pipeline that predates this field reports none.
    #[serde(default, skip_serializing_if = "HashSet::is_empty")]
    pub all_hosts: HashSet<String>,

    /// The endpoints from `all_hosts` that this host has finished in the
    /// current transaction: it made its request and then withdrew it.  The
    /// host reports an endpoint here until the transaction commits.  Each
    /// endpoint maps to the coordinator's id for the transaction in which the
    /// host finished it (see [StepRequest::transaction_id]), or to `None` if
    /// the host finished it outside a transaction that counted it, for
    /// example because it failed before it joined one.  An endpoint without
    /// an id stays here across commits, until a step request lists it as a
    /// member of the open transaction.  Then the host fills in that
    /// transaction's id.
    ///
    /// The coordinator keeps such an endpoint in the transaction until every
    /// host reports it here.  An endpoint stays here until the commit, so the
    /// coordinator sees it even if it misses some updates.  A request can
    /// appear and disappear between two updates.  The transaction id lets the
    /// coordinator ignore a report from an earlier transaction, which it can
    /// still see right after a commit, because each host's updates arrive
    /// separately.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    #[schema(value_type = Object)]
    pub all_hosts_done: HashMap<String, Option<TransactionId>>,
}

/// `/coordination/adhoc/catalog` reply.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdHocCatalog {
    pub tables: Vec<AdHocTable>,
}

/// One table in an [AdHocCatalog].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdHocTable {
    pub name: SqlIdentifier,
    pub materialized: bool,
    pub indexed: bool,
    pub schema: Schema,
    #[serde(default)]
    pub table_type: AdHocTableType,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdHocTableType {
    #[default]
    View,
    Table,
}

/// `/coordination/adhoc/scan` request.
///
/// The reply is a stream of undelimited Arrow IPC record batches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdHocScan {
    /// The step whose data is to be scanned.  The client must hold a lease on
    /// the step.
    pub step: Step,

    /// The worker within the step whose data is to be scanned.
    pub worker: usize,

    /// Table to scan.
    pub table: SqlIdentifier,

    /// Columnar projection.
    pub projection: Option<Vec<usize>>,
}

/// `/coordination/output/commit` request, from the part of a distributed output connector on
/// one host to the connector's leader on another host.
///
/// The part reports its output for every committed transaction, even with nothing to report, by
/// the step at which the transaction committed.  The leader commits the output of every part for
/// that step at once.  The reply comes after that commit: 200 OK if it succeeded, 409 Conflict
/// with the error if it failed, and another error if the leader is not ready, in which case the
/// part tries again.  A repeated report of a step does no harm.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutputPartReport {
    /// The name of the output connector.
    pub endpoint: String,

    /// The ordinal of the part's host.
    pub host: usize,

    /// The step at which the transaction committed.
    pub step: Step,

    /// The part's output, in a form that the connector defines.  `null` if `error` is set.
    pub payload: JsonValue,

    /// Set if the part failed to write its output for the step.  The leader then fails the
    /// step on every part, instead of committing the other parts' output without this part's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// `/coordination/labels/incomplete` reply, streamed from pipeline to coordinator.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Labels {
    /// All the labels on incomplete connectors.
    pub incomplete: HashSet<String>,
}

/// `/coordination/completion/status` reply, streamed from pipeline to coordinator.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    /// Number of steps whose input records have been processed to completion.
    ///
    /// A record is processed to completion if it has been processed by the DBSP engine and
    /// all outputs derived from it have been processed by all output connectors.
    ///
    /// # Interpretation
    ///
    /// This is a count, not a step number.  If `total_completed_steps` is 0, no
    /// steps have been processed to completion.  If `total_completed_steps >
    /// 0`, then the last step whose input records have been processed to
    /// completion is `total_completed_steps - 1`. A record that was ingested
    /// in step `n` is fully processed when `total_completed_steps > n`.
    #[serde(rename = "c")]
    pub total_completed_steps: Step,
}

/// `/coordination/restart` arguments.
///
/// This pipeline request restarts the pipeline process.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartArgs {
    /// The incarnation UUID of the pipeline process to restart.
    ///
    /// If this doesn't match the incarnation UUID of the running pipeline, then
    /// the request returns an error (since it has presumably already
    /// restarted).
    pub incarnation_uuid: Uuid,
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;

    use super::{
        CoordinationActivate, CoordinationCapabilities, CoordinationStatus, InputDistribution,
        InputFloor, InputFloors, InputShard, OrderKey, StepAction, StepRequest, StepStatus,
    };
    use crate::config::TransportConfig;
    use serde_json::json;

    proptest! {
        /// The map from signed values to keys keeps their order.
        #[test]
        fn signed_keys_keep_their_order(a: i64, b: i64) {
            prop_assert_eq!(OrderKey::from_i64(a).cmp(&OrderKey::from_i64(b)), a.cmp(&b));
        }

        /// A floor admits exactly the keys at or below it.
        #[test]
        fn floors_admit_keys_at_or_below_them(key: u64, floor: u64) {
            let key = OrderKey::U64(key);
            prop_assert!(!InputFloor::NotReady.admits(&key));
            prop_assert!(InputFloor::Done.admits(&key));
            prop_assert!(InputFloor::Key(key.clone()).admits(&key));
            let floor = InputFloor::Key(OrderKey::U64(floor));
            prop_assert_eq!(floor.admits(&key), InputFloor::Key(key) <= floor);
        }
    }

    /// The coordinator takes the minimum of the hosts' floors, so the order of
    /// the variants is part of the protocol.
    #[test]
    fn floors_are_ordered() {
        let key = |k| InputFloor::Key(OrderKey::U64(k));
        let ordered = [
            InputFloor::NotReady,
            key(0),
            key(5),
            key(u64::MAX),
            InputFloor::Done,
        ];
        assert!(ordered.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(
            [InputFloor::Done, key(7), key(3)].into_iter().min(),
            Some(key(3))
        );
        assert_eq!(
            [key(3), InputFloor::NotReady].into_iter().min(),
            Some(InputFloor::NotReady)
        );
    }

    /// The JSON form of floors is part of the protocol.
    #[test]
    fn floors_serialize_as_tagged_enums() {
        let floors = InputFloors {
            floors: BTreeMap::from([
                ("a".to_string(), InputFloor::NotReady),
                ("b".to_string(), InputFloor::Key(OrderKey::U64(5))),
                ("c".to_string(), InputFloor::Done),
            ]),
        };
        let expected = json!({"floors": {"a": "not_ready", "b": {"key": {"u64": 5}}, "c": "done"}});
        assert_eq!(serde_json::to_value(&floors).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<InputFloors>(expected).unwrap(),
            floors
        );

        let request = StepRequest::new_idle(5).with_input_floors(floors.floors.clone());
        let json = serde_json::to_value(&request).unwrap();
        assert_eq!(json["input_floors"]["b"], json!({"key": {"u64": 5}}));
        assert_eq!(
            serde_json::from_value::<StepRequest>(json).unwrap(),
            request
        );
    }

    /// A coordinator or pipeline that predates synchronized inputs must still
    /// interoperate: the missing fields mean "nothing is synchronized", and a
    /// new peer sends no new fields when nothing is synchronized.
    #[test]
    fn old_messages_have_no_synchronized_inputs() {
        let request: StepRequest = serde_json::from_value(json!({
            "action": "trigger",
            "step": 5,
            "inputs": "All",
        }))
        .unwrap();
        assert!(request.input_floors.is_empty());
        let request = serde_json::to_value(StepRequest::new_idle(5)).unwrap();
        assert!(request.get("input_floors").is_none(), "{request}");

        let activate: CoordinationActivate = serde_json::from_value(json!({
            "exchanges": [],
            "local_address": "127.0.0.1:1",
            "desired_status": "Paused",
            "checkpoint": null,
            "inputs": {},
            "output_assignment": {},
        }))
        .unwrap();
        assert!(activate.synchronized_inputs.is_empty());
        let activate = serde_json::to_value(&activate).unwrap();
        assert!(activate.get("synchronized_inputs").is_none(), "{activate}");

        let capabilities: CoordinationCapabilities = serde_json::from_value(json!({})).unwrap();
        assert!(!capabilities.synchronized_inputs);
        assert!(!capabilities.pull_resolved_checkpoint);
    }

    #[test]
    fn synchronizing_transports() {
        let kafka = |sync: bool| {
            TransportConfig::KafkaInput(
                serde_json::from_value(json!({
                    "topic": "t",
                    "bootstrap.servers": "localhost:9092",
                    "synchronize_partitions": sync,
                }))
                .unwrap(),
            )
        };
        let delta = |extra: serde_json::Value| {
            let mut config = json!({"uri": "memory://", "mode": "snapshot"});
            config
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            TransportConfig::DeltaTableInput(serde_json::from_value(config).unwrap())
        };
        let iceberg = |extra: serde_json::Value| {
            let mut config = json!({"mode": "snapshot"});
            config
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            TransportConfig::IcebergInput(serde_json::from_value(config).unwrap())
        };

        assert!(kafka(true).synchronizes_input());
        assert!(!kafka(false).synchronizes_input());
        assert!(delta(json!({"timestamp_column": "ts"})).synchronizes_input());
        assert!(!delta(json!({})).synchronizes_input());
        assert!(iceberg(json!({"timestamp_column": "ts"})).synchronizes_input());
        assert!(!iceberg(json!({})).synchronizes_input());
        assert!(!TransportConfig::EmptyInput.synchronizes_input());
    }

    fn shards(n_hosts: usize, home: usize) -> Vec<InputShard> {
        (0..n_hosts)
            .map(|host| InputShard::new(host, n_hosts, InputDistribution { home }).unwrap())
            .collect()
    }

    proptest! {
        /// Exactly one host reads each unit, and each host knows which one.
        #[test]
        fn each_unit_has_one_owner(
            (n_hosts, home) in (1usize..16).prop_flat_map(|n| (Just(n), 0..n)),
            units in prop::collection::vec(any::<u64>(), 0..64),
        ) {
            let shards = shards(n_hosts, home);
            for unit in units {
                let owner = shards[0].owner(unit);
                prop_assert!(owner < n_hosts);
                for shard in &shards {
                    prop_assert_eq!(shard.owner(unit), owner);
                    prop_assert_eq!(shard.contains(unit), shard.host == owner);
                }
            }
        }

        /// Consecutive units go to consecutive hosts, starting at the home
        /// host, so that `n` units occupy `min(n, n_hosts)` hosts.
        #[test]
        fn units_start_at_home(
            (n_hosts, home) in (1usize..16).prop_flat_map(|n| (Just(n), 0..n)),
            n_units in 0u64..40,
        ) {
            let shard = shards(n_hosts, home)[0];
            for unit in 0..n_units {
                prop_assert_eq!(shard.owner(unit), (home + unit as usize) % n_hosts);
            }
        }
    }

    /// Messages from a version without step request numbers have none, and
    /// messages without numbers leave out the fields, so that an older version
    /// can read them.
    #[test]
    fn step_request_seq_is_optional() {
        let request: StepRequest = serde_json::from_value(serde_json::json!({
            "action": "trigger",
            "step": 5,
            "inputs": "All",
        }))
        .unwrap();
        assert_eq!(request.seq, None);
        let status: StepStatus = serde_json::from_value(serde_json::json!({
            "step": 5,
            "action": "idle",
        }))
        .unwrap();
        assert_eq!(status.request_seq, None);
        let capabilities: CoordinationCapabilities =
            serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(!capabilities.step_request_seq);
        assert!(CoordinationCapabilities::current().step_request_seq);

        let request = serde_json::to_value(StepRequest::new_idle(5)).unwrap();
        assert!(request.get("seq").is_none(), "{request}");
        let status = serde_json::to_value(StepStatus::new(5, StepAction::Idle, None)).unwrap();
        assert!(status.get("request_seq").is_none(), "{status}");
    }

    /// Step request numbers survive a round trip.
    #[test]
    fn step_request_seq_round_trips() {
        let request = StepRequest::new_idle(5).with_seq(7);
        let json = serde_json::to_value(&request).unwrap();
        assert_eq!(json["seq"], 7);
        assert_eq!(
            serde_json::from_value::<StepRequest>(json).unwrap(),
            request
        );

        let status = StepStatus::new(5, StepAction::Idle, None).with_request_seq(Some(7));
        let json = serde_json::to_value(status).unwrap();
        assert_eq!(json["request_seq"], 7);
        let back: StepStatus = serde_json::from_value(json).unwrap();
        assert_eq!(back.request_seq, Some(7));
    }

    #[test]
    fn single_host_reads_everything() {
        for unit in [0, 1, 7, u64::MAX] {
            assert!(InputShard::ALL.contains(unit));
        }
    }

    #[test]
    fn out_of_range_ordinals_are_rejected() {
        assert!(InputShard::new(2, 2, InputDistribution { home: 0 }).is_err());
        assert!(InputShard::new(0, 2, InputDistribution { home: 2 }).is_err());
        assert!(InputShard::new(0, 0, InputDistribution { home: 0 }).is_err());
        assert!(InputShard::new(1, 2, InputDistribution { home: 1 }).is_ok());
    }

    /// A coordinator or pipeline that predates the distribution fields must
    /// still interoperate: the missing fields mean "no distributed inputs".
    #[test]
    fn old_messages_have_no_distribution() {
        let activate: CoordinationActivate = serde_json::from_value(serde_json::json!({
            "exchanges": [],
            "local_address": "127.0.0.1:1",
            "desired_status": "Paused",
            "checkpoint": null,
            "inputs": {},
            "output_assignment": {},
        }))
        .unwrap();
        assert_eq!(activate.input_distribution, BTreeMap::new());
        assert_eq!(activate.distributed_outputs, None);

        let status: CoordinationStatus = serde_json::from_value(serde_json::json!({
            "incarnation_uuid": "00000000-0000-0000-0000-000000000000",
            "status": {"Err": {
                "status_code": 503,
                "error": {"message": "x", "error_code": "y", "details": null},
            }},
        }))
        .unwrap();
        assert_eq!(status.capabilities, CoordinationCapabilities::default());
        assert_eq!(status.distributable_outputs, None);
        assert!(!status.capabilities.distributed_inputs);
        assert!(CoordinationCapabilities::current().distributed_inputs);
    }
}
