//! Dynamic scheduler.
//!
//! The dynamic scheduler picks the next circuit node to evaluate dynamically
//! based on three criteria:
//! 1. A node can only be evaluated after its predecessors.
//! 2. An async node can only be evaluated in a ready state (see
//!    [`Operator::ready`](`crate::circuit::operator_traits::Operator::ready`)).
//! 3. Pick a highest priority node among nodes that satisfy the first two
//!    conditions.
//!
//! The scheduler blocks when there are no runnable nodes instead of busy
//! waiting.
//!
//! # Design
//!
//! ## Tasks
//!
//! We model the scheduling problem as a set of tasks.  Each task represents a
//! node in the circuit along with some metadata.  At runtime, the scheduler
//! tracks for each task the number of predecessor nodes that are yet to be
//! scheduled, and, for async nodes, their ready status.  Once criteria 1 and 2
//! above are satisfied, the scheduler moves the task to the run queue.
//!
//! ## Run queue
//!
//! The run queue is organized as a priority queue, with the scheduler picking
//! one of the highest-priority runnable tasks to run next.  Priority assignment
//! is heuristic.
//!
//! ## Notification processing
//!
//! The scheduler relies on notifications to determine when an async operator
//! becomes ready.  In order to minimize expensive synchronization when
//! processing notifications, we adopt an approach inspired by RCU locks.  The
//! event notifier simply records each notification in a set and unparks the
//! scheduler thread. Whenever the runnable queue becomes empty, the scheduler
//! scans the ready set marking operators ready and moving them to the runnable
//! queue when necessary. If the runnable queue is still empty, the scheduler
//! thread parks itself waiting for the next ready notification.
//!
//! ## Transactions
//!
//! As commit time, the scheduler tracks the number of unflushed predecessors for
//! each operator and flushes the operator when the number reaches zero. Once all
//! operators have been flushed, the scheduler waits for all parallel workers to
//! complete flushing their circuit before declaring the transaction committed.

use std::{
    cell::{Ref, RefCell, RefMut},
    collections::{BTreeSet, HashMap, HashSet},
    panic,
    sync::{Arc, Mutex},
};

use crate::{
    Position,
    circuit::{
        Circuit, GlobalNodeId, NodeId,
        circuit_builder::{CircuitMetadata, Node},
        runtime::{Broadcast, Runtime},
        schedule::{
            CommitProgress, Error, Scheduler,
            util::{circuit_graph, ownership_constraints},
        },
        trace::SchedulerEvent,
    },
    profile::{ParkReason, ParkingFor},
};
use petgraph::algo::toposort;
use tokio::{select, sync::Notify, task::JoinSet};

#[derive(Debug)]
pub enum FlushState {
    /// The operator is waiting for all predecessors to be flushed.
    UnflushedDependencies(usize),
    /// `flush` has been called, but `flush_complete` hasn't yet returned
    /// `true`.
    Started(Option<Position>),
    /// Flush has been completed for the current transaction.
    Completed(Option<Position>),
}

/// A task is a unit of work scheduled by the dynamic scheduler.
/// It contains a reference to a node in the circuit and associated metadata.
struct Task {
    // Immutable fields (initialized once when preparing the scheduler).
    /// Circuit node to be scheduled.
    node_id: NodeId,

    /// The number of predecessors of the node in the circuit graph.
    /// All predecessors must be evaluated before the node can be evaluated.
    num_predecessors: usize,

    /// Successors of the node in the circuit graph.
    successors: Vec<NodeId>,

    /// `true` if this is an async node.  The node can only be evaluated in a
    /// ready state.
    is_async: bool,

    // Mutable fields reset on each step.
    /// Number of predecessors not yet evaluated.  Set to `num_predecessors`
    /// at the start of each step.
    unsatisfied_dependencies: usize,

    /// `true` if the async node is known to be in a ready state.  Always
    /// `true` for non-async nodes.
    is_ready: bool,

    /// Task has been scheduled (put on the run queue) in the current clock
    /// cycle.
    scheduled: bool,

    // Mutable fields reset on each transaction.
    flush_state: FlushState,
}

/// The set of async nodes for which the scheduler has received ready
/// notifications.
#[derive(Clone)]
struct Notifications {
    /// Nodes that received notifications.
    nodes: Arc<Mutex<HashSet<NodeId>>>,

    /// Notifier to wake up the scheduler thread when a notification arrives.
    notify: Arc<Notify>,
}

impl Notifications {
    fn new(size: usize) -> Self {
        Self {
            nodes: Arc::new(Mutex::new(HashSet::with_capacity(size))),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Add a new notification.
    fn notify(&self, node_id: NodeId) {
        self.nodes.lock().unwrap().insert(node_id);
        self.notify.notify_one();
    }

    /// Wait for at least one notification.
    async fn wait(&self) {
        self.notify.notified().await
    }
}

enum TransactionPhase {
    /// Started, but not yet committing.
    Started,

    /// Committing, but not yet complete.
    /// The value is the number of unflushed operators.
    Committing(usize),

    /// This scheduler, and all parallel workers have finished flushing
    /// all operators in the circuit.
    CommitComplete,
}

/// Dynamic scheduler internals.
struct Inner {
    // Immutable fields (initialized once when preparing the scheduler).
    /// Tasks that must be evaluated at each clock cycle.
    tasks: HashMap<NodeId, Task>,

    // Mutable fields.
    /// Ready notifications received while the scheduler was busy or sleeping.
    notifications: Notifications,

    /// Currently running tasks. Each task returns node id along with status,
    /// so that the scheduler can match it back to the circuit node.
    handles: JoinSet<(NodeId, Result<Option<Position>, Error>)>,

    /// True when the scheduler is waiting for at least one task to become ready.
    waiting: bool,

    transaction_phase: TransactionPhase,

    /// Used to synchronize commit completion and flush completion across all workers.
    ///
    /// This could be implemented using two separate consensus objects, but we combine them
    /// to reduce the number of communication cycles.
    ///
    /// The first bool is true if the commit is complete for the current transaction for
    /// the local circuit.
    ///
    /// The second bool is true if the circuit has received a flush request from the current
    /// _parent_ circuit transaction. Once all workers have completed the local transaction and
    /// report flush=true, the circuit can report is_flush_complete=true to the parent.
    global_commit_consensus: Broadcast<(bool, bool)>,

    /// Broadcast object used to exchange metadata with peers.
    metadata_broadcast: Broadcast<CircuitMetadata>,

    /// True if the next step must exchange metadata before it evaluates any
    /// operators: before the circuit's first step, and after a step that
    /// completes a transaction.
    ///
    /// Deferring the exchange from the end of a transaction's last step to the
    /// start of the next transaction's first step, after
    /// [`Operator::start_transaction`](crate::circuit::operator_traits::Operator::start_transaction)
    /// has run on every worker, lets that first step see the metadata that
    /// operators publish in `start_transaction`, without an extra exchange.
    exchange_metadata_before_step: bool,

    flush_state: bool,
}

impl Inner {
    /// Called when task `node_id` has completed to update unsatisfied dependencies of
    /// all successors and spawn any tasks that are ready to run.
    fn schedule_successors<C>(&mut self, circuit: &C, node_id: NodeId, flush_complete: bool)
    where
        C: Circuit,
    {
        // Don't use iterator, as we will borrow `tasks` again below.
        for i in 0..self.tasks[&node_id].successors.len() {
            let succ_id = self.tasks[&node_id].successors[i];
            debug_assert!(self.tasks.contains_key(&succ_id));
            let successor = self.tasks.get_mut(&succ_id).unwrap();
            debug_assert_ne!(successor.unsatisfied_dependencies, 0);
            successor.unsatisfied_dependencies -= 1;
            if flush_complete {
                let FlushState::UnflushedDependencies(n) = &mut successor.flush_state else {
                    panic!(
                        "Internal scheduler error: node {node_id} is in state {:?} while it still has unflushed dependencies",
                        successor.flush_state
                    );
                };
                debug_assert!(*n > 0);
                *n -= 1;
            }
            if successor.unsatisfied_dependencies == 0 && successor.is_ready {
                self.spawn_task(circuit, succ_id);
            }
        }
    }

    /// Process and dequeue new notifications.
    fn process_notifications<C>(&mut self, circuit: &C)
    where
        C: Circuit,
    {
        // Don't hold the mutex during iteration below to avoid reentering the lock.
        let mut nodes = std::mem::take(&mut *self.notifications.nodes.lock().unwrap());

        // False positive via rust-clippy/#8963
        #[allow(unknown_lints)]
        #[allow(clippy::significant_drop_in_scrutinee)]
        for id in nodes.drain() {
            let task = self.tasks.get_mut(&id).unwrap();
            debug_assert!(task.is_async);

            // Ignore duplicate notifications.
            if task.is_ready {
                continue;
            }

            // Ignore spurious notifications.
            if circuit.ready(id) {
                task.is_ready = true;

                let node_id = task.node_id;

                // We can see a notification for an already scheduled task
                // indicating that it's become ready again.
                // This notification should take effect at the next clock
                // cycle.
                if task.unsatisfied_dependencies == 0 && !task.scheduled {
                    self.spawn_task(circuit, node_id);
                }
            }
        }
    }

    /// Creates the scheduler internals for `circuit`.
    ///
    /// # Arguments
    ///
    /// * `circuit` - the circuit to schedule.
    /// * `active_nodes` - the nodes to schedule, or `None` to schedule all of
    ///   the nodes of `circuit`.
    /// * `previous` - the internals that the new ones replace, if any.  The new
    ///   internals take over their broadcasts instead of creating new ones,
    ///   because preparing a scheduler again must not create exchanges (see
    ///   [`Scheduler::prepare`]).
    ///
    /// # Returns
    ///
    /// The new internals, or an error if `circuit` cannot be scheduled.
    fn prepare<C>(
        circuit: &C,
        active_nodes: Option<&BTreeSet<NodeId>>,
        previous: Option<Inner>,
    ) -> Result<Self, Error>
    where
        C: Circuit,
    {
        let nodes = active_nodes
            .map(|nodes| nodes.iter().cloned().collect::<BTreeSet<_>>())
            .unwrap_or_else(|| BTreeSet::from_iter(circuit.node_ids()));

        // Check that ownership constraints don't introduce cycles.
        let mut g: petgraph::prelude::GraphMap<NodeId, (), petgraph::Directed> =
            circuit_graph(circuit);

        // println!("g: {g:#?}");

        let extra_constraints = ownership_constraints(circuit)?;

        for (from, to) in extra_constraints.iter() {
            g.add_edge(*from, *to, ());
        }

        // `toposort` fails if the graph contains cycles.
        toposort(&g, None).map_err(|e| Error::CyclicCircuit {
            node_id: GlobalNodeId::child_of(circuit, e.node_id()),
        })?;

        let num_nodes = nodes.len();
        let mut successors: HashMap<NodeId, Vec<NodeId>> = HashMap::with_capacity(num_nodes);
        let mut predecessors: HashMap<NodeId, Vec<NodeId>> = HashMap::with_capacity(num_nodes);
        circuit.edges().iter().for_each(|edge| {
            if let Some(stream) = &edge.stream {
                // println!("clearing consumer count for stream {}", stream.stream_id());
                stream.clear_consumer_count();
            }
        });

        for edge in circuit.edges().iter() {
            if nodes.contains(&edge.to) && nodes.contains(&edge.from) {
                successors.entry(edge.from).or_default().push(edge.to);

                predecessors.entry(edge.to).or_default().push(edge.from);
                if let Some(stream) = &edge.stream {
                    // println!(
                    //     "Registering {} as consumer for stream {}",
                    //     edge.to,
                    //     stream.stream_id()
                    // );
                    stream.register_consumer();
                }
            }
        }

        // Add ownership constraints to the graph.
        for (from, to) in extra_constraints.into_iter() {
            if nodes.contains(&to) && nodes.contains(&from) {
                successors.entry(from).or_default().push(to);
                predecessors.entry(to).or_default().push(from);
            }
        }

        let mut tasks = HashMap::new();
        let mut num_async_nodes = 0;

        for &node_id in nodes.iter() {
            let num_predecessors = predecessors.entry(node_id).or_default().len();

            let is_async = circuit.is_async_node(node_id);
            if is_async {
                num_async_nodes += 1;
            }

            tasks.insert(
                node_id,
                Task {
                    node_id,
                    num_predecessors,
                    successors: successors.entry(node_id).or_default().clone(),
                    is_async,
                    unsatisfied_dependencies: num_predecessors,
                    is_ready: !is_async,
                    scheduled: false,
                    flush_state: FlushState::UnflushedDependencies(num_predecessors),
                },
            );
        }

        let (global_commit_consensus, metadata_broadcast) = match previous {
            Some(previous) => (
                previous.global_commit_consensus,
                previous.metadata_broadcast,
            ),
            None => (
                Broadcast::new("global commit consensus"),
                Broadcast::new("metadata"),
            ),
        };

        let scheduler = Self {
            tasks,
            notifications: Notifications::new(num_async_nodes),
            handles: JoinSet::new(),
            waiting: false,
            transaction_phase: TransactionPhase::CommitComplete,
            global_commit_consensus,
            metadata_broadcast,
            exchange_metadata_before_step: true,
            flush_state: false,
        };

        // Setup scheduler callbacks.
        for &node_id in nodes.iter() {
            if circuit.is_async_node(node_id) {
                let notifications = scheduler.notifications.clone();
                circuit.register_ready_callback(
                    node_id,
                    Box::new(move || notifications.notify(node_id)),
                );

                // Since we missed any earlier notifications, generate one for
                // each ready node.
                if circuit.ready(node_id) {
                    scheduler.notifications.notify(node_id);
                }
            }
        }

        if circuit.root_scope() == 0 {
            circuit.balancer().prepare(circuit, active_nodes);
        }

        Ok(scheduler)
    }

    fn commit_complete(&self) -> bool {
        matches!(self.transaction_phase, TransactionPhase::CommitComplete)
    }

    fn transaction_started(&self) -> bool {
        matches!(self.transaction_phase, TransactionPhase::Started)
    }

    fn transaction_in_progress(&self) -> bool {
        matches!(
            self.transaction_phase,
            TransactionPhase::Started | TransactionPhase::Committing(_)
        )
    }

    /// Spawn a tokio task to evaluate `node_id`.
    fn spawn_task<C>(&mut self, circuit: &C, node_id: NodeId)
    where
        C: Circuit,
    {
        let task = self.tasks.get_mut(&node_id).unwrap();
        debug_assert_eq!(task.unsatisfied_dependencies, 0);
        debug_assert!(task.is_ready);
        debug_assert!(!task.scheduled);

        task.scheduled = true;

        if self.handles.is_empty() && self.waiting {
            self.waiting = false;
            circuit.log_scheduler_event(&SchedulerEvent::wait_end(circuit.global_id()));
        }

        let circuit = circuit.clone();

        let committing = matches!(self.transaction_phase, TransactionPhase::Committing(_));

        if committing && matches!(task.flush_state, FlushState::UnflushedDependencies(0)) {
            circuit.flush_node(node_id);
            task.flush_state = FlushState::Started(None);
        }

        self.handles.spawn_local(async move {
            let result = circuit.eval_node(node_id).await;
            (node_id, result)
        });
    }

    async fn abort(&mut self) {
        // Wait for all started tasks to abort.
        // TODO: we could use self.handles.abort_all() instead to terminate any slow (or stuck),
        // IO operations, but that requires all operators to handle cancellation gracefully.
        while !self.handles.is_empty() {
            let _ = self.handles.join_next().await;
        }
    }

    fn start_transaction<C>(&mut self, circuit: &C)
    where
        C: Circuit,
    {
        // Reset unflushed dependencies.
        for task in self.tasks.values_mut() {
            task.flush_state = FlushState::UnflushedDependencies(task.num_predecessors);
        }
        self.transaction_phase = TransactionPhase::Started;

        for node_id in self.tasks.keys() {
            circuit.map_local_node_mut(*node_id, &mut |node: &mut dyn Node| {
                node.start_transaction()
            });
        }

        if circuit.root_scope() == 0 {
            circuit.balancer().start_transaction();
        }
    }

    fn start_commit_transaction(&mut self) -> Result<(), Error> {
        if !self.transaction_started() {
            return Err(Error::CommitWithoutTransaction);
        }
        self.transaction_phase = TransactionPhase::Committing(self.tasks.len());

        Ok(())
    }

    fn is_commit_complete(&self) -> bool {
        self.commit_complete()
    }

    fn commit_progress(&self) -> CommitProgress {
        let mut commit_progress = CommitProgress::new();

        for (node_id, task) in self.tasks.iter() {
            match &task.flush_state {
                FlushState::UnflushedDependencies(_) => commit_progress.add_remaining(*node_id),
                FlushState::Completed(progress) => {
                    commit_progress.add_completed(*node_id, progress.clone())
                }
                FlushState::Started(progress) => {
                    commit_progress.add_in_progress(*node_id, progress.clone())
                }
            }
        }
        // if Runtime::worker_index() == 0 {
        //     println!(
        //         "{}",
        //         serde_json::to_string(&circuit.metadata_exchange().get_global_metadata()).unwrap()
        //     );
        // }

        commit_progress
    }

    async fn exchange_metadata<C>(&mut self, circuit: &C) -> Result<(), Error>
    where
        C: Circuit,
    {
        if circuit.root_scope() != 0 {
            return Ok(());
        }

        let metadata = circuit.metadata_exchange().local_metadata();
        let global_metadata = self.metadata_broadcast.collect(metadata).await?;
        circuit
            .metadata_exchange()
            .set_global_metadata(global_metadata);
        Ok(())
    }

    fn flush(&mut self) {
        self.flush_state = true;
    }

    fn is_flush_complete(&self) -> bool {
        !self.flush_state
    }

    async fn step<C>(&mut self, circuit: &C) -> Result<(), Error>
    where
        C: Circuit,
    {
        if !self.transaction_in_progress() {
            return Err(Error::StepWithoutTransaction);
        }

        circuit.log_scheduler_event(&SchedulerEvent::step_start(circuit.global_id()));

        if self.exchange_metadata_before_step {
            self.exchange_metadata_before_step = false;
            self.exchange_metadata(circuit).await?;
            if circuit.root_scope() == 0 {
                circuit.balancer().update_metadata();
            }
        }
        if circuit.root_scope() == 0 {
            circuit.balancer().start_step();
        }
        let result = self.do_step(circuit).await;

        if let TransactionPhase::Committing(unflushed_operators) = &self.transaction_phase {
            let statuses = self
                .global_commit_consensus
                .collect((*unflushed_operators == 0, self.flush_state))
                .await?;

            let commit_complete = statuses
                .iter()
                .all(|(commit_complete, _flush_complete)| *commit_complete);

            if commit_complete {
                self.transaction_phase = TransactionPhase::CommitComplete;
                let flush_complete = statuses
                    .iter()
                    .all(|(_commit_complete, flush_complete)| *flush_complete);
                if flush_complete {
                    self.flush_state = false;
                }

                if circuit.root_scope() == 0 {
                    circuit.balancer().transaction_committed();
                }
            }
        }

        // Exchange metadata with peers, unless this step completed the
        // transaction: then the next step starts a new transaction and
        // exchanges metadata first (see `exchange_metadata_before_step`).
        // Every worker reaches the same decision, because the commit consensus
        // above is global.
        if self.commit_complete() {
            self.exchange_metadata_before_step = true;
        } else {
            self.exchange_metadata(circuit).await?;
            if circuit.root_scope() == 0 {
                circuit.balancer().update_metadata();
            }
        }

        circuit.log_scheduler_event(&SchedulerEvent::step_end(circuit.global_id()));
        if self.commit_complete() {
            circuit.tick();
        }
        result
    }

    async fn do_step<C>(&mut self, circuit: &C) -> Result<(), Error>
    where
        C: Circuit,
    {
        let mut completed_tasks = 0;
        self.waiting = false;

        // Special case: empty circuit.
        if self.tasks.is_empty() {
            return Ok(());
        }

        let mut spawn = Vec::with_capacity(self.tasks.len());

        // Reset unsatisfied dependencies, initialize runnable queue.
        for task in self.tasks.values_mut() {
            task.unsatisfied_dependencies = task.num_predecessors;
            task.scheduled = false;

            if task.unsatisfied_dependencies == 0 && task.is_ready {
                spawn.push(task.node_id);
            }
        }

        for node_id in spawn.into_iter() {
            self.spawn_task(circuit, node_id);
        }

        loop {
            // Tell the park hook which of the two waits this is: for an
            // operator already running to make progress, or for an asynchronous
            // operator to signal that it can run at all.
            let _parked = ParkingFor::new(if self.handles.is_empty() {
                ParkReason::Scheduler
            } else {
                ParkReason::OperatorPending
            });

            select! {
                ret = self.handles.join_next(), if !self.handles.is_empty() => {
                    completed_tasks += 1;

                    // The !self.handles.is_empty() check above should guarantee that this
                    // cannot be None.
                    let result = ret.expect("JoinSet::join_next returned None on a non-empty join set.");

                    let (node_id, task_result) = match result {
                        Err(error) => {
                            self.abort().await;
                            if error.is_panic() {
                                // Give our panic handler a chance to handle this.
                                panic::resume_unwind(error.into_panic());
                            } else {
                                return Err(Error::TokioError { error: error.to_string() });
                            }
                        },
                        Ok(result) => result
                    };

                    if self.tasks[&node_id].is_async {
                        self.tasks.get_mut(&node_id).unwrap().is_ready = false;
                    }

                    let progress = match task_result {
                        Ok(progress) => progress,
                        Err(e) => {
                            self.abort().await;
                            return Err(e);
                        }
                    };

                    if Runtime::kill_in_progress() {
                        self.abort().await;
                        return Err(Error::Killed);
                    }

                    let flush_complete = match &mut self.tasks.get_mut(&node_id).unwrap().flush_state {
                        flush_state@FlushState::Started(_) if circuit.is_flush_complete(node_id) => {
                            *flush_state = FlushState::Completed(progress);
                            let TransactionPhase::Committing(ref mut unflushed_operators) = self.transaction_phase else {
                                panic!("Internal scheduler error: flush called while not committing");
                            };
                            *unflushed_operators -= 1;
                            true
                        }
                        FlushState::Started(prog) => {
                            *prog = progress;
                            false
                        }
                        _ => false
                    };

                    // Are we done?
                    debug_assert!(completed_tasks <= self.tasks.len());
                    if completed_tasks == self.tasks.len() {
                        return Ok(());
                    }

                    // Spawn any new tasks that are now ready to run.
                    self.schedule_successors(circuit, node_id, flush_complete);

                    // No tasks are ready to run -- account any time until we have something to run as wait time
                    if self.handles.is_empty() {
                        self.waiting = true;
                        circuit.log_scheduler_event(
                            &SchedulerEvent::wait_start(circuit.global_id()));
                    }
                }
                _ = self.notifications.wait() => {
                    self.process_notifications(circuit);
                }
            }
        }
    }
}

pub struct DynamicScheduler(Option<RefCell<Inner>>);

impl DynamicScheduler {
    fn inner(&self) -> Ref<'_, Inner> {
        self.0
            .as_ref()
            .expect("DynamicScheduler: prepare() must be called before running the circuit")
            .borrow()
    }

    fn inner_mut(&self) -> RefMut<'_, Inner> {
        self.0
            .as_ref()
            .expect("DynamicScheduler: prepare() must be called before running the circuit")
            .borrow_mut()
    }
}

impl Scheduler for DynamicScheduler {
    fn new() -> Self {
        Self(None)
    }

    fn prepare<C>(&mut self, circuit: &C, nodes: Option<&BTreeSet<NodeId>>) -> Result<(), Error>
    where
        C: Circuit,
    {
        let previous = self.0.take().map(RefCell::into_inner);
        self.0 = Some(RefCell::new(Inner::prepare(circuit, nodes, previous)?));
        Ok(())
    }

    async fn start_transaction<C>(&self, circuit: &C) -> Result<(), Error>
    where
        C: Circuit,
    {
        let inner = &mut *self.inner_mut();

        inner.start_transaction(circuit);

        Ok(())
    }

    #[allow(clippy::await_holding_refcell_ref)]
    async fn step<C>(&self, circuit: &C) -> Result<(), Error>
    where
        C: Circuit,
    {
        let inner = &mut *self.inner_mut();

        inner.step(circuit).await
    }

    fn start_commit_transaction(&self) -> Result<(), Error> {
        self.inner_mut().start_commit_transaction()
    }

    fn is_commit_complete(&self) -> bool {
        self.inner().is_commit_complete()
    }

    fn commit_progress(&self) -> super::CommitProgress {
        self.inner().commit_progress()
    }

    fn flush(&self) {
        self.inner_mut().flush();
    }

    fn is_flush_complete(&self) -> bool {
        self.inner().is_flush_complete()
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use std::{borrow::Cow, cell::RefCell, collections::BTreeSet, rc::Rc};

    use serde_json::{Value, json};

    use crate::{
        Circuit, RootCircuit, Runtime,
        circuit::{
            CircuitBase, GlobalNodeId, NodeId, Scope,
            circuit_builder::MetadataExchange,
            operator_traits::{Operator, SinkOperator},
        },
        operator::Generator,
        utils::test::{init_test_logger, multihost::run_on_hosts},
    };

    /// Publishes the number of the current transaction as its metadata in
    /// `start_transaction`, and records the metadata of every worker as this
    /// worker sees it in the first step of each transaction.
    struct TransactionProbe {
        metadata_exchange: MetadataExchange,
        node_id: Option<NodeId>,
        transaction: u64,
        first_step: bool,

        /// For each transaction, the metadata seen in its first step.
        seen: Rc<RefCell<Vec<Vec<Option<Value>>>>>,
    }

    impl Operator for TransactionProbe {
        fn name(&self) -> Cow<'static, str> {
            Cow::from("TransactionProbe")
        }

        fn init(&mut self, global_id: &GlobalNodeId) {
            self.node_id = global_id.local_node_id();
        }

        fn fixedpoint(&self, _scope: Scope) -> bool {
            true
        }

        fn start_transaction(&mut self) {
            self.transaction += 1;
            self.first_step = true;
            self.metadata_exchange
                .set_local_operator_metadata(self.node_id.unwrap(), json!(self.transaction));
        }
    }

    impl SinkOperator<usize> for TransactionProbe {
        async fn eval(&mut self, _input: &usize) {
            if self.first_step {
                self.first_step = false;
                let seen = self
                    .metadata_exchange
                    .get_global_operator_metadata(self.node_id.unwrap());
                self.seen.borrow_mut().push(seen);
            }
        }
    }

    /// Runs transactions on this worker's copy of a circuit that contains a
    /// [TransactionProbe], and checks that the first step of each transaction
    /// sees the transaction number that every worker published when it
    /// started the transaction.
    ///
    /// Odd transactions take steps before they start committing; even ones
    /// start committing at once, so that their first step is also a commit
    /// step.
    ///
    /// # Arguments
    ///
    /// None.  The worker's runtime determines the number of workers.
    ///
    /// # Returns
    ///
    /// Nothing.  Panics if a first step sees any other metadata.
    fn check_first_step_metadata() {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let (circuit, ()) = RootCircuit::build({
            let seen = seen.clone();
            move |circuit| {
                let source = circuit.add_source(Generator::new(|| 0usize));
                circuit.add_sink(
                    TransactionProbe {
                        metadata_exchange: circuit.metadata_exchange().clone(),
                        node_id: None,
                        transaction: 0,
                        first_step: false,
                        seen,
                    },
                    &source,
                );
                Ok(())
            }
        })
        .unwrap();

        for transaction in 1..=8u64 {
            if transaction % 2 == 0 {
                circuit.transaction().unwrap();
            } else {
                circuit.start_transaction().unwrap();
                circuit.step().unwrap();
                circuit.step().unwrap();
                circuit.start_commit_transaction().unwrap();
                while !circuit.is_commit_complete() {
                    circuit.step().unwrap();
                }
            }
            let expected = vec![Some(json!(transaction)); Runtime::num_workers()];
            assert_eq!(
                seen.borrow().get(transaction as usize - 1),
                Some(&expected),
                "worker {} in transaction {transaction}",
                Runtime::worker_index()
            );
        }
    }

    /// The first step of a transaction sees the metadata that every worker
    /// published in `start_transaction`, with all workers on one host.
    #[test]
    fn first_step_sees_start_transaction_metadata() {
        init_test_logger();
        for workers in [1, 2, 4] {
            run_on_hosts(workers, 1, check_first_step_metadata);
        }
    }

    /// Like [first_step_sees_start_transaction_metadata], with the workers
    /// spread over several hosts.
    #[test]
    #[cfg_attr(miri, ignore)]
    fn first_step_sees_start_transaction_metadata_multihost() {
        init_test_logger();
        for (workers, hosts) in [(2, 2), (4, 2), (3, 3)] {
            run_on_hosts(workers, hosts, check_first_step_metadata);
        }
    }

    /// Builds this worker's copy of a circuit and prepares its scheduler
    /// again, first for part of the circuit and then for all of it, as a
    /// bootstrap does.  Checks that neither preparation creates an exchange,
    /// and runs a transaction after each one.
    ///
    /// Every exchange takes its ID from [Runtime::sequence_next], so the check
    /// is that a preparation takes no ID from it.
    ///
    /// # Arguments
    ///
    /// None.  The runtime must have more than one worker, because with one
    /// worker the scheduler creates no exchanges.
    ///
    /// # Returns
    ///
    /// Nothing.  Panics if a preparation creates an exchange.
    fn check_prepare_again_creates_no_exchanges() {
        let runtime = Runtime::runtime().unwrap();
        let before_build = runtime.sequence_next();
        let (mut handle, source) = RootCircuit::build(|circuit| {
            let source = circuit.add_source(Generator::new(|| 0usize));
            source.inspect(|_| ());
            Ok(source.local_node_id())
        })
        .unwrap();

        // Building the circuit prepares the scheduler for the first time,
        // which creates its broadcasts.  Each one takes an ID, as a broadcast
        // that a later preparation created would.
        assert!(
            runtime.sequence_next() > before_build + 1,
            "worker {}: the scheduler's broadcasts took no IDs",
            Runtime::worker_index()
        );

        for nodes in [Some(BTreeSet::from([source])), None] {
            let before = runtime.sequence_next();
            handle
                .executor
                .prepare(&handle.circuit, nodes.as_ref())
                .unwrap();

            // Each read takes one ID.
            assert_eq!(
                runtime.sequence_next(),
                before + 1,
                "worker {}: preparing the scheduler again took an ID",
                Runtime::worker_index()
            );
            handle.transaction().unwrap();
        }
    }

    /// Preparing a scheduler again creates no exchanges.
    #[test]
    fn prepare_again_creates_no_exchanges() {
        init_test_logger();
        run_on_hosts(2, 1, check_prepare_again_creates_no_exchanges);
    }
}
