//! Built-in profiling capabilities.

use crate::{
    RootCircuit, Runtime,
    circuit::{
        GlobalNodeId,
        circuit_builder::{CircuitBase, Node},
        metadata::{
            BACKGROUND_CACHE_OCCUPANCY, CIRCUIT_CPU_TIME_SECONDS, CIRCUIT_IDLE_TIME_SECONDS,
            CIRCUIT_METRICS, CIRCUIT_NONBLOCKING_PERCENT, CIRCUIT_RUNTIME_ELAPSED_SECONDS,
            CIRCUIT_RUNTIME_SECONDS, CIRCUIT_WAIT_BY_REASON_SECONDS, CIRCUIT_WAIT_TIME_SECONDS,
            CircuitMetric, FOREGROUND_CACHE_OCCUPANCY, INVOCATIONS_COUNT, MetaItem, MetricId,
            MetricReading, OperatorMeta, RUNTIME_NONBLOCKING_PERCENT, RUNTIME_PERCENT,
            RUNTIME_SECONDS, SPINE_STORAGE_SIZE_BYTES, STEPS_COUNT, USED_MEMORY_BYTES,
        },
    },
    monitor::TraceMonitor,
};
use feldera_buffer_cache::ThreadType;
use feldera_types::circuit_profile::Graph;
use serde::Serialize;
use size_of::HumanBytes;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    io::Write as IoWrite,
    time::Duration,
};
use zip::{ZipWriter, write::SimpleFileOptions};

pub(crate) mod clock;
mod cpu;
mod host;
pub use cpu::{BlockingFor, CPUProfiler, ParkReason, ParkingFor, RuntimeIdle};
#[cfg(test)]
pub(crate) use cpu::{current_park_reason, current_runtime_idle};
pub use host::HostProfile;

/// Rudimentary circuit profiler.
///
/// Records circuit topology, operator metadata, and optionally CPU usage.
pub struct Profiler {
    cpu_profiler: CPUProfiler,
    monitor: TraceMonitor,
    circuit: RootCircuit,
}

/// Runtime profile of an individual DBSP worker thread.
#[derive(Clone, Default, Debug, Serialize)]
pub struct WorkerProfile {
    metadata: HashMap<GlobalNodeId, OperatorMeta>,
}

impl WorkerProfile {
    fn new(metadata: HashMap<GlobalNodeId, OperatorMeta>) -> Self {
        Self { metadata }
    }

    /// Returns the profile for a specific attribute.
    ///
    /// The returned hashmap contains id's of nodes that have the specified
    /// attribute along with the value of the attribute.
    pub fn attribute_profile(&self, attr: &MetricId) -> HashMap<GlobalNodeId, MetaItem> {
        let mut result = HashMap::new();

        for (id, meta) in self.metadata.iter() {
            if let Some(item) = meta.get(attr.clone()) {
                result.insert(id.clone(), item);
            }
        }

        result
    }

    /// Returns the profile for a specific attribute of type
    /// [`MetaItem::Bytes`].
    ///
    /// Fails if the profile contains an attribute with the specified name and a
    /// type that is different from [`MetaItem::Bytes`].  On error, returns
    /// the value of the attribute that caused the failure.
    pub fn attribute_profile_as_bytes(
        &self,
        attr: &MetricId,
    ) -> Result<HashMap<GlobalNodeId, HumanBytes>, MetaItem> {
        let mut result = HashMap::new();

        for (id, meta) in self.attribute_profile(attr).into_iter() {
            if let MetaItem::Bytes(bytes) = meta {
                result.insert(id, bytes);
            } else {
                return Err(meta);
            }
        }
        Ok(result)
    }

    /// Returns the sum of values of an attribute of type [`MetaItem::Bytes`]
    /// across all nodes.
    ///
    /// Fails if the profile contains an attribute with the specified name and a
    /// type that is different from [`MetaItem::Bytes`].  On error, returns
    /// the value of the attribute that caused the failure.
    pub fn attribute_total_as_bytes(&self, attr: &MetricId) -> Result<HumanBytes, MetaItem> {
        Ok(HumanBytes::new(
            self.attribute_profile_as_bytes(attr)?
                .into_iter()
                .fold(0u64, |acc, (_, item)| acc + item.bytes),
        ))
    }

    /// Returns the sum of values of an attribute of type [`MetaItem::Count`]
    /// across all nodes, including entries with labels.
    ///
    /// Fails if the profile contains an attribute with the specified name and a
    /// type that is different from [`MetaItem::Count`].  On error, returns
    /// the value of the attribute that caused the failure.
    pub fn attribute_total_as_count(&self, attr: &MetricId) -> Result<usize, MetaItem> {
        let mut acc = 0;
        for meta in self.metadata.values() {
            for ((metric_id, _labels), value) in meta.iter() {
                if metric_id == attr {
                    if let MetaItem::Count(count) = value {
                        acc += *count;
                    } else {
                        return Err(value.clone());
                    }
                }
            }
        }
        Ok(acc)
    }

    /// Returns the total number of bytes used by all stateful operators.
    pub fn total_used_bytes(&self) -> Result<HumanBytes, MetaItem> {
        self.attribute_total_as_bytes(&USED_MEMORY_BYTES)
    }

    pub fn merge(&mut self, other: &Self) {
        for (id, dst) in self.metadata.iter_mut() {
            if let Some(src) = other.metadata.get(id) {
                dst.merge(src);
            }
        }
    }

    pub fn get_node_profile(&self, global_node_id: &GlobalNodeId) -> Option<&OperatorMeta> {
        self.metadata.get(global_node_id)
    }
}

/// Runtime profiles collected from all DBSP worker threads.
/// This also includes the circuit graph.
#[derive(Debug, Serialize)]
pub struct DbspProfile {
    pub metrics: &'static [CircuitMetric],
    pub worker_profiles: Vec<WorkerProfile>,
    /// The hosts that ran `worker_profiles`: one in a pipeline's profile, and
    /// every host that answered in the coordinator's combined profile.
    pub hosts: Vec<HostProfile>,
    pub graph: Option<Graph>,
}

/// Writes a [`DbspProfile`] document as JSON.
pub use feldera_types::circuit_profile::ProfileJsonWriter;

impl DbspProfile {
    pub fn new(worker_profiles: Vec<WorkerProfile>, graph: Option<Graph>) -> Self {
        Self {
            metrics: &CIRCUIT_METRICS,
            worker_profiles,
            hosts: Vec::new(),
            graph,
        }
    }

    /// Serialize the profile as a JSON string
    pub fn as_json(&self) -> String {
        serde_json::to_string(self).unwrap()
    }

    /// Encode the profile as JSON and then zip
    pub fn as_json_zip(&self) -> Vec<u8> {
        let json = self.as_json();
        let json = json.as_bytes();

        let mut zip = ZipWriter::new(std::io::Cursor::new(Vec::with_capacity(65536)));
        zip.start_file("profile.json", SimpleFileOptions::default())
            .unwrap();
        zip.write_all(json).unwrap();
        zip.finish().unwrap().into_inner()
    }

    /// Returns the sum of values of an attribute of type [`MetaItem::Bytes`]
    /// across all nodes and all worker threads.
    ///
    /// Fails if the profile contains an attribute with the specified name and a
    /// type that is different from [`MetaItem::Bytes`].  On error, returns
    /// the value of the attribute that caused the failure.
    pub fn attribute_total_as_bytes(&self, attr: &MetricId) -> Result<HumanBytes, MetaItem> {
        let mut acc = 0;

        for profile in self.worker_profiles.iter() {
            acc += profile.attribute_total_as_bytes(attr)?.bytes;
        }

        Ok(HumanBytes::new(acc))
    }

    /// Returns the total number of bytes used by all stateful operators.
    // This function is used by some Java tests, do not delete.
    pub fn total_used_bytes(&self) -> Result<HumanBytes, MetaItem> {
        self.attribute_total_as_bytes(&USED_MEMORY_BYTES)
    }

    /// Returns the total spine storage size in bytes across all operators.
    pub fn total_storage_size(&self) -> Result<HumanBytes, MetaItem> {
        self.attribute_total_as_bytes(&SPINE_STORAGE_SIZE_BYTES)
    }

    /// Returns the sum of values of an attribute of type [`MetaItem::Count`]
    /// across all nodes and all worker threads, including entries with labels.
    ///
    /// Fails if the profile contains an attribute with the specified name and a
    /// type that is different from [`MetaItem::Count`].  On error, returns
    /// the value of the attribute that caused the failure.
    pub fn attribute_total_as_count(&self, attr: &MetricId) -> Result<usize, MetaItem> {
        let mut acc = 0;
        for profile in self.worker_profiles.iter() {
            acc += profile.attribute_total_as_count(attr)?;
        }
        Ok(acc)
    }
}

// Public profiler API
impl Profiler {
    /// Create profiler; attach it to `circuit`.
    ///
    /// Profiler is created with CPU profiling disabled.
    pub fn new(circuit: &RootCircuit) -> Self {
        let cpu_profiler = CPUProfiler::new();

        let monitor = TraceMonitor::new_panic_on_error();
        monitor.attach_circuit_events(circuit, "monitor");

        Self {
            cpu_profiler,
            monitor,
            circuit: circuit.clone(),
        }
    }

    /// Enable CPU profiling.
    ///
    /// `runtime_idle` comes from the [`CircuitHandle`](crate::circuit::CircuitHandle)
    /// whose runtime evaluates this circuit; it is the source of the circuit's
    /// wait time.
    pub fn enable_cpu_profiler(&self, runtime_idle: RuntimeIdle) {
        self.cpu_profiler
            .attach(&self.circuit, "cpu_profiler", runtime_idle);
    }

    pub fn profile(&self, runtime_elapsed: Duration) -> WorkerProfile {
        let mut metadata = HashMap::<GlobalNodeId, OperatorMeta>::new();

        // Collect node metadata.
        let _ = self.circuit.map_nodes_recursive(&mut |node: &dyn Node| {
            let mut meta = OperatorMeta::new();
            node.metadata(&mut meta);
            for (label, value) in node.labels().iter() {
                meta.extend([MetricReading::new(
                    MetricId(Cow::Owned(label.clone())),
                    Vec::new(),
                    MetaItem::String(value.to_string()),
                )]);
            }
            metadata.insert(node.global_id().clone(), meta);
            Ok(())
        });

        // Compute total time
        let mut total_time: Duration = Duration::default();
        for node_id in metadata.keys() {
            if let Some(profile) = self.cpu_profiler.operator_profile(node_id) {
                total_time += profile.real_time();
            }
        }

        let root_meta = metadata
            .values_mut()
            .fold(OperatorMeta::new(), |mut acc, meta| {
                acc.merge(meta);
                acc
            });
        metadata.insert(GlobalNodeId::root(), root_meta);

        // Add CPU profiling info.
        for (node_id, meta) in metadata.iter_mut() {
            if let Some(profile) = self.cpu_profiler.operator_profile(node_id) {
                let default_meta = [
                    MetricReading::new(
                        INVOCATIONS_COUNT,
                        Vec::new(),
                        MetaItem::Count(profile.invocations()),
                    ),
                    MetricReading::new(
                        RUNTIME_SECONDS,
                        Vec::new(),
                        MetaItem::Duration(profile.real_time()),
                    ),
                    MetricReading::new(
                        RUNTIME_NONBLOCKING_PERCENT,
                        Vec::new(),
                        MetaItem::Percent {
                            numerator: profile.cpu_time().as_micros() as i64,
                            denominator: profile.real_time().as_micros() as u64,
                        },
                    ),
                    MetricReading::new(
                        RUNTIME_PERCENT,
                        Vec::new(),
                        MetaItem::Percent {
                            numerator: profile.real_time().as_micros() as i64,
                            denominator: total_time.as_micros() as u64,
                        },
                    ),
                ];

                meta.extend(default_meta);
            }

            // Additional metadata for circuit nodes.
            if let Some(profile) = self.cpu_profiler.circuit_profile(node_id) {
                let default_meta = metadata![
                    CIRCUIT_WAIT_TIME_SECONDS => profile.wait_profile.real_time(),
                    STEPS_COUNT => profile.step_profile.invocations(),
                    CIRCUIT_RUNTIME_SECONDS => profile.step_profile.real_time(),
                    CIRCUIT_CPU_TIME_SECONDS => profile.step_profile.cpu_time(),
                    CIRCUIT_NONBLOCKING_PERCENT => MetaItem::Percent {
                        numerator: profile.step_profile.cpu_time().as_micros() as i64,
                        denominator: profile.step_profile.real_time().as_micros() as u64,
                    },
                    CIRCUIT_IDLE_TIME_SECONDS => profile.idle_profile.real_time(),
                    CIRCUIT_RUNTIME_ELAPSED_SECONDS => runtime_elapsed,
                ];

                meta.extend(default_meta);

                meta.extend(ParkReason::ALL.iter().zip(profile.wait_by_reason).map(
                    |(reason, wait)| {
                        MetricReading::new(
                            CIRCUIT_WAIT_BY_REASON_SECONDS,
                            vec![(Cow::Borrowed("reason"), Cow::Borrowed(reason.name()))],
                            MetaItem::Duration(wait),
                        )
                    },
                ));

                fn cache_occupancy_metric(thread_type: ThreadType) -> MetricId {
                    match thread_type {
                        ThreadType::Foreground => FOREGROUND_CACHE_OCCUPANCY,
                        ThreadType::Background => BACKGROUND_CACHE_OCCUPANCY,
                    }
                }

                let runtime = Runtime::runtime().unwrap();
                for thread_type in [ThreadType::Foreground, ThreadType::Background] {
                    let cache =
                        runtime.get_buffer_cache(Runtime::local_worker_offset(), thread_type);
                    let (cur, max) = cache.occupancy();
                    meta.extend([MetricReading::new(
                        cache_occupancy_metric(thread_type),
                        Vec::new(),
                        MetaItem::Map(BTreeMap::from([
                            (
                                Cow::Borrowed("used"),
                                MetaItem::Bytes(HumanBytes::new(cur as u64)),
                            ),
                            (
                                Cow::Borrowed("max"),
                                MetaItem::Bytes(HumanBytes::new(max as u64)),
                            ),
                        ])),
                    )]);
                }
            }
        }

        WorkerProfile::new(metadata)
    }

    /// Dump the circuit graph without any processing.
    pub fn dump_graph(&self) -> Graph {
        self.monitor.get_circuit()
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::{
        Runtime,
        circuit::{
            Circuit, CircuitConfig,
            circuit_builder::{NodeId, Scope},
            operator_traits::{Operator, UnaryOperator},
        },
        operator::Generator,
        typed_batch::OrdZSet,
        utils::Tup2,
    };
    use clock::ScriptedClock;
    use feldera_types::size::ConfigSize;
    use std::sync::{Arc, OnceLock};

    /// Runs a circuit that keeps an integral spine busy and returns its profile.
    ///
    /// `shard` decides whether the workers have to exchange, which is the one
    /// knob that changes which blocking site the step reaches.
    fn profile_of_a_spine_under_load(workers: usize, shard: bool, steps: i32) -> DbspProfile {
        const RECORDS_PER_STEP: i32 = 500;

        let storage = tempfile::tempdir().unwrap();
        let mut config =
            CircuitConfig::with_workers(workers).with_temporary_storage(storage.path());
        // Spill every batch, so the mergers fall behind the ingest and the spine
        // reaches the batch count at which it applies backpressure.
        config.storage.as_mut().unwrap().options.min_spill_size = Some(ConfigSize::ZERO);

        let (mut dbsp, input) = Runtime::init_circuit(config, move |circuit| {
            let (stream, input) = circuit.add_input_indexed_zset::<i32, i32>();
            let stream = if shard { stream.shard() } else { stream };
            stream.accumulate_integrate_trace();
            Ok(input)
        })
        .unwrap();
        dbsp.enable_cpu_profiler().unwrap();

        for step in 0..steps {
            let mut records = (0..RECORDS_PER_STEP)
                .map(|record| Tup2(step * RECORDS_PER_STEP + record, Tup2(record, 1)))
                .collect::<Vec<_>>();
            input.append(&mut records);
            dbsp.transaction().unwrap();
        }

        let profile = dbsp.retrieve_profile().unwrap();
        dbsp.kill().unwrap();
        profile
    }

    /// Every circuit's wait, split by reason, keyed by worker and circuit.
    ///
    /// Each reason is a reading of its own, told apart by its `reason` label.
    fn wait_breakdowns(profile: &DbspProfile) -> Vec<(GlobalNodeId, BTreeMap<String, Duration>)> {
        profile
            .worker_profiles
            .iter()
            .flat_map(|worker| worker.metadata.iter())
            .map(|(node_id, meta)| {
                let breakdown = meta
                    .readings(&CIRCUIT_WAIT_BY_REASON_SECONDS)
                    .map(|(labels, parked)| {
                        let [(name, reason)] = &labels[..] else {
                            panic!("a breakdown reading carries one label: {labels:?}");
                        };
                        assert_eq!(name, "reason");
                        match parked {
                            MetaItem::Duration(parked) => (reason.to_string(), *parked),
                            parked => panic!("a breakdown reading is a duration: {parked:?}"),
                        }
                    })
                    .collect::<BTreeMap<_, _>>();
                (node_id.clone(), breakdown)
            })
            .filter(|(_, breakdown)| !breakdown.is_empty())
            .collect()
    }

    fn parked_under(breakdown: &BTreeMap<String, Duration>, reason: ParkReason) -> Duration {
        breakdown[reason.name()]
    }

    /// The breakdown names every reason and adds up to the wait it splits.
    ///
    /// Both come from the same per-step deltas, so any drift means a park was
    /// counted in one and not the other.
    #[test]
    fn the_wait_breakdown_accounts_for_the_whole_wait() {
        let profile = profile_of_a_spine_under_load(2, true, 100);
        let mut waits = profile
            .worker_profiles
            .iter()
            .flat_map(|worker| worker.attribute_profile(&CIRCUIT_WAIT_TIME_SECONDS))
            .collect::<Vec<_>>();
        assert!(!waits.is_empty(), "no circuit reported a wait time");

        let mut expected_reasons = ParkReason::ALL.map(ParkReason::name).to_vec();
        expected_reasons.sort();

        for (node_id, breakdown) in wait_breakdowns(&profile) {
            let named = breakdown.keys().cloned().collect::<Vec<_>>();
            assert_eq!(named, expected_reasons);

            let position = waits
                .iter()
                .position(|(waiting_node_id, _)| *waiting_node_id == node_id)
                .unwrap_or_else(|| panic!("circuit {node_id} reports a breakdown but no wait"));
            let (_, MetaItem::Duration(wait)) = waits.swap_remove(position) else {
                panic!("circuit_wait_time_seconds must be a duration");
            };

            assert_eq!(
                breakdown.values().sum::<Duration>(),
                wait,
                "circuit {node_id}"
            );
        }

        assert!(
            waits.is_empty(),
            "circuits report a wait but no breakdown: {waits:?}"
        );
    }

    /// Returns the total of a duration metric over all circuits of `worker`.
    fn total_duration(worker: &WorkerProfile, metric: &MetricId) -> Duration {
        worker
            .attribute_profile(metric)
            .into_values()
            .map(|item| match item {
                MetaItem::Duration(duration) => duration,
                other => panic!("expected a duration, got {other:?}"),
            })
            .sum()
    }

    /// Workers wait for a worker that is late with its part of an exchange, and
    /// the breakdown tells that apart from waiting on the mergers.
    #[test]
    fn workers_wait_for_a_late_peer() {
        const WORKERS: usize = 4;
        const STEPS: usize = 8;
        const DELAY: Duration = Duration::from_millis(5);

        let clock = Arc::new(ScriptedClock::default());
        let runtimes: Arc<[OnceLock<RuntimeIdle>; WORKERS]> = Arc::default();
        let config = CircuitConfig::with_workers(WORKERS).with_thread_clock(clock.clone());
        let (mut dbsp, ()) = Runtime::init_circuit(config, move |circuit| {
            let worker = Runtime::worker_index();
            runtimes[worker]
                .set(current_runtime_idle().unwrap())
                .unwrap();

            // In each step, another worker is late: time passes in its source
            // while its peers are parked.
            let mut step = 0;
            let source = circuit.add_source(Generator::new(move || {
                if step % WORKERS == worker {
                    let peers = runtimes
                        .iter()
                        .enumerate()
                        .filter(|(peer, _)| *peer != worker)
                        .map(|(_, idle)| idle.get().unwrap());
                    clock.block_while_parked(DELAY, ParkReason::Peers, peers);
                }
                step += 1;
                OrdZSet::from_keys((), (0..64u64).map(|key| Tup2(key, 1)).collect())
            }));
            source.shard().integrate().apply(|_| ());
            Ok(())
        })
        .unwrap();
        dbsp.enable_cpu_profiler().unwrap();
        dbsp.start_transaction().unwrap();
        for _ in 0..STEPS {
            dbsp.step().unwrap();
        }
        dbsp.commit_transaction().unwrap();
        let profile = dbsp.retrieve_profile().unwrap();
        dbsp.kill().unwrap();

        let least_wait = DELAY * (STEPS - STEPS / WORKERS) as u32;
        for (node_id, breakdown) in wait_breakdowns(&profile) {
            assert!(
                parked_under(&breakdown, ParkReason::Peers) >= least_wait,
                "circuit {node_id} did not wait for its peers: {breakdown:?}"
            );
        }
        for worker in &profile.worker_profiles {
            assert!(total_duration(worker, &CIRCUIT_WAIT_TIME_SECONDS) >= least_wait);
        }
    }

    /// The profile of a circuit reports its steps, its CPU time, and no wait if
    /// there is nothing to wait for.
    #[test]
    fn a_circuit_that_never_waits_reports_no_wait() {
        const STEPS: u32 = 20;

        // The clock moves on between two readings, so that each park would add
        // to the wait.
        let (step, step_on_cpu) = (Duration::from_millis(10), Duration::from_millis(3));
        let clock = Arc::new(ScriptedClock::ticking(step, step_on_cpu));
        let config = CircuitConfig::with_workers(1).with_thread_clock(clock);
        let (mut dbsp, ()) = Runtime::init_circuit(config, |circuit| {
            let source = circuit.add_source(Generator::new(|| {
                OrdZSet::from_keys((), (0..64u64).map(|key| Tup2(key, 1)).collect())
            }));
            source.shard().integrate().apply(|_| ());
            Ok(())
        })
        .unwrap();
        dbsp.enable_cpu_profiler().unwrap();
        for _ in 0..STEPS {
            dbsp.transaction().unwrap();
        }
        let profile = dbsp.retrieve_profile().unwrap();
        dbsp.kill().unwrap();

        let [worker] = &profile.worker_profiles[..] else {
            panic!("one worker should have one profile");
        };
        let total = |metric| total_duration(worker, metric);
        assert_eq!(total(&CIRCUIT_RUNTIME_SECONDS), step * STEPS);
        assert_eq!(total(&CIRCUIT_CPU_TIME_SECONDS), step_on_cpu * STEPS);
        assert_eq!(total(&CIRCUIT_WAIT_TIME_SECONDS), Duration::ZERO);
        let nonblocking = worker.attribute_profile(&CIRCUIT_NONBLOCKING_PERCENT);
        assert_eq!(
            nonblocking.into_values().collect::<Vec<_>>(),
            [MetaItem::Percent {
                numerator: (step_on_cpu * STEPS).as_micros() as i64,
                denominator: (step * STEPS).as_micros() as u64,
            }]
        );
    }

    /// An operator that hands the runtime nothing else to do while it waits for
    /// another thread, which lets [`Sleeper::NAP`] pass.
    struct Sleeper(Arc<ScriptedClock>);

    impl Sleeper {
        const NAP: Duration = Duration::from_millis(1);
    }

    impl Operator for Sleeper {
        fn name(&self) -> Cow<'static, str> {
            Cow::Borrowed("Sleeper")
        }

        fn clock_start(&mut self, _scope: Scope) {}
        fn clock_end(&mut self, _scope: Scope) {}

        fn fixedpoint(&self, _scope: Scope) -> bool {
            true
        }
    }

    impl UnaryOperator<i32, i32> for Sleeper {
        async fn eval(&mut self, input: &i32) -> i32 {
            let (slept, wake) = tokio::sync::oneshot::channel();
            let (clock, idle) = (self.0.clone(), current_runtime_idle().unwrap());
            std::thread::spawn(move || {
                clock.block_while_parked(
                    Self::NAP,
                    ParkReason::OperatorPending,
                    std::iter::once(&idle),
                );
                let _ = slept.send(());
            });
            wake.await.unwrap();
            *input
        }
    }

    /// An operator awaiting something the instrumentation does not model still
    /// lands in a bucket of its own, rather than looking like idle time.
    #[test]
    fn a_pending_operator_is_told_apart_from_an_idle_runtime() {
        const STEPS: u32 = 20;

        let clock = Arc::new(ScriptedClock::default());
        let config = CircuitConfig::with_workers(1).with_thread_clock(clock.clone());
        let (mut dbsp, ()) = Runtime::init_circuit(config, move |circuit| {
            let source = circuit.add_source(Generator::new(|| 1i32));
            circuit.add_unary_operator(Sleeper(clock), &source);
            Ok(())
        })
        .unwrap();
        dbsp.enable_cpu_profiler().unwrap();
        for _ in 0..STEPS {
            dbsp.transaction().unwrap();
        }
        let profile = dbsp.retrieve_profile().unwrap();
        dbsp.kill().unwrap();

        let breakdowns = wait_breakdowns(&profile);
        assert!(!breakdowns.is_empty());
        for (node_id, breakdown) in breakdowns {
            assert!(
                parked_under(&breakdown, ParkReason::OperatorPending) >= Sleeper::NAP * STEPS,
                "circuit {node_id} did not charge the naps to the operator: {breakdown:?}"
            );
        }
    }

    /// Every park inside a step happens under some declaration, if only the
    /// scheduler's own.  Time landing in `unattributed` means the step blocked
    /// somewhere this instrumentation does not know about.
    #[test]
    fn a_step_never_waits_without_saying_why() {
        for (workers, shard, steps) in [(1, false, 400), (2, true, 100)] {
            for (node_id, breakdown) in
                wait_breakdowns(&profile_of_a_spine_under_load(workers, shard, steps))
            {
                assert_eq!(
                    parked_under(&breakdown, ParkReason::Unattributed),
                    Duration::ZERO,
                    "circuit {node_id} waited without declaring why: {breakdown:?}"
                );
            }
        }
    }

    /// A worker profile with three operators carrying two metrics each.
    fn worker_profile(seed: u64) -> WorkerProfile {
        let mut metadata = HashMap::new();
        for node in 0..3 {
            let mut meta = OperatorMeta::new();
            meta.extend([
                MetricReading::new(
                    USED_MEMORY_BYTES,
                    Vec::new(),
                    MetaItem::Bytes(HumanBytes::new(seed * 100 + node as u64)),
                ),
                MetricReading::new(INVOCATIONS_COUNT, Vec::new(), MetaItem::Count(node)),
            ]);
            metadata.insert(GlobalNodeId::from_path(&[NodeId::new(node)]), meta);
        }
        WorkerProfile::new(metadata)
    }

    fn profile(workers: u64, graph: Option<Graph>) -> DbspProfile {
        DbspProfile {
            hosts: vec![HostProfile {
                workers: 0..workers as usize,
                node_name: Some("node".into()),
                ..HostProfile::default()
            }],
            ..DbspProfile::new((0..workers).map(worker_profile).collect(), graph)
        }
    }

    #[test]
    fn profile_json_writer_phases() {
        let mut json = ProfileJsonWriter::begin(Vec::new(), None::<&str>).unwrap();
        assert_eq!(json.writer_mut().as_slice(), b"{\"worker_profiles\":[");
        json.worker(&1).unwrap();
        json.worker(&2).unwrap();
        let so_far = std::mem::take(json.writer_mut());
        assert_eq!(so_far, b"{\"worker_profiles\":[1,2");
        let rest = json.finish(&["h"], &"g").unwrap();
        assert_eq!(rest, b"],\"hosts\":[\"h\"],\"graph\":\"g\"}");
    }

    /// The phased writer produces the same bytes as `as_json`.
    #[test]
    fn profile_json_writer_matches_as_json() {
        for (workers, graph) in [(0, None), (1, None), (3, Some(Graph::default()))] {
            let profile = profile(workers, graph);
            let expected = profile.as_json();
            let mut json = ProfileJsonWriter::begin(Vec::new(), Some(profile.metrics)).unwrap();
            for worker in &profile.worker_profiles {
                json.worker(worker).unwrap();
            }
            let streamed = json.finish(&profile.hosts, &profile.graph).unwrap();
            assert_eq!(String::from_utf8(streamed).unwrap(), expected);
        }
    }
}
