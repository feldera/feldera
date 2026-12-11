use std::{borrow::Cow, panic::Location};

pub use feldera_types::circuit_profile::{
    BatchSizeStats, CircuitMetric, CircuitMetricCategory, MetaItem, MetaLabel, MetricId,
    MetricLabels, MetricReading, OperatorMeta,
};

pub const USED_MEMORY_BYTES: MetricId = MetricId(Cow::Borrowed("used_memory_bytes"));
pub const ALLOCATED_MEMORY_BYTES: MetricId = MetricId(Cow::Borrowed("allocated_memory_bytes"));
pub const MEMORY_ALLOCATIONS_COUNT: MetricId = MetricId(Cow::Borrowed("memory_allocations_count"));
pub const SHARED_MEMORY_BYTES: MetricId = MetricId(Cow::Borrowed("shared_memory_bytes"));
pub const STATE_RECORDS_COUNT: MetricId = MetricId(Cow::Borrowed("state_records_count"));
pub const INPUT_RECORDS_COUNT: MetricId = MetricId(Cow::Borrowed("input_records_count"));
pub const INPUT_BATCHES_STATS: MetricId = MetricId(Cow::Borrowed("input_batches_stats"));
pub const OUTPUT_BATCHES_STATS: MetricId = MetricId(Cow::Borrowed("output_batches_stats"));
pub const OUTPUT_ADJUSTMENT_STATS: MetricId = MetricId(Cow::Borrowed("output_adjustment_stats"));
pub const UNREAD_UPDATES_COUNT: MetricId = MetricId(Cow::Borrowed("unread_updates_count"));
pub const CONFLICTING_UPDATES_COUNT: MetricId =
    MetricId(Cow::Borrowed("conflicting_updates_count"));
pub const EXCHANGE_WAIT_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("exchange_wait_time_seconds"));
pub const LAG_NOTICES_COUNT: MetricId = MetricId(Cow::Borrowed("lag_notices_count"));
pub const EXCHANGE_SERIALIZATION_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("exchange_serialization_time_seconds"));
pub const EXCHANGE_SERIALIZED_BYTES: MetricId =
    MetricId(Cow::Borrowed("exchange_serialized_bytes"));
pub const EXCHANGE_DESERIALIZATION_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("exchange_deserialization_time_seconds"));
pub const EXCHANGE_DESERIALIZED_BYTES: MetricId =
    MetricId(Cow::Borrowed("exchange_deserialized_bytes"));
pub const KEY_DISTRIBUTION: MetricId = MetricId(Cow::Borrowed("key_distribution"));
pub const SIZE_DISTRIBUTION: MetricId = MetricId(Cow::Borrowed("size_distribution"));
pub const LOCAL_SHARD_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("local_shard_records_count"));
pub const BALANCER_POLICY: MetricId = MetricId(Cow::Borrowed("balancer_policy"));
pub const RABALANCINGS_COUNT: MetricId = MetricId(Cow::Borrowed("rebalancings_count"));
pub const REBALANCING_IN_PROGRESS: MetricId =
    MetricId(Cow::Borrowed("rebalancing_in_progress_bool"));
pub const ACCUMULATOR_RECORDS_TO_REPARTITION_COUNT: MetricId =
    MetricId(Cow::Borrowed("accumulator_records_to_repartition_count"));
pub const INTEGRAL_RECORDS_TO_REPARTITION_COUNT: MetricId =
    MetricId(Cow::Borrowed("integral_records_to_repartition_count"));
pub const TOTAL_REBALANCING_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("total_rebalancing_time_seconds"));
pub const INPROGRESS_REBALANCING_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("inprogress_rebalancing_time_seconds"));
pub const LEFT_INPUT_BATCHES_STATS: MetricId = MetricId(Cow::Borrowed("left_input_batches_stats"));
pub const RIGHT_INPUT_BATCHES_STATS: MetricId =
    MetricId(Cow::Borrowed("right_input_batches_stats"));
pub const RETAINMENT_BOUNDS: MetricId = MetricId(Cow::Borrowed("retainment_bounds"));
pub const LEFT_INPUT_RECORDS_COUNT: MetricId = MetricId(Cow::Borrowed("left_input_records_count"));
pub const RIGHT_INPUT_INTEGRAL_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("right_input_integral_records_count"));
pub const COMPUTED_OUTPUT_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("computed_output_records_count"));
pub const OUTPUT_REDUNDANCY_PERCENT: MetricId =
    MetricId(Cow::Borrowed("output_redundancy_percent"));
pub const CACHE_FOREGROUND_HITS: MetricId = MetricId(Cow::Borrowed("foreground_cache_hits"));
pub const CACHE_FOREGROUND_MISSES: MetricId = MetricId(Cow::Borrowed("foreground_cache_misses"));
pub const CACHE_BACKGROUND_HITS: MetricId = MetricId(Cow::Borrowed("background_cache_hits"));
pub const CACHE_BACKGROUND_MISSES: MetricId = MetricId(Cow::Borrowed("background_cache_misses"));
pub const CACHE_FOREGROUND_PREFETCHES: MetricId =
    MetricId(Cow::Borrowed("foreground_cache_prefetches"));
pub const CACHE_FOREGROUND_WAITS: MetricId = MetricId(Cow::Borrowed("foreground_cache_waits"));
pub const CACHE_BACKGROUND_PREFETCHES: MetricId =
    MetricId(Cow::Borrowed("background_cache_prefetches"));
pub const CACHE_BACKGROUND_WAITS: MetricId = MetricId(Cow::Borrowed("background_cache_waits"));
pub const CACHE_FOREGROUND_HIT_RATE_PERCENT: MetricId =
    MetricId(Cow::Borrowed("foreground_cache_hit_rate_percent"));
pub const CACHE_BACKGROUND_HIT_RATE_PERCENT: MetricId =
    MetricId(Cow::Borrowed("background_cache_hit_rate_percent"));
pub const LOOSE_BATCHES_COUNT: MetricId = MetricId(Cow::Borrowed("loose_batches_count"));
pub const MERGING_BATCHES_COUNT: MetricId = MetricId(Cow::Borrowed("merging_batches_count"));
pub const LOOSE_MEMORY_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("loose_memory_records_count"));
pub const LOOSE_STORAGE_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("loose_storage_records_count"));
pub const MERGING_MEMORY_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("merging_memory_records_count"));
pub const MERGING_STORAGE_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("merging_storage_records_count"));
pub const COMPLETED_MERGES: MetricId = MetricId(Cow::Borrowed("completed_merges"));
pub const COMPACTION_STATE: MetricId = MetricId(Cow::Borrowed("compaction_state"));
pub const NEGATIVE_WEIGHT_COUNT: MetricId = MetricId(Cow::Borrowed("negative_weight_count"));
pub const BLOOM_FILTER_BITS_PER_KEY: MetricId =
    MetricId(Cow::Borrowed("bloom_filter_bits_per_key"));
pub const BLOOM_FILTER_HITS_COUNT: MetricId = MetricId(Cow::Borrowed("bloom_filter_hits_count"));
pub const BLOOM_FILTER_MISSES_COUNT: MetricId =
    MetricId(Cow::Borrowed("bloom_filter_misses_count"));
pub const BLOOM_FILTER_HIT_RATE_PERCENT: MetricId =
    MetricId(Cow::Borrowed("bloom_filter_hit_rate_percent"));
pub const BLOOM_FILTER_SIZE_BYTES: MetricId = MetricId(Cow::Borrowed("bloom_filter_size_bytes"));
pub const ROARING_FILTER_HITS_COUNT: MetricId =
    MetricId(Cow::Borrowed("roaring_filter_hits_count"));
pub const ROARING_FILTER_MISSES_COUNT: MetricId =
    MetricId(Cow::Borrowed("roaring_filter_misses_count"));
pub const ROARING_FILTER_HIT_RATE_PERCENT: MetricId =
    MetricId(Cow::Borrowed("roaring_filter_hit_rate_percent"));
pub const ROARING_FILTER_SIZE_BYTES: MetricId =
    MetricId(Cow::Borrowed("roaring_filter_size_bytes"));
pub const RANGE_FILTER_HITS_COUNT: MetricId = MetricId(Cow::Borrowed("range_filter_hits_count"));
pub const RANGE_FILTER_MISSES_COUNT: MetricId =
    MetricId(Cow::Borrowed("range_filter_misses_count"));
pub const RANGE_FILTER_HIT_RATE_PERCENT: MetricId =
    MetricId(Cow::Borrowed("range_filter_hit_rate_percent"));
pub const RANGE_FILTER_SIZE_BYTES: MetricId = MetricId(Cow::Borrowed("range_filter_size_bytes"));
pub const SPINE_COUNT: MetricId = MetricId(Cow::Borrowed("spine_count"));
pub const SPINE_BATCHES_COUNT: MetricId = MetricId(Cow::Borrowed("spine_batches_count"));
pub const SPINE_STORAGE_SIZE_BYTES: MetricId = MetricId(Cow::Borrowed("spine_storage_size_bytes"));
pub const MERGING_SIZE_BYTES: MetricId = MetricId(Cow::Borrowed("merging_size_bytes"));
pub const MERGE_REDUCTION_PERCENT: MetricId = MetricId(Cow::Borrowed("merge_reduction_percent"));
pub const MERGE_BACKPRESSURE_WAIT_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("merge_backpressure_wait_time_seconds"));
pub const INVOCATIONS_COUNT: MetricId = MetricId(Cow::Borrowed("invocations_count"));
pub const RUNTIME_SECONDS: MetricId = MetricId(Cow::Borrowed("runtime_seconds"));
/// The fraction of an operator's runtime that it is actually running as opposed
/// to blocking in the kernel (e.g. because it is waiting for I/O).
pub const RUNTIME_NONBLOCKING_PERCENT: MetricId = MetricId(Cow::Borrowed("nonblocking_percent"));
pub const RUNTIME_PERCENT: MetricId = MetricId(Cow::Borrowed("runtime_percent"));
pub const CIRCUIT_WAIT_BY_REASON_SECONDS: MetricId =
    MetricId(Cow::Borrowed("circuit_wait_by_reason_seconds"));
pub const CIRCUIT_WAIT_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("circuit_wait_time_seconds"));
pub const STEPS_COUNT: MetricId = MetricId(Cow::Borrowed("steps_count"));
pub const SUBCIRCUIT_RUNS_COUNT: MetricId = MetricId(Cow::Borrowed("subcircuit_runs_count"));
pub const SUBCIRCUIT_RUNS_WITH_INPUT_COUNT: MetricId =
    MetricId(Cow::Borrowed("subcircuit_runs_with_input_count"));
pub const SUBCIRCUIT_RUNS_INPUT_UNKNOWN_COUNT: MetricId =
    MetricId(Cow::Borrowed("subcircuit_runs_input_unknown_count"));
pub const CIRCUIT_RUNTIME_SECONDS: MetricId = MetricId(Cow::Borrowed("circuit_runtime_seconds"));

/// CPU time the worker thread used while evaluating steps.
pub const CIRCUIT_CPU_TIME_SECONDS: MetricId = MetricId(Cow::Borrowed("circuit_cpu_time_seconds"));

/// Fraction of the circuit's step time spent on the CPU.
pub const CIRCUIT_NONBLOCKING_PERCENT: MetricId =
    MetricId(Cow::Borrowed("circuit_nonblocking_percent"));
pub const CIRCUIT_IDLE_TIME_SECONDS: MetricId =
    MetricId(Cow::Borrowed("circuit_idle_time_seconds"));
pub const CIRCUIT_RUNTIME_ELAPSED_SECONDS: MetricId =
    MetricId(Cow::Borrowed("circuit_runtime_elapsed_seconds"));
pub const FOREGROUND_CACHE_OCCUPANCY: MetricId =
    MetricId(Cow::Borrowed("foreground_cache_occupancy"));
pub const BACKGROUND_CACHE_OCCUPANCY: MetricId =
    MetricId(Cow::Borrowed("background_cache_occupancy"));
pub const PREFIX_BATCHES_STATS: MetricId = MetricId(Cow::Borrowed("prefix_batches_stats"));
pub const INPUT_INTEGRAL_RECORDS_COUNT: MetricId =
    MetricId(Cow::Borrowed("input_integral_records_count"));

pub const CIRCUIT_METRICS: [CircuitMetric; 90] = [
    // State
    CircuitMetric {
        name: USED_MEMORY_BYTES,
        category: CircuitMetricCategory::State,
        description: "Bytes used by the in-memory state of the operator. See also 'allocated_memory_bytes'.",
    },
    CircuitMetric {
        name: ALLOCATED_MEMORY_BYTES,
        category: CircuitMetricCategory::State,
        description: "Total bytes reserved by the operator's in-memory state, including unused capacity; can exceed 'used_memory_bytes'.",
    },
    CircuitMetric {
        name: MEMORY_ALLOCATIONS_COUNT,
        category: CircuitMetricCategory::State,
        description: "Number of contiguous memory regions allocated for the operator's in-memory state.",
    },
    CircuitMetric {
        name: SHARED_MEMORY_BYTES,
        category: CircuitMetricCategory::State,
        description: "Bytes of in-memory state possibly shared with other operators.",
    },
    CircuitMetric {
        name: STATE_RECORDS_COUNT,
        category: CircuitMetricCategory::State,
        description: "Number of records stored in operator state (both in-memory and on-disk).",
    },
    CircuitMetric {
        name: SPINE_BATCHES_COUNT,
        category: CircuitMetricCategory::State,
        description: "Number of batches in the spine.",
    },
    CircuitMetric {
        name: SPINE_STORAGE_SIZE_BYTES,
        category: CircuitMetricCategory::State,
        description: "Size of the spine.",
    },
    CircuitMetric {
        name: MERGING_BATCHES_COUNT,
        category: CircuitMetricCategory::State,
        description: "Total number of currently merging batches in the operator's state.",
    },
    CircuitMetric {
        name: MERGING_MEMORY_RECORDS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of in-memory records in merging batches.",
    },
    CircuitMetric {
        name: MERGING_STORAGE_RECORDS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of on-disk records in merging batches.",
    },
    CircuitMetric {
        name: MERGING_SIZE_BYTES,
        category: CircuitMetricCategory::State,
        description: "Approximate combined in-memory and on-disk size of currently merging batches.",
    },
    CircuitMetric {
        name: MERGE_REDUCTION_PERCENT,
        category: CircuitMetricCategory::State,
        description: "Merge reduction. across all merges performed by the operator.",
    },
    CircuitMetric {
        name: LOOSE_BATCHES_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of loose batches, i.e., batches that are not being merged, in the operator's state.",
    },
    CircuitMetric {
        name: LOOSE_MEMORY_RECORDS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of in-memory records in loose batches.",
    },
    CircuitMetric {
        name: LOOSE_STORAGE_RECORDS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of on-disk records in loose batches.",
    },
    CircuitMetric {
        name: NEGATIVE_WEIGHT_COUNT,
        category: CircuitMetricCategory::State,
        description: "Total number of negative weight records in the spine.",
    },
    CircuitMetric {
        name: BLOOM_FILTER_BITS_PER_KEY,
        category: CircuitMetricCategory::State,
        description: "Average number of bits per key across batches that use a Bloom filter.",
    },
    CircuitMetric {
        name: BLOOM_FILTER_SIZE_BYTES,
        category: CircuitMetricCategory::State,
        description: "Size of the Bloom filter in bytes.",
    },
    CircuitMetric {
        name: BLOOM_FILTER_HITS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of hits across all Bloom filters. The hits are summed across the Bloom filters for all batches in the spine.",
    },
    CircuitMetric {
        name: BLOOM_FILTER_MISSES_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of misses across all Bloom filters. The misses are summed across the Bloom filters for all batches in the spine.",
    },
    CircuitMetric {
        name: BLOOM_FILTER_HIT_RATE_PERCENT,
        category: CircuitMetricCategory::State,
        description: "Hit rate of the Bloom filter.",
    },
    CircuitMetric {
        name: ROARING_FILTER_SIZE_BYTES,
        category: CircuitMetricCategory::State,
        description: "Size of the bitmap filter in bytes.",
    },
    CircuitMetric {
        name: ROARING_FILTER_HITS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of hits across all bitmap filters. The hits are summed across the bitmap filters for all batches in the spine.",
    },
    CircuitMetric {
        name: ROARING_FILTER_MISSES_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of misses across all bitmap filters. The misses are summed across the bitmap filters for all batches in the spine.",
    },
    CircuitMetric {
        name: ROARING_FILTER_HIT_RATE_PERCENT,
        category: CircuitMetricCategory::State,
        description: "Hit rate of the bitmap filter.",
    },
    CircuitMetric {
        name: RANGE_FILTER_SIZE_BYTES,
        category: CircuitMetricCategory::State,
        description: "Size of the cached range filter in bytes.",
    },
    CircuitMetric {
        name: RANGE_FILTER_HITS_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of hits across all range filters. The hits are summed across the range filters for all batches in the spine.",
    },
    CircuitMetric {
        name: RANGE_FILTER_MISSES_COUNT,
        category: CircuitMetricCategory::State,
        description: "The number of misses across all range filters. The misses are summed across the range filters for all batches in the spine.",
    },
    CircuitMetric {
        name: RANGE_FILTER_HIT_RATE_PERCENT,
        category: CircuitMetricCategory::State,
        description: "Hit rate of the range filter.",
    },
    CircuitMetric {
        name: RETAINMENT_BOUNDS,
        category: CircuitMetricCategory::State,
        description: "Bounds used by the garbage collector to discard unused state.",
    },
    CircuitMetric {
        name: SIZE_DISTRIBUTION,
        category: CircuitMetricCategory::State,
        description: "Distribution of sizes in batches. The metric value is an array of counts, one for each batch in the state.",
    },
    CircuitMetric {
        name: COMPLETED_MERGES,
        category: CircuitMetricCategory::State,
        description: "Information about the batches that were compacted (merged).",
    },
    CircuitMetric {
        name: COMPACTION_STATE,
        category: CircuitMetricCategory::State,
        description: "State of the compaction process.",
    },
    // Inputs
    CircuitMetric {
        name: INPUT_RECORDS_COUNT,
        category: CircuitMetricCategory::Inputs,
        description: "Total input records ingested by the operator.",
    },
    CircuitMetric {
        name: INPUT_BATCHES_STATS,
        category: CircuitMetricCategory::Inputs,
        description: "Distribution of input batch sizes processed by the operator.",
    },
    CircuitMetric {
        name: LEFT_INPUT_BATCHES_STATS,
        category: CircuitMetricCategory::Inputs,
        description: "Distribution of input batch sizes in the left input stream of an asof-join operator.",
    },
    CircuitMetric {
        name: RIGHT_INPUT_BATCHES_STATS,
        category: CircuitMetricCategory::Inputs,
        description: "Distribution of input batch sizes in the right input stream of an asof-join operator.",
    },
    CircuitMetric {
        name: LEFT_INPUT_RECORDS_COUNT,
        category: CircuitMetricCategory::Inputs,
        description: "Total number of input records received in the left input stream of a join operator.",
    },
    CircuitMetric {
        name: RIGHT_INPUT_INTEGRAL_RECORDS_COUNT,
        category: CircuitMetricCategory::Inputs,
        description: "The size of the integral of the right input stream of a join operator.",
    },
    CircuitMetric {
        name: PREFIX_BATCHES_STATS,
        category: CircuitMetricCategory::Inputs,
        description: "Distribution of prefix batch sizes ingested by a match operator.",
    },
    CircuitMetric {
        name: INPUT_INTEGRAL_RECORDS_COUNT,
        category: CircuitMetricCategory::Inputs,
        description: "The size of the integral input to a match operator.",
    },
    // Outputs
    CircuitMetric {
        name: OUTPUT_BATCHES_STATS,
        category: CircuitMetricCategory::Outputs,
        description: "Distribution of output batch sizes produced by the operator.",
    },
    CircuitMetric {
        name: OUTPUT_ADJUSTMENT_STATS,
        category: CircuitMetricCategory::Outputs,
        description: "Distribution of the sizes of outputs produced by the lazy upsert operator.",
    },
    CircuitMetric {
        name: UNREAD_UPDATES_COUNT,
        category: CircuitMetricCategory::Inputs,
        description: "Keys a lazy input map resolved without reading the update it collected, because the key was written once and the transaction held no deletes. Against 'input_batches_stats' it says how often the shortcut applied.",
    },
    CircuitMetric {
        name: CONFLICTING_UPDATES_COUNT,
        category: CircuitMetricCategory::Multihost,
        description: "Number of updates that arrived at the same step as another update to their key, which happens when several hosts ingest that key in one transaction.",
    },
    CircuitMetric {
        name: COMPUTED_OUTPUT_RECORDS_COUNT,
        category: CircuitMetricCategory::Outputs,
        description: "Total number of output records computed by the operator. This number can include duplicate records and be greater than the number of output records produced by the operator.",
    },
    CircuitMetric {
        name: OUTPUT_REDUNDANCY_PERCENT,
        category: CircuitMetricCategory::Outputs,
        description: "Percentage of redundant output records eliminated during compaction.",
    },
    // Time
    CircuitMetric {
        name: INVOCATIONS_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of times the operator has been invoked.",
    },
    CircuitMetric {
        name: RUNTIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Total time spent evaluating the operator.",
    },
    CircuitMetric {
        name: RUNTIME_PERCENT,
        category: CircuitMetricCategory::Time,
        description: "Percentage of time spent evaluating the operator as a fraction of the total runtime of all operators in the circuit.",
    },
    CircuitMetric {
        name: CIRCUIT_WAIT_BY_REASON_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "'circuit_wait_time_seconds' split by what the worker was waiting for.",
    },
    CircuitMetric {
        name: CIRCUIT_WAIT_TIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Time during a step when the worker was not running: its async runtime had nothing to run, for example while waiting for other workers at an exchange or for background work to finish, or its thread was blocked in a storage system call, reading a layer-file block, spilling blocks, fsyncing a layer file, or creating, renaming and unlinking one. 'circuit_wait_by_reason_seconds' says which. A system call counts only for the part its thread spends off the CPU: the rest of it runs in the kernel on the worker's own thread and is already in 'circuit_cpu_time_seconds'. Other blocking an operator does without yielding is not counted here and shows up instead as a low 'circuit_nonblocking_percent'.",
    },
    CircuitMetric {
        name: STEPS_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of steps performed by the circuit.",
    },
    CircuitMetric {
        name: SUBCIRCUIT_RUNS_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of times the parent circuit ran this nested circuit, once in each of its own steps. A recursive circuit iterates to a fixed point in each run. A non-incremental circuit only collects its input until the step in which the input is complete.",
    },
    CircuitMetric {
        name: SUBCIRCUIT_RUNS_WITH_INPUT_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of runs of this nested circuit in which at least one of its imported streams was not empty on this worker. A run of a recursive circuit in which no worker gets input does no useful work.",
    },
    CircuitMetric {
        name: SUBCIRCUIT_RUNS_INPUT_UNKNOWN_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of runs of this nested circuit in which no imported stream was known to be not empty on this worker, but at least one imported stream could not tell if it was empty.",
    },
    CircuitMetric {
        name: CIRCUIT_RUNTIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Total time spent evaluating the circuit: operator runtime, circuit wait time ('circuit_wait_time_seconds'), and time blocked in the kernel or descheduled. See also 'circuit_cpu_time_seconds'.",
    },
    CircuitMetric {
        name: CIRCUIT_CPU_TIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "CPU time the worker thread used while evaluating steps. Subtracting this and 'circuit_wait_time_seconds' from 'circuit_runtime_seconds' leaves the time the worker was blocked in the kernel or descheduled.",
    },
    CircuitMetric {
        name: CIRCUIT_NONBLOCKING_PERCENT,
        category: CircuitMetricCategory::Time,
        description: "Fraction of the circuit's step time spent on the CPU, as opposed to waiting for other workers, blocking in the kernel, or being descheduled.",
    },
    CircuitMetric {
        name: CIRCUIT_IDLE_TIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Time between one step ending and the next beginning. This time includes waiting for the other workers to finish their step and for the pipeline to initiate the next step.",
    },
    CircuitMetric {
        name: CIRCUIT_RUNTIME_ELAPSED_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Time elapsed while the circuit is executing a step, multiplied by the number of foreground and background threads.",
    },
    CircuitMetric {
        name: EXCHANGE_WAIT_TIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Total time the exchange operator spent waiting for data from other workers. This includes the time between the operator sent local data to its peers and the time it received data from all peers. Other operators in the circuit may be running during this time.",
    },
    CircuitMetric {
        name: LAG_NOTICES_COUNT,
        category: CircuitMetricCategory::Time,
        description: "Number of steps of a commit in which this worker had not finished sending its data to the exchange operator while another worker had, so that this worker told the other workers not to wait for it in that step.",
    },
    CircuitMetric {
        name: MERGE_BACKPRESSURE_WAIT_TIME_SECONDS,
        category: CircuitMetricCategory::Time,
        description: "Time spent waiting for backpressure.",
    },
    CircuitMetric {
        name: RUNTIME_NONBLOCKING_PERCENT,
        category: CircuitMetricCategory::Time,
        description: "Fraction of operator runtime spent running, as opposed to blocking in the kernel (e.g. because it is waiting for I/O) or descheduled by the kernel (because there are fewer CPUs than runnable threads).",
    },
    // Balancer
    CircuitMetric {
        name: KEY_DISTRIBUTION,
        category: CircuitMetricCategory::Balancer,
        description: "Distribution of input keys received by the local worker. The metric value is an array of counts, where each index corresponds to a worker and the value at that index is the number of input records mapped to that worker based on the hash of the key.",
    },
    CircuitMetric {
        name: LOCAL_SHARD_RECORDS_COUNT,
        category: CircuitMetricCategory::Balancer,
        description: "Total number of input records mapped to the local worker based on the hash of the key. This metric is used to measure the skew of the input stream. The stream is skewed if the number of records mapped to some of the workers is significantly higher from the average number of records per worker.",
    },
    CircuitMetric {
        name: BALANCER_POLICY,
        category: CircuitMetricCategory::Balancer,
        description: "Current balancing policy.",
    },
    CircuitMetric {
        name: RABALANCINGS_COUNT,
        category: CircuitMetricCategory::Balancer,
        description: "Number of stream rebalancing events. A rebalancing event occurs when the balancing policy is changed and requires repartitioning of the input stream across workers.",
    },
    CircuitMetric {
        name: REBALANCING_IN_PROGRESS,
        category: CircuitMetricCategory::Balancer,
        description: "Indicates if rebalancing is currently in progress.",
    },
    CircuitMetric {
        name: ACCUMULATOR_RECORDS_TO_REPARTITION_COUNT,
        category: CircuitMetricCategory::Balancer,
        description: "The number of records in the local accumulator that need to be repartitioned in the current rebalance.",
    },
    CircuitMetric {
        name: INTEGRAL_RECORDS_TO_REPARTITION_COUNT,
        category: CircuitMetricCategory::Balancer,
        description: "The number of records in the local integral operator that need to be repartitioned in the current rebalance.",
    },
    CircuitMetric {
        name: TOTAL_REBALANCING_TIME_SECONDS,
        category: CircuitMetricCategory::Balancer,
        description: "Total time spent rebalancing the stream.",
    },
    CircuitMetric {
        name: INPROGRESS_REBALANCING_TIME_SECONDS,
        category: CircuitMetricCategory::Balancer,
        description: "Elapsed time for the current rebalance.",
    },
    // Cache
    CircuitMetric {
        name: CACHE_FOREGROUND_HITS,
        category: CircuitMetricCategory::Cache,
        description: "Statistics about cache hits in the foreground thread.",
    },
    CircuitMetric {
        name: CACHE_FOREGROUND_MISSES,
        category: CircuitMetricCategory::Cache,
        description: "Statistics about cache misses in the foreground thread.",
    },
    CircuitMetric {
        name: CACHE_BACKGROUND_HITS,
        category: CircuitMetricCategory::Cache,
        description: "Statistics about cache hits in the background thread.",
    },
    CircuitMetric {
        name: CACHE_BACKGROUND_MISSES,
        category: CircuitMetricCategory::Cache,
        description: "Statistics about cache misses in the background thread.",
    },
    CircuitMetric {
        name: CACHE_FOREGROUND_PREFETCHES,
        category: CircuitMetricCategory::Cache,
        description: "Blocks the foreground thread asked storage for ahead of need, so that a cursor walking forward finds them in the cache. Bytes are the blocks' sizes; the time is zero, since the reads run in the background.",
    },
    CircuitMetric {
        name: CACHE_FOREGROUND_WAITS,
        category: CircuitMetricCategory::Cache,
        description: "Blocks the foreground thread wanted while a read issued ahead of need was still in flight. The time is how long it waited; each is a round trip the read-ahead did not fully hide.",
    },
    CircuitMetric {
        name: CACHE_BACKGROUND_PREFETCHES,
        category: CircuitMetricCategory::Cache,
        description: "Blocks a background thread asked storage for ahead of need.",
    },
    CircuitMetric {
        name: CACHE_BACKGROUND_WAITS,
        category: CircuitMetricCategory::Cache,
        description: "Blocks a background thread wanted while a read issued ahead of need was still in flight, and the time it waited for them.",
    },
    CircuitMetric {
        name: CACHE_FOREGROUND_HIT_RATE_PERCENT,
        category: CircuitMetricCategory::Cache,
        description: "Cache hit rate for the foreground thread.",
    },
    CircuitMetric {
        name: CACHE_BACKGROUND_HIT_RATE_PERCENT,
        category: CircuitMetricCategory::Cache,
        description: "Cache hit rate for the background thread.",
    },
    CircuitMetric {
        name: FOREGROUND_CACHE_OCCUPANCY,
        category: CircuitMetricCategory::Cache,
        description: "Occupancy of the foreground cache.",
    },
    CircuitMetric {
        name: BACKGROUND_CACHE_OCCUPANCY,
        category: CircuitMetricCategory::Cache,
        description: "Occupancy of the background cache.",
    },
    CircuitMetric {
        name: EXCHANGE_SERIALIZATION_TIME_SECONDS,
        category: CircuitMetricCategory::Multihost,
        description: "Time spent serializing data to send to other hosts.",
    },
    CircuitMetric {
        name: EXCHANGE_SERIALIZED_BYTES,
        category: CircuitMetricCategory::Multihost,
        description: "Amount of data serialized to send to other hosts.",
    },
    CircuitMetric {
        name: EXCHANGE_DESERIALIZATION_TIME_SECONDS,
        category: CircuitMetricCategory::Multihost,
        description: "Time spent deserializing data received from other hosts.",
    },
    CircuitMetric {
        name: EXCHANGE_DESERIALIZED_BYTES,
        category: CircuitMetricCategory::Multihost,
        description: "Amount of serialized data received from other hosts.",
    },
];

/// An operator's location within the source program
pub type OperatorLocation = Option<&'static Location<'static>>;

#[macro_export]
macro_rules! metadata {
    ($($name:expr_2021 => $value:expr_2021),* $(,)?) => {
        [$(($crate::circuit::metadata::MetricReading::new($name, Vec::new(), $crate::circuit::metadata::MetaItem::from($value))),)*]
    };
}
