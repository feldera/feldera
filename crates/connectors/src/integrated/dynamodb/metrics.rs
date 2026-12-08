//! Connector-specific metrics for the DynamoDB output connector.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use feldera_adapterlib::metrics::{ConnectorHistogram, ConnectorMetrics, ValueType};
use feldera_storage::histogram::ExponentialHistogram;

/// DynamoDB-specific metrics exported to Prometheus alongside the standard
/// output-endpoint statistics.
#[derive(Default)]
pub(crate) struct DynamoDBOutputMetrics {
    /// Write retries performed against DynamoDB, counted as each retry starts,
    /// so a chunk that still retries or that gave up shows here.  A rising
    /// value signals throttling or contention on the target table.
    retries: AtomicU64,

    /// Chunks in a retry loop right now.  Zero is activity, not health: the
    /// last chunk may have given up.
    retrying_chunks: AtomicU64,

    /// Item-writes rejected by DynamoDB for lack of capacity, counted each time
    /// `BatchWriteItem` returns them as unprocessed.  Unlike `retries`, which
    /// counts retry rounds regardless of cause, this isolates throttling and
    /// points at raising table capacity rather than connector concurrency.
    throttled_items: AtomicU64,

    /// `TransactWriteItems` requests that failed, retried or not, other than
    /// cancellations caused only by condition checks.  This is the
    /// transactional-mode analogue of `throttled_items`: in transactional mode a
    /// failure surfaces as a whole-request error rather than as unprocessed
    /// items.
    transact_write_failures: AtomicU64,

    /// Output records dropped after exhausting the configured write retries,
    /// or because the write failed with an error that a retry cannot fix.
    /// The latter happens with unbounded retries too.  A non-zero value means
    /// data failed to reach the target table and was discarded.  Records in
    /// flight when the pipeline stops are not counted: the connector did not
    /// discard them.
    failed_items: AtomicU64,

    /// Output records dropped because they exceed DynamoDB's 400 KB item-size
    /// limit.  Such a record can never be written, so the connector drops it
    /// while encoding rather than letting it fail the `BatchWriteItem` chunk or
    /// `TransactWriteItems` transaction it would otherwise share with valid
    /// records.  A non-zero value means data was discarded.
    oversized_items_dropped: AtomicU64,

    /// Distribution of the time that worker threads spent blocked waiting for a
    /// write slot (the per-worker `max_concurrent_requests` semaphore).  A
    /// shift toward longer waits is backpressure: the connector is producing
    /// writes faster than DynamoDB accepts them, so consider raising
    /// `max_concurrent_requests` or table capacity.  Recorded and exported in
    /// microseconds.
    semaphore_wait_ms: ExponentialHistogram,

    /// Worker threads that wait for a write slot right now.  The histogram
    /// above records a wait only when it ends, so a wait behind a chunk that
    /// retries without end shows only here.
    workers_waiting_for_slot: AtomicU64,

    /// `BatchWriteItem` / `TransactWriteItems` requests submitted.  This is the
    /// DynamoDB request count that drives both cost and throttling.
    write_chunks: AtomicU64,

    /// Distribution of the time spent awaiting individual DynamoDB write API
    /// calls. Each retry attempt records a separate observation.
    write_call_latency: ExponentialHistogram,

    /// Output records skipped because their key was not unique.  A non-zero
    /// value points to a view that does not satisfy the connector's uniqueness
    /// requirement.
    duplicate_keys_skipped: AtomicU64,

    /// Writes discarded because their configured condition expression was not
    /// met (for example an `attribute_not_exists` guard on an existing key).
    /// This is the intended, non-error path of conditional writes: the count is
    /// how many writes the condition suppressed, such as duplicates prevented
    /// across a pipeline restart.
    condition_check_failures: AtomicU64,
}

impl DynamoDBOutputMetrics {
    /// Add the retries performed while committing a batch.
    pub(super) fn record_retries(&self, retries: u64) {
        self.retries.fetch_add(retries, Ordering::Relaxed);
    }

    /// Set the number of chunks in a retry loop right now.
    pub(super) fn set_retrying_chunks(&self, count: u64) {
        self.retrying_chunks.store(count, Ordering::Relaxed);
    }

    /// Add `count` item-writes returned by DynamoDB as unprocessed (throttled).
    pub(super) fn record_throttled_items(&self, count: u64) {
        self.throttled_items.fetch_add(count, Ordering::Relaxed);
    }

    /// Record a failed `TransactWriteItems` request, retried or not.
    pub(super) fn record_transact_write_failure(&self) {
        self.transact_write_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// Add `count` records dropped after exhausting the configured retries or
    /// after an error that a retry cannot fix.
    pub(super) fn record_failed_items(&self, count: u64) {
        self.failed_items.fetch_add(count, Ordering::Relaxed);
    }

    /// Record an output record dropped for exceeding the DynamoDB item-size limit.
    pub(super) fn record_oversized_item_dropped(&self) {
        self.oversized_items_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a worker starts to wait for a write slot.
    pub(super) fn start_slot_wait(&self) {
        self.workers_waiting_for_slot
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record that a worker stopped waiting for a write slot.
    pub(super) fn end_slot_wait(&self) {
        self.workers_waiting_for_slot
            .fetch_sub(1, Ordering::Relaxed);
    }

    /// Record the time a worker spent blocked acquiring a write slot.
    pub(super) fn record_semaphore_wait(&self, elapsed: Duration) {
        self.semaphore_wait_ms.record_duration(elapsed);
    }

    /// Record submission of a single DynamoDB write chunk.
    pub(super) fn record_write_chunk(&self) {
        self.write_chunks.fetch_add(1, Ordering::Relaxed);
    }

    /// Record the latency of a single DynamoDB write API call attempt.
    pub(super) fn record_write_call_latency(&self, elapsed: Duration) {
        self.write_call_latency.record_duration(elapsed);
    }

    /// Record an output record skipped due to a non-unique key.
    pub(super) fn record_duplicate_key_skip(&self) {
        self.duplicate_keys_skipped.fetch_add(1, Ordering::Relaxed);
    }

    /// Add `count` writes discarded because their condition expression was not met.
    pub(super) fn record_condition_check_failures(&self, count: u64) {
        self.condition_check_failures
            .fetch_add(count, Ordering::Relaxed);
    }
}

impl ConnectorMetrics for DynamoDBOutputMetrics {
    fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
        vec![
            (
                "dynamodb_output_retries_total",
                "Total number of DynamoDB write retries started by the output connector, \
                 including those of chunks that still retry or that gave up.",
                ValueType::Counter,
                self.retries.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_retrying_chunks",
                "Number of DynamoDB write chunks in a retry loop right now.",
                ValueType::Gauge,
                self.retrying_chunks.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_workers_waiting_for_slot",
                "Number of worker threads that wait for a write slot right now.",
                ValueType::Gauge,
                self.workers_waiting_for_slot.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_throttled_items_total",
                "Total number of item-writes returned by DynamoDB as unprocessed due to \
                 insufficient capacity (throttling).",
                ValueType::Counter,
                self.throttled_items.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_transact_write_failures_total",
                "Total number of TransactWriteItems requests that failed, retried or not, \
                 other than cancellations caused only by condition checks.",
                ValueType::Counter,
                self.transact_write_failures.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_failed_items_total",
                "Total number of output records dropped after exhausting the configured write \
                 retries or after a write error that a retry cannot fix.",
                ValueType::Counter,
                self.failed_items.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_oversized_items_dropped_total",
                "Total number of output records dropped because they exceed DynamoDB's 400 KB \
                 item-size limit.",
                ValueType::Counter,
                self.oversized_items_dropped.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_write_chunks_total",
                "Total number of DynamoDB write chunks (BatchWriteItem/TransactWriteItems requests) \
                 submitted by the output connector.",
                ValueType::Counter,
                self.write_chunks.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_duplicate_keys_skipped_total",
                "Total number of output records skipped because their key was not unique.",
                ValueType::Counter,
                self.duplicate_keys_skipped.load(Ordering::Relaxed) as f64,
            ),
            (
                "dynamodb_output_condition_check_failures_total",
                "Total number of writes discarded because their configured condition expression \
                 was not met.",
                ValueType::Counter,
                self.condition_check_failures.load(Ordering::Relaxed) as f64,
            ),
        ]
    }

    fn histograms(&self) -> Vec<ConnectorHistogram> {
        vec![
            ConnectorHistogram {
                name: "dynamodb_output_semaphore_wait_microseconds",
                help: "Time worker threads spent blocked waiting for a write slot (the per-worker \
                       max_concurrent_requests semaphore).",
                snapshot: self.semaphore_wait_ms.snapshot(),
            },
            ConnectorHistogram {
                name: "dynamodb_output_write_call_latency_microseconds",
                help: "Latency of individual DynamoDB write API calls \
                       (BatchWriteItem/TransactWriteItems), including retry attempts.",
                snapshot: self.write_call_latency.snapshot(),
            },
        ]
    }
}
