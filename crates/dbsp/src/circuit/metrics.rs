//! Storage metrics.
//!
//! The constants defined in this module are the names of metrics that the
//! backends maintain via [`metrics`] crate interfaces.

use std::{
    sync::{
        Mutex,
        atomic::{AtomicU64, AtomicUsize},
    },
    time::Duration,
};

use feldera_storage::histogram::{ExponentialHistogram, SlidingHistogram};

/// Total number of files created.
pub static FILES_CREATED: AtomicU64 = AtomicU64::new(0);

/// Total number of files deleted.
pub static FILES_DELETED: AtomicU64 = AtomicU64::new(0);

/// Number of data files in storage that the process has open now: those that
/// `PosixBackend` is writing or reading.
///
/// Each of these files uses a file descriptor. Storage also uses a few file
/// descriptors that this does not count, such as its lock file.
pub static FILES_OPEN: AtomicU64 = AtomicU64::new(0);

/// Total number of files fsynced to stable storage individually.
///
/// A backend that makes a checkpoint durable in one operation, such as
/// `syncfs`, does not sync its files one by one and so does not count them
/// here.
pub static FILES_SYNCED: AtomicU64 = AtomicU64::new(0);

/// Time in nanoseconds a worker was stalled waiting for more merges to complete.
pub static COMPACTION_STALL_TIME_NANOSECONDS: AtomicU64 = AtomicU64::new(0);

/// Number of records dropped due to LATENESS annotations
pub static TOTAL_LATE_RECORDS: AtomicU64 = AtomicU64::new(0);

/// Total number of DBSP steps executed.
pub static DBSP_STEP: AtomicU64 = AtomicU64::new(0);

/// Latency of recent DBSP steps, in microseconds.
pub static DBSP_STEP_LATENCY_MICROSECONDS: Mutex<SlidingHistogram> =
    Mutex::new(SlidingHistogram::new(1000, Duration::from_secs(60)));

/// Latency of individual operator commits, in microseconds.
pub static DBSP_OPERATOR_COMMIT_LATENCY_MICROSECONDS: ExponentialHistogram =
    ExponentialHistogram::new();

/// Number of exchange messages received from other hosts, in a multihost
/// pipeline.
pub static EXCHANGE_MESSAGES_RECEIVED: AtomicUsize = AtomicUsize::new(0);

/// The subset of [EXCHANGE_MESSAGES_RECEIVED] that were duplicates.
///
/// Duplicates occur when a connection between hosts drops and is reestablished.
/// In a healthy pipeline, this value should be zero or a tiny fraction of
/// [EXCHANGE_MESSAGES_RECEIVED].
pub static DUPLICATE_EXCHANGE_MESSAGES_RECEIVED: AtomicUsize = AtomicUsize::new(0);
