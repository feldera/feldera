//! A checkpoint's `CommitSet` must make its files durable in one batch rather
//! than one fsync at a time.
//!
//! The two strategies differ in what they call, not in what they guarantee, so
//! each is pinned by how many per-file syncs it records: `per_file` fsyncs once
//! per file, `syncfs` makes one syscall and fsyncs nothing. Either way the
//! checkpoint is timed once, which is what makes them comparable.
//!
//! The histograms and `FILES_OPEN` are process-wide, so this must be the only
//! test in this file; a second test would run concurrently and record into the
//! same totals.
#![deny(clippy::disallowed_methods)]

use dbsp::circuit::metrics::FILES_OPEN;
use dbsp::storage::backend::posixio_impl::PosixBackend;
use feldera_storage::metrics::{COMMIT_ALL_LATENCY_MICROSECONDS, SYNC_LATENCY_MICROSECONDS};
use feldera_storage::{CommitSet, PerFileCommitSet, StorageBackend, commit_each, fbuf::FBuf};
use feldera_types::config::{FileBackendConfig, StorageCacheConfig, StorageSyncMode};
use std::sync::Arc;
use std::sync::atomic::Ordering;

const FILES: usize = 12;

fn backend(path: &std::path::Path, sync_mode: StorageSyncMode) -> Arc<dyn StorageBackend> {
    Arc::new(PosixBackend::new(
        path,
        StorageCacheConfig::default(),
        &FileBackendConfig {
            sync_mode: Some(sync_mode),
            ..Default::default()
        },
    ))
}

/// Writes [FILES] files with `backend` and adds them to `files`.
fn write_files(backend: &Arc<dyn StorageBackend>, files: &dyn CommitSet) {
    for i in 0..FILES {
        let path = format!("file-{i}").into();
        files
            .add(
                backend
                    .write(&path, FBuf::from_slice(&[i as u8; 512]))
                    .unwrap(),
            )
            .unwrap();
    }
}

fn files_open() -> u64 {
    FILES_OPEN.load(Ordering::Relaxed)
}

/// Observations recorded so far, as (per-file syncs, checkpoint commits).
///
/// A histogram counts its observations as well as timing them, so these need no
/// separate counters.
fn counts() -> (u64, u64) {
    let total = |histogram: &feldera_storage::histogram::ExponentialHistogram| {
        histogram
            .snapshot()
            .iter_buckets()
            .map(|bucket| bucket.count)
            .sum()
    };
    (
        total(&SYNC_LATENCY_MICROSECONDS),
        total(&COMMIT_ALL_LATENCY_MICROSECONDS),
    )
}

/// Keep this the only `#[test]` in this file: it reads process-global
/// histograms, so a second test would run concurrently and make both flaky.
#[test]
fn commit_all_batches_by_strategy() {
    let tmpdir = tempfile::tempdir().unwrap();
    assert_eq!(counts(), (0, 0), "test must own the process");

    // per_file: one fsync per file, no filesystem sync. Writing the files must
    // not sync anything on its own, which is what keeps them off the worker
    // threads. The set keeps each file open until it is durable.
    let per_file = backend(&tmpdir.path().join("per-file"), StorageSyncMode::PerFile);
    let open_before = files_open();
    let files = per_file.commit_set();
    write_files(&per_file, &*files);
    assert_eq!(counts(), (0, 0), "writing must not sync");
    assert_eq!(
        files_open(),
        open_before + FILES as u64,
        "per_file keeps each file open"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (FILES as u64, 1),
        "per_file fsyncs each file, and the checkpoint is timed once"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (FILES as u64, 1),
        "a second commit has no files, so it syncs and times nothing"
    );
    drop(files);
    assert_eq!(
        files_open(),
        open_before,
        "dropping the set closes the files"
    );

    // per_file in groups: the set fsyncs each full group as files are added,
    // but the checkpoint is still one observation, recorded by `commit`.
    let grouped = backend(&tmpdir.path().join("grouped"), StorageSyncMode::PerFile);
    let files = PerFileCommitSet::new(commit_each).with_group_files(5);
    write_files(&grouped, &files);
    assert_eq!(
        counts(),
        (FILES as u64 + 10, 1),
        "2 full groups fsync as they fill, and nothing is timed yet"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (2 * FILES as u64, 2),
        "the rest fsyncs, and the checkpoint is timed once"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (2 * FILES as u64, 2),
        "a second commit does not record the first one's time again"
    );

    // syncfs only exists on Linux; anywhere else `Syncfs` is refused and falls
    // back to per-file, which would fail every assertion below.
    #[cfg(not(target_os = "linux"))]
    let _ = tmpdir;
    #[cfg(target_os = "linux")]
    syncfs_half(&tmpdir);
}

/// The syncfs half of the test above, which only applies on Linux.
///
/// Note that this really does sync the whole filesystem holding the temporary
/// directory, usually the machine's root. That is correct and it is what the
/// strategy does in production, but it writes back unrelated data, so keep the
/// file count here small.
#[cfg(target_os = "linux")]
fn syncfs_half(tmpdir: &tempfile::TempDir) {
    // One syscall, whatever the file count, and no per-file fsync.
    let syncfs = backend(&tmpdir.path().join("syncfs"), StorageSyncMode::Syncfs);
    let open_before = files_open();
    let files = syncfs.commit_set();
    write_files(&syncfs, &*files);
    assert_eq!(counts(), (2 * FILES as u64, 2), "writing must not sync");
    assert_eq!(
        files_open(),
        open_before,
        "syncfs keeps none of the files open"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (2 * FILES as u64, 3),
        "syncfs fsyncs no individual file, and the checkpoint is timed once"
    );
    files.commit().unwrap();
    assert_eq!(
        counts(),
        (2 * FILES as u64, 3),
        "a second commit has no files, so it syncs and times nothing"
    );

    // An empty checkpoint has nothing to make durable, so it must neither sync
    // nor record a timing that says a sync of nothing was fast.
    syncfs.commit_set().commit().unwrap();
    assert_eq!(
        counts(),
        (2 * FILES as u64, 3),
        "no files means no sync and no timing"
    );
}
