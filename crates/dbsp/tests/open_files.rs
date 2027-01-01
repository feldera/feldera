//! `FILES_OPEN` counts the storage files that the process has open.
//!
//! This test reads process-wide counters, so it must be the only test in this
//! file: a second test would run concurrently and count into the same totals.
#![deny(clippy::disallowed_methods)]

use dbsp::circuit::metrics::FILES_OPEN;
use dbsp::storage::backend::posixio_impl::PosixBackend;
use feldera_storage::{StorageBackend, fbuf::FBuf};
use feldera_types::config::{FileBackendConfig, StorageCacheConfig};
use std::sync::Arc;
use std::sync::atomic::Ordering;

fn files_open() -> u64 {
    FILES_OPEN.load(Ordering::Relaxed)
}

/// Keep this the only `#[test]` in this file: it reads process-global counters,
/// so a second test would run concurrently and make both flaky.
#[test]
fn open_files_are_counted() {
    let tmpdir = tempfile::tempdir().unwrap();
    let backend: Arc<dyn StorageBackend> = Arc::new(PosixBackend::new(
        tmpdir.path(),
        StorageCacheConfig::default(),
        &FileBackendConfig::default(),
    ));
    assert_eq!(
        files_open(),
        0,
        "test must own the process to read a global counter"
    );

    // A file is open from when it is created until its reader is dropped.
    let mut writer = backend.create().unwrap();
    assert_eq!(files_open(), 1, "a writer keeps its file open");
    writer.write_block(FBuf::from_slice(&[0xa5; 512])).unwrap();
    let reader = writer.complete().unwrap();
    assert_eq!(files_open(), 1, "complete() hands the file to the reader");
    let path = reader.path().clone();
    reader.mark_for_checkpoint();
    drop(reader);
    assert_eq!(files_open(), 0, "dropping the reader closes the file");
    let reopened = backend.open(&path).unwrap();
    assert_eq!(files_open(), 1, "open() keeps the file open");
    drop(reopened);
    assert_eq!(files_open(), 0);
}
