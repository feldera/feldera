//! Trace and batch implementations based on files.

pub mod indexed_wset_batch;
pub mod key_batch;
pub mod val_batch;
pub mod wset_batch;

use crate::circuit::metrics::FILES_OPEN;
use crate::storage::file::reader::Error as ReaderError;
use feldera_storage::error::StorageError;
pub use indexed_wset_batch::{FileIndexedWSet, FileIndexedWSetFactories};
pub use key_batch::{FileKeyBatch, FileKeyBatchFactories};
use nix::sys::resource::{Resource, getrlimit};
use std::fmt::Display;
use std::io::ErrorKind;
use std::sync::atomic::Ordering;
pub use val_batch::{FileValBatch, FileValBatchFactories};
pub use wset_batch::{FileWSet, FileWSetFactories};

trait UnwrapStorage<T> {
    fn unwrap_storage(self) -> T;
}

impl<T> UnwrapStorage<T> for Result<T, StorageError> {
    fn unwrap_storage(self) -> T {
        fn inner(error: StorageError) -> ! {
            let kind = error.kind();
            unwrap_storage_failed(error, Some(kind));
        }

        match self {
            Ok(t) => t,
            Err(error) => inner(error),
        }
    }
}

impl<T> UnwrapStorage<T> for Result<T, ReaderError> {
    fn unwrap_storage(self) -> T {
        fn inner(error: ReaderError) -> ! {
            let kind = match &error {
                ReaderError::Storage(error) => Some(error.kind()),
                _ => None,
            };
            unwrap_storage_failed(error, kind);
        }

        match self {
            Ok(t) => t,
            Err(error) => inner(error),
        }
    }
}

fn unwrap_storage_failed(error: impl Display, kind: Option<ErrorKind>) -> ! {
    panic!("{}", storage_failed_message(error, kind));
}

/// Returns true if `kind` is `ErrorKind::TooManyOpenFiles` (`EMFILE`).
///
/// That variant is unstable, so we cannot name it. Its `Debug` text is its
/// name. On a toolchain without it, `EMFILE` is `Uncategorized` and this is
/// false.
fn is_too_many_open_files(kind: ErrorKind) -> bool {
    format!("{kind:?}") == "TooManyOpenFiles"
}

/// Returns the process's soft limit on open files, if it is known.
fn open_files_limit() -> Option<u64> {
    getrlimit(Resource::RLIMIT_NOFILE)
        .ok()
        .map(|(soft, _hard)| soft)
}

fn storage_failed_message(error: impl Display, kind: Option<ErrorKind>) -> String {
    if kind.is_some_and(is_too_many_open_files) {
        let limit = open_files_limit().map_or_else(|| "unknown".into(), |limit| limit.to_string());
        let files_open = FILES_OPEN.load(Ordering::Relaxed);
        format!(
            r#"The pipeline crashed because storage I/O failed: {error}.

The process reached its limit on open files ({limit}).  Storage had {files_open}
data files open.  This is not a lack of storage space, so a larger storage
volume does not help.

Each batch of data on storage keeps its file open, so the number of open files
increases with the number of workers and with the data on storage.  Memory
pressure puts more batches on storage.  The crash will likely happen again, so
do one of these actions before you restart the pipeline:

 * Increase the open-file limit of the pipeline's container.  The pipeline
   sets its soft limit to the hard limit when it starts, so increase the hard
   limit (`nofile`) in the container runtime.

 * Decrease the number of workers (`workers` in the runtime configuration).

 * Give the pipeline more memory (`resources.memory_max`), so that fewer
   batches go to storage.

Afterward, restart the pipeline with ▶️ Start or the "/start" API call.

If these suggestions do not help, please report the issue to the Feldera team.
"#
        )
    } else {
        format!(
            r#"The pipeline crashed because storage I/O failed: {error}.

The crash was likely caused by storage exhaustion or storage failure, which will
likely happen again, so it is not recommended to automatically restart the
pipeline.  To avoid repeating the crash, take some remedial action first, such
as one of the following:

 * Reconfigure the container to use a larger storage volume by increasing
   `resources.storage_max` (combine it with `resources.storage_min` for
   autoscaling: then `min` is the reserved baseline, and `max` the autoscaling
   limit); see https://docs.feldera.com/pipelines/configuration#resizing-a-running-pipeline.
   If this requires clearing storage, and the pipeline had a checkpoint
   synchronized to object storage (such as S3), consider setting
   `storage.backend.config.sync.start_from_checkpoint` in the runtime
   configuration to restart from the checkpoint.

 * Tune your SQL program to use fewer resources.  (Editing the SQL
   program requires clearing storage, which deletes checkpoints.)

Afterward, restart the pipeline with ▶️ Start or the "/start" API call.

If these suggestions do not help, or you do not believe the crash was caused
by storage exhaustion or failure, please report the issue to the Feldera team.
"#
        )
    }
}

#[cfg(test)]
mod test {
    use super::{ReaderError, storage_failed_message};
    use feldera_storage::error::StorageError;
    use std::io::{Error as IoError, ErrorKind};

    fn message(errno: i32) -> String {
        let error = StorageError::stdio(
            IoError::from_raw_os_error(errno).kind(),
            "create",
            "w2-x.feldera.mut",
        );
        let kind = error.kind();
        storage_failed_message(ReaderError::Storage(error), Some(kind))
    }

    #[cfg(unix)]
    #[test]
    fn emfile_has_own_text() {
        let text = message(libc::EMFILE);
        assert!(text.contains("w2-x.feldera.mut: create failed"), "{text}");
        assert!(text.contains("limit on open files"), "{text}");
        assert!(!text.contains("storage_max"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn other_errors_keep_storage_text() {
        for errno in [libc::ENOSPC, libc::EIO] {
            let text = message(errno);
            assert!(text.contains("storage_max"), "{text}");
            assert!(!text.contains("limit on open files"), "{text}");
        }
        let text = storage_failed_message("corrupt", None::<ErrorKind>);
        assert!(text.contains("storage_max"), "{text}");
    }
}
