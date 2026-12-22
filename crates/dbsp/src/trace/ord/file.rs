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
use std::sync::atomic::Ordering;
pub use val_batch::{FileValBatch, FileValBatchFactories};
pub use wset_batch::{FileWSet, FileWSetFactories};

trait UnwrapStorage<T> {
    fn unwrap_storage(self) -> T;
}

impl<T> UnwrapStorage<T> for Result<T, StorageError> {
    fn unwrap_storage(self) -> T {
        fn inner(error: StorageError) -> ! {
            let os_error = error.os_error();
            unwrap_storage_failed(error, os_error);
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
            let os_error = match &error {
                ReaderError::Storage(error) => error.os_error(),
                _ => None,
            };
            unwrap_storage_failed(error, os_error);
        }

        match self {
            Ok(t) => t,
            Err(error) => inner(error),
        }
    }
}

fn unwrap_storage_failed(error: impl Display, os_error: Option<i32>) -> ! {
    panic!("{}", storage_failed_message(error, os_error));
}

/// Returns the process's soft limit on open files, if it is known.
fn open_files_limit() -> Option<u64> {
    getrlimit(Resource::RLIMIT_NOFILE)
        .ok()
        .map(|(soft, _hard)| soft)
}

fn storage_failed_message(error: impl Display, os_error: Option<i32>) -> String {
    let too_many_open_files = match os_error {
        Some(libc::EMFILE) => Some((
            "The process reached its limit on open files",
            r#" * Increase the open-file limit of the pipeline's container.  The pipeline
   sets its soft limit to the hard limit when it starts, so increase the hard
   limit (`nofile`) in the container runtime."#,
        )),
        Some(libc::ENFILE) => Some((
            "The system reached its limit on open files, for all processes together",
            r#" * Increase the system's limit on open files (`fs.file-max`) on the host
   that runs the pipeline, or run fewer processes on that host."#,
        )),
        _ => None,
    };
    if let Some((cause, first_action)) = too_many_open_files {
        let limit = open_files_limit().map_or_else(|| "unknown".into(), |limit| limit.to_string());
        let files_open = FILES_OPEN.load(Ordering::Relaxed);
        format!(
            r#"The pipeline crashed because storage I/O failed: {error}.

{cause}.  The process's limit is {limit}, and storage had {files_open} data
files open.  This is not a lack of storage space, so a larger storage volume
does not help.

Each batch of data on storage keeps its file open, so the number of open files
increases with the number of workers and with the data on storage.  Memory
pressure puts more batches on storage.  The crash will likely happen again, so
do one of these actions before you restart the pipeline:

{first_action}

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
    use std::io::Error as IoError;

    fn message(errno: i32) -> String {
        let error = StorageError::io(
            &IoError::from_raw_os_error(errno),
            "create",
            "w2-x.feldera.mut",
        );
        let os_error = error.os_error();
        storage_failed_message(ReaderError::Storage(error), os_error)
    }

    #[cfg(unix)]
    #[test]
    fn emfile_has_own_text() {
        let text = message(libc::EMFILE);
        assert!(text.contains("w2-x.feldera.mut: create failed"), "{text}");
        assert!(text.contains("The process reached its limit"), "{text}");
        assert!(!text.contains("fs.file-max"), "{text}");
        assert!(!text.contains("storage_max"), "{text}");
    }

    #[cfg(unix)]
    #[test]
    fn enfile_has_own_text() {
        let text = message(libc::ENFILE);
        assert!(text.contains("The system reached its limit"), "{text}");
        assert!(text.contains("fs.file-max"), "{text}");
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
        let text = storage_failed_message("corrupt", None);
        assert!(text.contains("storage_max"), "{text}");
    }
}
