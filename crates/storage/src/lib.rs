//! Common Types and Trait Definition for Storage in Feldera.

use std::collections::HashSet;
use std::fmt::Debug;
use std::io::{Cursor, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use feldera_types::checkpoint::{CheckpointDependencies, CheckpointMetadata, PSpineBatches};
use feldera_types::config::{StorageBackendConfig, StorageConfig, StorageOptions};
use feldera_types::constants::{CHECKPOINT_DEPENDENCIES, CREATE_FILE_EXTENSION};
use serde::de::DeserializeOwned;
use tracing::warn;
use uuid::Uuid;

use crate::block::BlockLocation;
use crate::error::StorageError;
use crate::fbuf::FBuf;
use crate::file::FileId;
use crate::metrics::COMMIT_ALL_LATENCY_MICROSECONDS;

pub use object_store::path::{Path as StoragePath, PathPart as StoragePathPart};

pub mod block;
pub mod checkpoint_synchronizer;
pub mod disk;
pub mod error;
pub mod fbuf;
pub mod file;
pub mod histogram;
pub mod metrics;
pub mod tokio;

/// Helper function that appends to a [`PathBuf`].
pub fn append_to_path(p: PathBuf, s: &str) -> PathBuf {
    let mut p = p.into_os_string();
    p.push(s);
    p.into()
}

pub trait StorageBackendFactory: Sync {
    fn backend(&self) -> &'static str;
    fn create(
        &self,
        storage_config: &StorageConfig,
        backend_config: &StorageBackendConfig,
    ) -> Result<Arc<dyn StorageBackend>, StorageError>;
}

inventory::collect!(&'static dyn StorageBackendFactory);

/// A storage backend.
pub trait StorageBackend: Send + Sync {
    /// Create a new file with the given `name`, automatically creating any
    /// parent directories within `name` that don't already exist.
    fn create_named(&self, name: &StoragePath) -> Result<Box<dyn FileWriter>, StorageError>;

    /// Creates a new persistent file used for writing data. The backend selects
    /// a name.
    fn create(&self) -> Result<Box<dyn FileWriter>, StorageError> {
        self.create_with_prefix(&StoragePath::default())
    }

    /// Creates a new persistent file used for writing data, giving the file's
    /// name the specified `prefix`. See also [`create`](Self::create).
    fn create_with_prefix(
        &self,
        prefix: &StoragePath,
    ) -> Result<Box<dyn FileWriter>, StorageError> {
        let uuid = Uuid::now_v7();
        let name = format!("{}{}{}", prefix, uuid, CREATE_FILE_EXTENSION);
        self.create_named(&name.into())
    }

    /// Opens `name` for reading.
    fn open(&self, name: &StoragePath) -> Result<Arc<dyn FileReader>, StorageError>;

    /// Returns the base directory path on the local file system if the storage backend
    /// uses local disk.
    fn file_system_path(&self) -> Option<&Path> {
        None
    }

    /// Calls `cb` with the name and type of each file under `parent`. This is a
    /// non-recursive list: it does not include files under sub-directories of
    /// `parent`.
    ///
    /// This method can report two classes of errors:
    ///
    /// - The return value indicates errors that could prevent `cb` from being
    ///   called for some or all of the files in the directory.  These errors
    ///   indicate that `parent` does not exist or cannot be (fully) read
    ///   successfully.  If more than one such error occurs, the method returns
    ///   the last one.
    ///
    /// - [DirEntry::file_type] in the argument to the callback reports errors
    ///   obtaining the file type.  Errors reported this way only mean that
    ///   there was a problem obtaining metadata for the file itself.
    fn list(&self, parent: &StoragePath, cb: &mut dyn FnMut(DirEntry)) -> Result<(), StorageError>;

    fn delete(&self, name: &StoragePath) -> Result<(), StorageError>;

    fn delete_recursive(&self, name: &StoragePath) -> Result<(), StorageError>;

    fn delete_if_exists(&self, name: &StoragePath) -> Result<(), StorageError> {
        match self.delete(name) {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            other => other,
        }
    }

    fn exists(&self, name: &StoragePath) -> Result<bool, StorageError> {
        match self.open(name) {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Reads `name` and returns its contents.  The file `name` is relative to
    /// the base of the storage backend.
    fn read(&self, name: &StoragePath) -> Result<Arc<FBuf>, StorageError> {
        let reader = self.open(name)?;
        let size = reader.get_size()?.try_into().unwrap();
        reader.read_block(BlockLocation { offset: 0, size })
    }

    /// Writes `content` to `name`, automatically creating any parent
    /// directories within `name` that don't already exist.
    ///
    /// The returned file is readable but not durable. To make it durable, the
    /// caller must either call `commit` on it or hand it to the checkpoint
    /// commit phase.
    #[must_use = "the file is not durable until this committer is committed"]
    fn write(
        &self,
        name: &StoragePath,
        content: FBuf,
    ) -> Result<Arc<dyn FileCommitter>, StorageError> {
        let mut writer = self.create_named(name)?;
        writer.write_block(content)?;
        let reader = writer.complete()?;
        reader.mark_for_checkpoint();
        Ok(reader)
    }

    /// Returns an empty set to collect a checkpoint's files in. The threads
    /// that write the checkpoint share it, and then make all of its files
    /// durable with [CommitSet::commit].
    ///
    /// The default makes the files durable one by one, with [commit_each]. A
    /// backend whose [FileCommitter::commit] does nothing should return a
    /// [NoopCommitSet].
    fn commit_set(&self) -> Arc<dyn CommitSet> {
        Arc::new(PerFileCommitSet::new(commit_each))
    }

    /// Flushes the directory entry metadata for `dir` to stable storage.
    ///
    /// POSIX `fsync(file)` guarantees the file's data is durable but says
    /// nothing about whether the file's name in its parent directory is
    /// durable. After renaming files into a directory or creating new
    /// subdirectories, the caller can use this barrier to make those
    /// directory entries durable in one syscall.
    ///
    /// Backends that do not have a meaningful notion of directory
    /// durability (e.g. object stores) may treat this as a no-op.
    fn fsync_dir(&self, _dir: &StoragePath) -> Result<(), StorageError> {
        Ok(())
    }

    /// Returns a value that represents the number of bytes of storage in use.
    /// The storage backend updates this value when its own functions cause more
    /// or less storage to be used:
    ///
    /// - Writing to a file.
    ///
    /// - Deleting a file (by dropping a [FileWriter] without completing, or by
    ///   dropping a [FileReader] without marking it for a checkpoint, or by
    ///   calling functions to delete files.
    ///
    /// The backend is *not* required to:
    ///
    /// - Initially report how much storage is in use. Instead, it just starts
    ///   out at zero. The client can traverse the storage itself and store the
    ///   correct initial value.
    ///
    /// - Detect changes made by a different backend or outside any backend.
    ///
    /// The value is signed because the problems above can cause it to become
    /// negative.
    fn usage(&self) -> Arc<AtomicI64>;
}

impl dyn StorageBackend {
    /// Creates and returns a new backend configured according to `config` and `options`.
    pub fn new(
        config: &StorageConfig,
        options: &StorageOptions,
    ) -> Result<Arc<Self>, StorageError> {
        Self::warn_about_tmpfs(config.path());
        for variable_provider in inventory::iter::<&dyn StorageBackendFactory> {
            if variable_provider.backend() == options.backend.to_string() {
                return variable_provider.create(config, &options.backend);
            }
        }
        Err(StorageError::BackendNotSupported(Box::new(
            options.backend.clone(),
        )))
    }

    fn is_tmpfs(_path: &Path) -> bool {
        #[cfg(target_os = "linux")]
        {
            use nix::sys::statfs;
            statfs::statfs(_path).is_ok_and(|s| s.filesystem_type() == statfs::TMPFS_MAGIC)
        }

        #[cfg(not(target_os = "linux"))]
        false
    }

    fn warn_about_tmpfs(path: &Path) {
        if Self::is_tmpfs(path) {
            static ONCE: std::sync::Once = std::sync::Once::new();
            ONCE.call_once(|| {
                warn!("initializing storage on in-memory tmpfs filesystem at {}; consider configuring physical storage", path.display())
            });
        }
    }

    pub fn gather_batches_for_checkpoint_uuid(
        &self,
        cpm: uuid::Uuid,
    ) -> Result<HashSet<StoragePath>, StorageError> {
        assert!(!cpm.is_nil());

        let checkpoint_dir: StoragePath = cpm.to_string().into();

        // `dependencies.json` holds the authoritative snapshot of every
        // batch referenced by the checkpoint at commit time. Prefer it
        // over the per-spine `pspine-batches-*.dat` scan below: a valid
        // commit always writes it, and it captures the full list in one
        // place so a single read suffices. See `CheckpointDependencies`
        // for the accepted JSON forms.
        let deps_path = checkpoint_dir.clone().join(CHECKPOINT_DEPENDENCIES);
        match self.read_json::<CheckpointDependencies>(&deps_path) {
            Ok(deps) => {
                return Ok(deps
                    .batches()
                    .iter()
                    .map(|b| StoragePath::from(b.as_str()))
                    .collect());
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                // Fall back to scanning per-spine sidecars. Predates the
                // `dependencies.json` snapshot entirely.
            }
            Err(error) => return Err(error),
        }

        // Legacy fallback. New checkpoints always carry a
        // `dependencies.json` (the early-return above), so this scan only
        // runs for checkpoints written before that file existed.
        // TODO: remove once no such old checkpoints remain in use.
        let mut spines = Vec::new();
        self.list(&checkpoint_dir, &mut |entry| {
            if let Some(filename) = entry.name.filename()
                && filename.starts_with("pspine-batches")
            {
                spines.push(entry.name);
            }
        })?;

        let mut batch_files_in_commit: HashSet<StoragePath> = HashSet::new();
        for spine in spines {
            let pspine_batches = self.read_json::<PSpineBatches>(&spine)?;
            for file in pspine_batches.files {
                batch_files_in_commit.insert(file.into());
            }
        }

        Ok(batch_files_in_commit)
    }

    pub fn gather_batches_for_checkpoint(
        &self,
        cpm: &CheckpointMetadata,
    ) -> Result<HashSet<StoragePath>, StorageError> {
        self.gather_batches_for_checkpoint_uuid(cpm.uuid)
    }
}

// For an explanation of the `+ '_` here, see:
// https://stackoverflow.com/questions/73495603/trait-problem-borrowed-data-escapes-outside-of-associated-function
impl dyn StorageBackend + '_ {
    /// Writes `content` to `name` as JSON, automatically creating any parent
    /// directories within `name` that don't already exist.
    ///
    /// The returned file is readable but not durable. To make it durable, the
    /// caller must either call `commit` on it or hand it to the checkpoint
    /// commit phase.
    #[must_use = "the file is not durable until this committer is committed"]
    pub fn write_json<V>(
        &self,
        name: &StoragePath,
        value: &V,
    ) -> Result<Arc<dyn FileCommitter>, StorageError>
    where
        V: serde::Serialize,
    {
        let mut content = FBuf::new();
        serde_json::to_writer(&mut content, value).unwrap();
        self.write(name, content)
    }

    /// Reads `name` as JSON.
    pub fn read_json<V>(&self, name: &StoragePath) -> Result<V, StorageError>
    where
        V: DeserializeOwned,
    {
        let content = self.read(name)?;
        serde_json::from_reader(Cursor::new(content.as_ref()))
            .map_err(|e| StorageError::JsonError(e.to_string()))
    }
}

/// A directory entry read by [StorageBackend::list].
pub struct DirEntry {
    /// File name.
    pub name: StoragePath,

    /// File type, if it could be obtained.
    pub file_type: Result<StorageFileType, StorageError>,
}

/// A file being read or written.
pub trait FileRw {
    /// Returns the file's unique ID.
    fn file_id(&self) -> FileId;

    /// Returns the file's path.
    fn path(&self) -> &StoragePath;
}

/// A file being written.
///
/// The file can't be read until it is completed with
/// [FileWriter::complete]. Until then, the file is temporary and will be
/// deleted if it is dropped.
pub trait FileWriter: Send + Sync + FileRw {
    /// Writes `data` at the end of the file. len()` must be a multiple of 512.
    /// Returns the data that was written encapsulated in an `Arc`.
    fn write_block(&mut self, data: FBuf) -> Result<Arc<FBuf>, StorageError>;

    /// Completes writing of a file and returns a reader for the file.
    ///
    /// The file will be deleted if the reader is dropped without calling
    /// [FileReader::mark_for_checkpoint].
    ///
    /// This makes the file readable, not durable. The contents survive a crash
    /// only once [FileCommitter::commit] returns for the reader, so a caller
    /// that needs durability must commit, either directly or by handing the
    /// reader to the checkpoint commit phase.
    fn complete(self: Box<Self>) -> Result<Arc<dyn FileReader>, StorageError>;
}

/// Allows a file to be committed to stable storage.
///
/// This is a supertrait of [FileReader] that only allows the commit operation.
/// It's somewhat surprising that a file that can't be written can be committed,
/// but it makes sense in the context of [FileWriter::complete] returning a
/// [FileReader] that isn't necessarily committed yet.  Making this a separate
/// trait allows code to split off a `FileCommitter` to hand to a piece of code
/// that only needs to be able to commit it.
pub trait FileCommitter: Send + Sync + Debug + FileRw {
    /// Commits the file to stable storage.
    fn commit(&self) -> Result<(), StorageError>;
}

/// A readable file.
pub trait FileReader: Send + Sync + Debug + FileRw + FileCommitter {
    /// Marks a file to be part of a checkpoint.
    ///
    /// This is used to prevent the file from being deleted when it is dropped.
    /// This is only useful for files obtained via [FileWriter::complete],
    /// because files that were opened with [StorageBackend::open] are never
    /// deleted on drop.
    fn mark_for_checkpoint(&self);

    /// Reads data at `location` from the file.  If successful, the result will
    /// be exactly the requested length; that is, this API treats read past EOF
    /// as an error.
    fn read_block(&self, location: BlockLocation) -> Result<Arc<FBuf>, StorageError>;

    /// Initiates an asynchronous read.  When the read completes, `callback`
    /// will be called.
    ///
    /// The default implementation is not actually asynchronous.
    #[allow(clippy::type_complexity)]
    fn read_async(
        &self,
        blocks: Vec<BlockLocation>,
        callback: Box<dyn FnOnce(Vec<Result<Arc<FBuf>, StorageError>>) + Send>,
    ) {
        default_read_async(self, blocks, callback);
    }

    /// Returns the file's size in bytes.
    fn get_size(&self) -> Result<u64, StorageError>;
}

/// The files of a checkpoint, collected so that they can be made durable
/// together. Get one from [StorageBackend::commit_set].
///
/// The threads that write a checkpoint share one set. Each adds its files with
/// [Self::add], and when all of them are done, one of them calls
/// [Self::commit].
pub trait CommitSet: Send + Sync + Debug {
    /// Adds `file`, which must be marked with [FileReader::mark_for_checkpoint]
    /// if it is a reader. This can make files in the set durable.
    fn add(&self, file: Arc<dyn FileCommitter>) -> Result<(), StorageError>;

    /// Makes durable every file added since the last call, and records the time
    /// spent making those files durable, including in [Self::add], as one
    /// observation in [COMMIT_ALL_LATENCY_MICROSECONDS]. If no files were
    /// added, it records nothing.
    fn commit(&self) -> Result<(), StorageError>;
}

/// A [CommitSet] for a backend whose files need nothing to become durable,
/// because its [FileCommitter::commit] does nothing. It keeps no files.
#[derive(Debug, Default)]
pub struct NoopCommitSet;

impl CommitSet for NoopCommitSet {
    fn add(&self, _file: Arc<dyn FileCommitter>) -> Result<(), StorageError> {
        Ok(())
    }

    fn commit(&self) -> Result<(), StorageError> {
        Ok(())
    }
}

/// Makes a group of files durable, for [PerFileCommitSet].
pub type SyncFiles = fn(&[Arc<dyn FileCommitter>]) -> Result<(), StorageError>;

/// Commits each of `files` in turn. This is a [SyncFiles].
///
/// It keeps only one sync in flight, so nothing the kernel does to batch them
/// applies. That is fine for a backend whose `commit` does nothing, but a
/// backend on a real file system should do better.
pub fn commit_each(files: &[Arc<dyn FileCommitter>]) -> Result<(), StorageError> {
    for file in files {
        file.commit()?;
    }
    Ok(())
}

/// How many files a [PerFileCommitSet] collects before it makes them durable,
/// by default.
pub const COMMIT_GROUP_FILES: usize = 1024;

/// A [CommitSet] for a backend that makes files durable one by one.
///
/// The set keeps each file open until the file is durable. A file that nothing
/// keeps open can lose a write error: the kernel records the error in the
/// file's inode, and it can evict the inode, so that a later fsync reports
/// success. To keep the number of open files bounded, the set makes its files
/// durable each time it has a group of them.
pub struct PerFileCommitSet {
    /// The files that are not durable yet.
    pending: Mutex<Vec<Arc<dyn FileCommitter>>>,

    /// The time spent making files durable. Making a group durable holds this
    /// lock, so that groups are made durable one at a time: then the total is
    /// the time that passed, not a sum of times that overlap.
    sync_time: Mutex<Duration>,

    /// How many files to collect before making them durable.
    group_files: usize,

    /// Makes a group of files durable.
    sync: SyncFiles,
}

impl PerFileCommitSet {
    /// Returns an empty set that makes its files durable with `sync`, in groups
    /// of [COMMIT_GROUP_FILES].
    pub fn new(sync: SyncFiles) -> Self {
        Self {
            pending: Mutex::new(Vec::new()),
            sync_time: Mutex::new(Duration::ZERO),
            group_files: COMMIT_GROUP_FILES,
            sync,
        }
    }

    /// Returns this set with groups of `group_files` files.
    pub fn with_group_files(mut self, group_files: usize) -> Self {
        self.group_files = group_files;
        self
    }

    /// Returns the number of files that are not durable yet.
    pub fn pending(&self) -> usize {
        self.pending.lock().unwrap().len()
    }

    /// Makes `files` durable and adds the time that took to the total.
    fn sync_group(&self, files: Vec<Arc<dyn FileCommitter>>) -> Result<(), StorageError> {
        let mut sync_time = self.sync_time.lock().unwrap();
        let start = Instant::now();
        let result = (self.sync)(&files);
        *sync_time += start.elapsed();
        result
    }
}

impl CommitSet for PerFileCommitSet {
    fn add(&self, file: Arc<dyn FileCommitter>) -> Result<(), StorageError> {
        let group = {
            let mut pending = self.pending.lock().unwrap();
            pending.push(file);
            (pending.len() >= self.group_files).then(|| std::mem::take(&mut *pending))
        };
        match group {
            Some(group) => self.sync_group(group),
            None => Ok(()),
        }
    }

    fn commit(&self) -> Result<(), StorageError> {
        let rest = std::mem::take(&mut *self.pending.lock().unwrap());
        if !rest.is_empty() {
            self.sync_group(rest)?;
        }
        let sync_time = std::mem::take(&mut *self.sync_time.lock().unwrap());
        if !sync_time.is_zero() {
            COMMIT_ALL_LATENCY_MICROSECONDS.record_duration(sync_time);
        }
        Ok(())
    }
}

impl Debug for PerFileCommitSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PerFileCommitSet")
            .field("pending", &self.pending())
            .field("group_files", &self.group_files)
            .finish()
    }
}

/// Default implementation for [FileReader::read_async].
///
/// This implementation is not actually asynchronous.
#[allow(clippy::type_complexity)]
pub fn default_read_async<R>(
    reader: &R,
    blocks: Vec<BlockLocation>,
    callback: Box<dyn FnOnce(Vec<Result<Arc<FBuf>, StorageError>>) + Send>,
) where
    R: FileReader + ?Sized,
{
    callback(
        blocks
            .into_iter()
            .map(|location| reader.read_block(location))
            .collect(),
    )
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StorageFileType {
    /// A regular file.
    File {
        /// File size in bytes.
        size: u64,
    },

    /// A directory.
    ///
    /// Only some kinds of storage backends support directories. The ones that
    /// don't still allow files to be named hierarchically, but they don't
    /// support creating or deleting directories independently from the files in
    /// them. That is, with such a backend, a directory is effectively created
    /// by creating a file in it, and is effectively deleted when the last file
    /// in it is deleted.
    Directory,

    /// Something else.
    Other,
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A file that counts its commits, or fails to commit.
    #[derive(Debug)]
    struct FakeFile {
        path: StoragePath,
        committed: Arc<AtomicUsize>,
        fail: bool,
    }

    impl FakeFile {
        fn shared(committed: &Arc<AtomicUsize>, fail: bool) -> Arc<dyn FileCommitter> {
            Arc::new(Self {
                path: StoragePath::from("fake"),
                committed: committed.clone(),
                fail,
            })
        }
    }

    impl FileRw for FakeFile {
        fn file_id(&self) -> FileId {
            FileId::new()
        }

        fn path(&self) -> &StoragePath {
            &self.path
        }
    }

    impl FileCommitter for FakeFile {
        fn commit(&self) -> Result<(), StorageError> {
            if self.fail {
                return Err(StorageError::stdio(ErrorKind::Other, "fsync", "fake"));
            }
            self.committed.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    /// Threads that share a [PerFileCommitSet] make every file durable once,
    /// and the set never has a full group pending.
    #[test]
    fn per_file_commit_set_from_threads() {
        const THREADS: usize = 8;
        const FILES: usize = 1000;
        let committed = Arc::new(AtomicUsize::new(0));
        let set = Arc::new(PerFileCommitSet::new(commit_each).with_group_files(7));
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    for _ in 0..FILES {
                        set.add(FakeFile::shared(&committed, false)).unwrap();
                        assert!(set.pending() < 7);
                    }
                });
            }
        });
        set.commit().unwrap();
        assert_eq!(committed.load(Ordering::Relaxed), THREADS * FILES);
        assert_eq!(set.pending(), 0);
    }

    /// A failure to make a file durable is reported by [CommitSet::add] if the
    /// file is in a full group, and otherwise by [CommitSet::commit].
    #[test]
    fn per_file_commit_set_reports_errors() {
        let committed = Arc::new(AtomicUsize::new(0));
        let set = PerFileCommitSet::new(commit_each).with_group_files(2);
        set.add(FakeFile::shared(&committed, true)).unwrap();
        assert!(set.add(FakeFile::shared(&committed, false)).is_err());
        set.add(FakeFile::shared(&committed, true)).unwrap();
        assert!(set.commit().is_err());
    }
}
