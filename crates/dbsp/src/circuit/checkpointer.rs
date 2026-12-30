//! Logic to manage persistent checkpoints for a circuit.

use crate::dynamic::{self, data::DataTyped};
use crate::storage::dirlock::LockedDirectory;
use crate::storage::file::SerializerInner;
use crate::{Error, NumEntries, TypedBox};
use enum_map::{Enum, EnumMap};
use feldera_types::checkpoint::{
    CheckpointDependencies, CheckpointDependenciesWrite, CheckpointMetadata,
};
use feldera_types::constants::{
    ACTIVATION_MARKER_FILE, CHECKPOINT_DEPENDENCIES, CHECKPOINT_FILE_NAME, DATAFUSION_TEMP_DIR,
    DBSP_FILE_EXTENSION, STATE_FILE, STATUS_FILE, STEPS_FILE,
};
use itertools::Itertools;
use size_of::{HumanBytes, SizeOf};
use smallvec::SmallVec;
use tracing::{debug, error, info, warn};

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use std::{
    collections::{HashSet, VecDeque},
    sync::Arc,
};

use feldera_storage::error::StorageError;
use feldera_storage::fbuf::FBuf;
use feldera_storage::{DirEntry, StorageBackend, StorageFileType, StoragePath};
use uuid::Uuid;

use super::RuntimeError;
use super::runtime::LocalStoreMarker;
use crate::circuit::Runtime;
use crate::trace::Batch;
use typedmap::TypedMapKey;

/// A "checkpointer" is responsible for the creation, and removal of
/// checkpoints for a circuit.
///
/// It handles list of available checkpoints, and the files associated
/// with each checkpoint.
#[derive(derive_more::Debug, Clone)]
pub struct Checkpointer {
    #[debug(skip)]
    backend: Arc<dyn StorageBackend>,
    checkpoint_list: VecDeque<CheckpointMetadata>,
}

const MAX_STORAGE_RECURSION_DEPTH: usize = 64;

impl Checkpointer {
    /// Returns the storage backend this checkpointer writes to.
    pub(super) fn backend(&self) -> &Arc<dyn StorageBackend> {
        &self.backend
    }

    /// Creates a new checkpointer for directory `storage_path`.  Deletes any
    /// unreferenced files in the directory.
    pub fn new(backend: Arc<dyn StorageBackend>) -> Result<Self, Error> {
        let checkpoint_list = Self::read_checkpoints_at_startup(&*backend)?;

        let this = Checkpointer {
            backend,
            checkpoint_list,
        };

        this.init_storage()?;

        Ok(this)
    }

    /// Verifies that existing checkpoints have the specified fingerprint.
    pub fn verify_fingerprint(&self, fingerprint: u64) -> Result<(), Error> {
        if self
            .checkpoint_list
            .iter()
            .any(|cpm| cpm.fingerprint != fingerprint)
        {
            Err(Error::Runtime(RuntimeError::IncompatibleStorage))
        } else {
            Ok(())
        }
    }

    fn init_storage(&self) -> Result<(), Error> {
        let usage = self.gc_startup()?;

        // We measured the amount of storage in use. Give it to the backend as
        // the initial value.
        self.backend.usage().store(usage as i64, Ordering::Relaxed);

        Ok(())
    }

    pub(super) fn measure_checkpoint_storage_use(&self, uuid: uuid::Uuid) -> Result<u64, Error> {
        let mut n_errors = 0;
        let usage = match Self::measure_storage_path_use(
            &*self.backend,
            &Self::checkpoint_dir(uuid),
            &mut n_errors,
            0,
        ) {
            Ok(usage) => usage,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error.into()),
        };
        if n_errors > 0 {
            let error_label = if n_errors == 1 { "error" } else { "errors" };
            warn!(
                "Encountered {n_errors} {error_label} while measuring checkpoint {uuid}; storage usage may be underestimated"
            );
        }
        Ok(usage)
    }

    fn measure_storage_path_use(
        backend: &dyn StorageBackend,
        path: &StoragePath,
        n_errors: &mut usize,
        recursion_depth: usize,
    ) -> Result<u64, StorageError> {
        if recursion_depth >= MAX_STORAGE_RECURSION_DEPTH {
            *n_errors += 1;
            warn!(
                "Maximum storage directory recursion depth ({MAX_STORAGE_RECURSION_DEPTH}) reached; storage usage may be underestimated"
            );
            return Ok(0);
        }

        let mut usage = 0;
        let mut directories = Vec::new();
        backend.list(path, &mut |entry| match entry.file_type {
            Ok(StorageFileType::File { size }) => usage += size,
            Ok(StorageFileType::Directory) => directories.push(entry.name),
            Ok(StorageFileType::Other) => (),
            Err(_) => *n_errors += 1,
        })?;
        for directory in directories {
            match Self::measure_storage_path_use(backend, &directory, n_errors, recursion_depth + 1)
            {
                Ok(size) => usage += size,
                Err(error) => {
                    *n_errors += 1;
                    warn!("Failed to read storage directory {directory}: {error}");
                }
            }
        }
        Ok(usage)
    }

    pub(super) fn gather_batches_for_checkpoint(
        &self,
        cpm: &CheckpointMetadata,
    ) -> Result<HashSet<StoragePath>, StorageError> {
        self.backend.gather_batches_for_checkpoint(cpm)
    }

    /// Remove unexpected/leftover files from a previous run in the storage
    /// directory.  Returns the amount of storage still in use.
    pub fn gc_startup(&self) -> Result<u64, Error> {
        // Collect all directories and files still referenced by a checkpoint
        let mut in_use_paths = BTreeMap::<StoragePath, SmallVec<[usize; 2]>>::new();
        in_use_paths.insert(CHECKPOINT_FILE_NAME.into(), SmallVec::new());
        in_use_paths.insert(STEPS_FILE.into(), SmallVec::new());
        in_use_paths.insert(STATE_FILE.into(), SmallVec::new());
        // Don't delete either `status.json` or `status.json.mut` either because
        // these files get updated asynchronously and we must not interfere with
        // it.
        in_use_paths.insert(STATUS_FILE.into(), SmallVec::new());
        in_use_paths.insert(format!("{}.mut", STATUS_FILE).into(), SmallVec::new());
        in_use_paths.insert(DATAFUSION_TEMP_DIR.into(), SmallVec::new());
        in_use_paths.insert(ACTIVATION_MARKER_FILE.into(), SmallVec::new());
        in_use_paths.insert(LockedDirectory::LOCKFILE_NAME.into(), SmallVec::new());
        for (checkpoint_index, cpm) in self.checkpoint_list.iter().enumerate() {
            in_use_paths
                .entry(cpm.uuid.to_string().into())
                .or_default()
                .push(checkpoint_index);
            let batches = self.gather_batches_for_checkpoint(cpm)?;
            for batch in batches {
                in_use_paths
                    .entry(batch)
                    .or_default()
                    .push(checkpoint_index);
            }
        }
        // Give the coordinator a namespace for persistent files.
        in_use_paths.insert("coordinator".into(), SmallVec::new());

        /// True if `path` is a name that we might have created ourselves.
        fn is_feldera_filename(path: &StoragePath) -> bool {
            path.extension()
                .is_some_and(|extension| DBSP_FILE_EXTENSION.contains(&extension))
        }

        // Collect everything found in the storage directory
        //
        // This code is designed to tolerate `list()` reporting a single file
        // name more than once (it should not happen but who knows?).

        /// Simplified [StorageFileType] (without a file size).
        #[derive(Copy, Clone, Debug, PartialEq, Eq, Enum)]
        enum Class {
            /// Regular file.
            File,
            /// Directory.
            Directory,
            /// Another kind of file, or unknown type (i.e. there was an error
            /// determining the file type).
            Other,
        }
        impl From<StorageFileType> for Class {
            fn from(value: StorageFileType) -> Self {
                match value {
                    StorageFileType::File { .. } => Self::File,
                    StorageFileType::Directory => Self::Directory,
                    StorageFileType::Other => Self::Other,
                }
            }
        }

        /// What to do to a file.
        #[derive(Copy, Clone, Debug, Enum)]
        enum Disposition {
            /// Keep it because we know what it is and we need it.
            KeepExpected,
            /// Keep it because it is not ours and we do not want to risk it.
            KeepUnexpected,
            /// Remove it because we know what it is but we no longer need it.
            Remove,
        }
        let mut usage = 0;
        let mut counts = EnumMap::from_fn(|_| EnumMap::from_fn(|_| 0usize));
        let mut n_errors = 0;
        self.backend
            .list(&StoragePath::default(), &mut |DirEntry { name, file_type}| {
                let file_type = file_type.unwrap_or_else(|_| {
                    n_errors += 1;
                    StorageFileType::Other
                });
                let class = Class::from(file_type);
                let disposition = if let Some(checkpoint_indexes) = in_use_paths.get_mut(&name) {
                    // Clear the indexes but don't remove the entry in case `list()`
                    // reports the same file name again, which should not happen but
                    // who knows?  (Otherwise, on the second appearance, we would
                    // delete the file.)
                    checkpoint_indexes.clear();
                    Disposition::KeepExpected
                } else if is_feldera_filename(&name) || class == Class::Directory {
                    Disposition::Remove
                } else {
                    Disposition::KeepUnexpected
                };
                counts[disposition][class] += 1;

                match disposition {
                    Disposition::KeepExpected => (),
                    Disposition::KeepUnexpected => {
                        if counts[disposition][class] < 10 {
                            info!("Keeping unexpected {class:?} {name}");
                        } else {
                            debug!("Keeping unexpected {class:?} {name}");
                        }
                    }
                    Disposition::Remove => {
                        if counts[disposition][class] < 10 {
                            info!("Removing unused {class:?} {name}");
                        } else {
                            debug!("Removing unused {class:?} {name}");
                        }
                        if let Err(e) = self.backend.delete_recursive(&name) {
                            warn!("Failed to delete {class:?} {name}: {e} (the pipeline will try to delete the file again on a restart)");
                        } else {
                            return;
                        }
                    }
                }
                match file_type {
                    StorageFileType::File { size } => usage += size,
                    // Only checkpoint (UUID-named) directories hold files
                    // written through the backend, so only they count.
                    StorageFileType::Directory
                        if name.filename().is_some_and(|name| Uuid::parse_str(name).is_ok()) =>
                    {
                        match Self::measure_storage_path_use(&*self.backend, &name, &mut n_errors, 0) {
                            Ok(size) => usage += size,
                            Err(error) => {
                                n_errors += 1;
                                warn!("Failed to read storage directory {name}: {error}");
                            }
                        }
                    }
                    _ => (),
                }
            })?;
        info!(
            "GC kept {}/{}/{} expected files/directories/other, kept {}/{}/{} unexpected, and deleted {}/{}/{} unused; {n_errors} error(s) reading directory entries",
            counts[Disposition::KeepExpected][Class::File],
            counts[Disposition::KeepExpected][Class::Directory],
            counts[Disposition::KeepExpected][Class::Other],
            counts[Disposition::KeepUnexpected][Class::File],
            counts[Disposition::KeepUnexpected][Class::Directory],
            counts[Disposition::KeepUnexpected][Class::Other],
            counts[Disposition::Remove][Class::File],
            counts[Disposition::Remove][Class::Directory],
            counts[Disposition::Remove][Class::Other],
        );

        // Log errors if any files that should be there do not appear.
        in_use_paths.retain(|_name, indexes| !indexes.is_empty());
        if !in_use_paths.is_empty() {
            let mut incomplete_checkpoints = BTreeSet::new();
            for checkpoint_indexes in in_use_paths.values() {
                for checkpoint_index in checkpoint_indexes {
                    incomplete_checkpoints.insert(*checkpoint_index);
                }
            }
            error!(
                "{} checkpoint(s) with the following UUID(s) have {} missing file(s) in storage: {}",
                incomplete_checkpoints.len(),
                in_use_paths.len(),
                incomplete_checkpoints
                    .iter()
                    .copied()
                    .map(|index| &self.checkpoint_list[index].uuid)
                    .format(", ")
            );

            for (index, (name, checkpoint_indexes)) in in_use_paths.iter().enumerate() {
                if index >= 32 {
                    error!("(only first {index} missing files logged by name)");
                    break;
                }
                error!(
                    "{} checkpoint(s) need missing file: {name}",
                    checkpoint_indexes.len()
                );
            }
        }

        Ok(usage)
    }

    pub(super) fn checkpoint_dir(uuid: Uuid) -> StoragePath {
        uuid.to_string().into()
    }

    /// Confirm every state file recorded for this checkpoint at commit time
    /// is still on disk.
    ///
    /// Callers use this before restoring a persistent-mode checkpoint to
    /// distinguish "operator is new since the checkpoint" (file legitimately
    /// absent) from "operator state was committed but the file vanished"
    /// (storage corruption). V1 checkpoints have no state-file list, so
    /// the check is a no-op for them, preserving backwards compatibility.
    pub fn verify_checkpoint_intact(
        backend: &dyn StorageBackend,
        cp_dir: &StoragePath,
    ) -> Result<(), StorageError> {
        let deps: CheckpointDependencies =
            match backend.read_json(&cp_dir.clone().join(CHECKPOINT_DEPENDENCIES)) {
                Ok(d) => d,
                Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
        let state_files = deps.state_files();
        // V1 checkpoints have no state-file manifest; nothing to verify against.
        if state_files.is_empty() {
            return Ok(());
        }

        let mut present: HashSet<String> = HashSet::new();
        backend.list(cp_dir, &mut |entry| {
            if !matches!(&entry.file_type, Ok(StorageFileType::Directory))
                && let Some(name) = entry.name.filename()
            {
                present.insert(name.to_string());
            }
        })?;

        let missing: Vec<String> = state_files
            .iter()
            .filter(|name| !present.contains(*name))
            .cloned()
            .collect();
        if !missing.is_empty() {
            return Err(StorageError::StdIo {
                kind: ErrorKind::InvalidData,
                operation: "checkpoint state files missing from checkpoint dir",
                path: Some(format!("{}: {}", cp_dir, missing.join(", "))),
                os_error: None,
            });
        }
        Ok(())
    }

    /// Writes an empty `checkpoints.feldera` catalog if one does not yet exist.
    ///
    /// Call this before creating a new checkpoint UUID directory so that
    /// `read_checkpoints` never observes UUID directories without a catalog
    /// (which would trigger the "orphaned directory" error).
    pub(super) fn ensure_catalog_exists(&self) -> Result<(), Error> {
        if !self
            .backend
            .exists(&StoragePath::from(CHECKPOINT_FILE_NAME))?
        {
            self.update_checkpoint_file()?;
        }
        Ok(())
    }

    /// First phase of committing a checkpoint: writes everything that the
    /// checkpoint owns into its directory and returns its metadata.
    ///
    /// The checkpoint is not visible yet.  [Self::publish] adds it to the
    /// catalog, which is what makes it visible to `/checkpoints`, to a restart,
    /// and to garbage collection.
    pub(super) fn commit(
        &mut self,
        uuid: Uuid,
        fingerprint: u64,
        identifier: Option<String>,
        steps: Option<u64>,
        processed_records: Option<u64>,
        multihost_uuid: Option<Uuid>,
    ) -> Result<CheckpointMetadata, Error> {
        // Write marker file to ensure that this directory is detected as a
        // checkpoint. Explicitly commit it so the durability guarantee
        // does not depend on the implicit fsync inside `complete()`.
        self.backend
            .write(&Self::checkpoint_dir(uuid).join("CHECKPOINT"), FBuf::new())
            .and_then(|reader| reader.commit())?;

        let mut md = CheckpointMetadata {
            uuid,
            identifier,
            fingerprint,
            size: None,
            processed_records,
            steps,
            multihost_uuid,
        };

        let batches = self.gather_batches_for_checkpoint(&md)?;
        let batches_vec: Vec<String> = batches.into_iter().map(|p| p.to_string()).collect();

        // Single source of truth for what this checkpoint owns:
        //   * `batches`     -> the w*.feldera files at the storage root the
        //                       checkpoint references (used by GC)
        //   * `state_files` -> every per-operator state file in this
        //                       checkpoint dir (used by restore to detect
        //                       silent state-file loss in persistent mode)
        // Listing the dir captures every file that operators wrote during
        // their checkpoint phase. Dependencies.json itself is excluded
        // because it is what we are about to write. The CHECKPOINT marker
        // written above is captured here too, so verify_checkpoint_intact
        // also catches a missing marker on restore.
        let cp_dir = Self::checkpoint_dir(uuid);
        let mut state_files: Vec<String> = Vec::new();
        self.backend.list(&cp_dir, &mut |entry| {
            if !matches!(&entry.file_type, Ok(StorageFileType::Directory))
                && let Some(name) = entry.name.filename()
                && name != CHECKPOINT_DEPENDENCIES
            {
                state_files.push(name.to_string());
            }
        })?;
        state_files.sort_unstable();

        self.backend
            .write_json(
                &cp_dir.clone().join(CHECKPOINT_DEPENDENCIES),
                &CheckpointDependenciesWrite {
                    batches: &batches_vec,
                    state_files: &state_files,
                },
            )
            .and_then(|reader| reader.commit())?;

        // Barrier fsync the checkpoint dir so every rename done by operators
        // committing their state files into this dir becomes durable.
        self.backend.fsync_dir(&cp_dir)?;

        md.size = Some(self.measure_checkpoint_storage_use(uuid)?);

        Ok(md)
    }

    /// Second phase of committing a checkpoint: adds `md` to the catalog, which
    /// publishes the checkpoint.
    ///
    /// The caller must have written every file the checkpoint needs, including
    /// the pipeline state that [Self::commit] does not write, because a
    /// checkpoint in the catalog is one that a restart may use.
    pub(super) fn publish(&mut self, md: &CheckpointMetadata) -> Result<(), Error> {
        // Persist the catalog first, then add to the in-memory list only on
        // success. Otherwise a failed write leaves callers with a phantom
        // checkpoint that no future restart will recognize. The same rollback
        // applies when the post-rename parent-dir fsync fails: the rename is
        // not yet durable, so a crash can drop it and leave the same phantom.
        self.checkpoint_list.push_back(md.clone());
        let result = self
            .update_checkpoint_file()
            .and_then(|_| Ok(self.backend.fsync_dir(&StoragePath::default())?));
        if let Err(e) = result {
            self.checkpoint_list.pop_back();
            return Err(e);
        }
        Ok(())
    }

    /// Commits and publishes a checkpoint in one call, for tests that have no
    /// reason to act between the two phases.
    #[cfg(test)]
    fn commit_and_publish(
        &mut self,
        uuid: Uuid,
        fingerprint: u64,
        identifier: Option<String>,
        steps: Option<u64>,
        processed_records: Option<u64>,
    ) -> Result<CheckpointMetadata, Error> {
        let md = self.commit(
            uuid,
            fingerprint,
            identifier,
            steps,
            processed_records,
            None,
        )?;
        self.publish(&md)?;
        Ok(md)
    }

    /// List all currently available checkpoints.
    pub(super) fn list_checkpoints(&self) -> Result<Vec<CheckpointMetadata>, Error> {
        Ok(self.checkpoint_list.clone().into())
    }

    /// Reads the list of checkpoints available through `backend`.  This is like
    /// [Self::read_checkpoints] except that, if `checkpoints.feldera` is
    /// missing, we check whether the storage directory hold any UUID-shaped
    /// subdirectories.  If UUID directories do exist, the catalog has been lost
    /// while the checkpoints themselves are likely still on disk, and
    /// proceeding would let `gc_startup` recursively delete them, so we refuse
    /// to start instead.
    fn read_checkpoints_at_startup(
        backend: &dyn StorageBackend,
    ) -> Result<VecDeque<CheckpointMetadata>, Error> {
        match backend.read_json(&StoragePath::from(CHECKPOINT_FILE_NAME)) {
            Ok(checkpoints) => Ok(checkpoints),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let mut orphan_uuid_dirs: Vec<String> = Vec::new();
                backend.list(&StoragePath::default(), &mut |entry| {
                    if matches!(&entry.file_type, Ok(StorageFileType::Directory))
                        && let Some(name) = entry.name.filename()
                        && Uuid::parse_str(name).is_ok()
                    {
                        orphan_uuid_dirs.push(name.to_string());
                    }
                })?;
                if !orphan_uuid_dirs.is_empty() {
                    return Err(Error::Storage(StorageError::StdIo {
                        kind: ErrorKind::InvalidData,
                        operation: "checkpoint catalog (checkpoints.feldera) missing while \
                                    UUID-named checkpoint directories remain in the storage \
                                    root; restore the catalog from backup, or delete those \
                                    directories to start with a fresh catalog",
                        path: Some(CHECKPOINT_FILE_NAME.to_string()),
                        os_error: None,
                    }));
                }

                Ok(VecDeque::new())
            }
            Err(error) => Err(error)?,
        }
    }

    /// Reads the list of checkpoints available through `backend`.
    pub fn read_checkpoints(
        backend: &dyn StorageBackend,
    ) -> Result<VecDeque<CheckpointMetadata>, Error> {
        backend
            .read_json(&StoragePath::from(CHECKPOINT_FILE_NAME))
            .or_else(|error| match error.kind() {
                ErrorKind::NotFound => Ok(VecDeque::new()),
                _ => Err(error.into()),
            })
    }

    fn update_checkpoint_file(&self) -> Result<(), Error> {
        Ok(self
            .backend
            .write_json(&CHECKPOINT_FILE_NAME.into(), &self.checkpoint_list)
            .and_then(|reader| reader.commit())?)
    }

    /// Removes `file` and logs any error.  Returns true if `file` is gone.
    fn remove_batch_file(&self, file: &StoragePath) -> bool {
        match self.backend.delete_if_exists(file) {
            Ok(_) => {
                debug!("Removed file {file}");
                true
            }
            Err(e) => {
                warn!(
                    "Unable to remove old-checkpoint file {file}: {e} (the pipeline will try to delete the file again on a restart)"
                );
                false
            }
        }
    }

    /// Removes all meta-data files associated with the checkpoint given by
    /// `cpm` by removing the folder associated with the checkpoint.
    fn remove_checkpoint_dir(&self, cpm: uuid::Uuid) -> Result<(), Error> {
        assert_ne!(cpm, Uuid::nil());
        self.backend.delete_recursive(&cpm.to_string().into())?;
        Ok(())
    }

    /// Removes the checkpoints that a pipeline no longer needs after it writes
    /// a checkpoint, except those whose UUID is in `except`.
    ///
    /// A single-host pipeline needs only the newest checkpoint.  A host of a
    /// multihost pipeline also keeps the one before it, because a restart
    /// resumes from the newest checkpoint that every host has.  When the
    /// coordinator says that every host has the newest checkpoint, the host
    /// deletes the older one with [Self::gc_checkpoints_before].
    ///
    /// Returns the UUIDs of the removed checkpoints.
    pub fn gc_checkpoint(
        &mut self,
        except: HashSet<uuid::Uuid>,
        multihost: bool,
    ) -> Result<HashSet<uuid::Uuid>, Error> {
        self.gc_keeping(except, if multihost { 2 } else { 1 })
    }

    /// Removes the checkpoints that are older than `uuid`, except those whose
    /// UUID is in `except`.  A host of a multihost pipeline calls this when
    /// the coordinator says that every host has `uuid`.  Does nothing if there
    /// is no checkpoint `uuid`.
    ///
    /// Returns the UUIDs of the removed checkpoints.
    pub fn gc_checkpoints_before(
        &mut self,
        except: HashSet<uuid::Uuid>,
        uuid: uuid::Uuid,
    ) -> Result<HashSet<uuid::Uuid>, Error> {
        match self.checkpoint_list.iter().position(|cpm| cpm.uuid == uuid) {
            Some(index) => self.gc_keeping(except, self.checkpoint_list.len() - index),
            None => {
                warn!("cannot delete checkpoints older than {uuid}: no such checkpoint");
                Ok(HashSet::new())
            }
        }
    }

    /// Remove the oldest checkpoints from the list.
    /// - Preserves the newest `keep` checkpoints.  `keep` must be at least 1.
    /// - Does not remove any checkpoints whose UUID is in the `except` list.
    ///
    /// # Returns
    /// - Uuid of the removed checkpoints, if there are more than `keep`.
    /// - Empty set otherwise.
    fn gc_keeping(
        &mut self,
        except: HashSet<uuid::Uuid>,
        keep: usize,
    ) -> Result<HashSet<uuid::Uuid>, Error> {
        debug_assert!(keep >= 1, "must keep at least one checkpoint");
        if self.checkpoint_list.len() <= keep {
            return Ok(HashSet::new());
        }

        // Make sure to keep every batch referenced by a checkpoint in `except`.
        // Errors must propagate; silently swallowing them would let GC delete
        // batches we promised to keep.
        let mut batch_files_to_keep: HashSet<StoragePath> = HashSet::new();
        for uuid in &except {
            let batches = self.backend.gather_batches_for_checkpoint_uuid(*uuid)?;
            batch_files_to_keep.extend(batches);
        }

        let to_remove: HashSet<_> = self
            .checkpoint_list
            .iter()
            .take(self.checkpoint_list.len().saturating_sub(keep))
            .map(|cpm| cpm.uuid)
            .filter(|cpm| !except.contains(cpm))
            .collect();

        self.checkpoint_list
            .retain(|cpm| !to_remove.contains(&cpm.uuid));

        // Update the checkpoint list file, we do this first intentionally, in case
        // later operations fail we don't want the checkpoint list to
        // contain a checkpoint that only has part of the files.
        //
        // If any of the later operations fail, restarting the circuit will try
        // to remove the checkpoint files again (see also [`Self::gc_startup`]).
        self.update_checkpoint_file()?;

        // Also keep the batches of every retained checkpoint.  Retained
        // checkpoints need not descend from one another: a pipeline that
        // resumed from an older checkpoint than the newest one in the catalog
        // took its next checkpoint as a child of the older one.  Errors must
        // propagate so we never delete a batch we couldn't prove safe.
        for retained in &self.checkpoint_list {
            let batches = self.backend.gather_batches_for_checkpoint(retained)?;
            batch_files_to_keep.extend(batches);
        }

        let mut removed_batch_files = 0;
        for cpm in &to_remove {
            for batch_file in self
                .backend
                .gather_batches_for_checkpoint_uuid(*cpm)?
                .difference(&batch_files_to_keep)
            {
                if self.remove_batch_file(batch_file) {
                    removed_batch_files += 1;
                }
            }

            self.remove_checkpoint_dir(*cpm)?;
        }

        info!(
            "cleaned up {} checkpoints and {removed_batch_files} batch files; exception list: {except:?}, retaining checkpoints: {:?}",
            to_remove.len(),
            self.checkpoint_list
                .iter()
                .map(|cpm| cpm.uuid)
                .collect::<Vec<_>>()
        );

        Ok(to_remove)
    }
}

/// Makes log messages about the progress of a slow checkpoint commit.
///
/// The first message comes after `interval`, then one more message comes
/// after each `interval`.  A fast commit makes no messages.
pub(super) struct CommitProgressLog {
    uuid: Uuid,
    start: Instant,
    interval: Duration,
    next_report: Instant,
    total_operators: usize,
    reported: bool,
}

impl CommitProgressLog {
    /// Starts to track the commit of checkpoint `uuid`, which writes the state
    /// of `total_operators` operators.
    pub(super) fn new_at(
        uuid: Uuid,
        start: Instant,
        interval: Duration,
        total_operators: usize,
    ) -> Self {
        Self {
            uuid,
            start,
            interval,
            next_report: start + interval,
            total_operators,
            reported: false,
        }
    }

    /// Returns the time of the next progress message.
    pub(super) fn next_report(&self) -> Instant {
        self.next_report
    }

    /// Returns a progress message if it is time for one.  `operators_done` is
    /// the number of operators with state written, and `bytes_written` is the
    /// number of bytes written since the start.
    pub(super) fn check_at(
        &mut self,
        now: Instant,
        operators_done: usize,
        bytes_written: u64,
    ) -> Option<String> {
        if now < self.next_report {
            return None;
        }
        // Skip all missed intervals in one step, so a long stall costs nothing.
        let missed = (now - self.next_report).as_nanos() / self.interval.as_nanos() + 1;
        self.next_report += self
            .interval
            .saturating_mul(u32::try_from(missed).unwrap_or(u32::MAX));
        self.reported = true;
        Some(format!(
            "checkpoint {}: wrote state of {operators_done} of {} operators ({} written) in {} seconds",
            self.uuid,
            self.total_operators,
            HumanBytes::from(bytes_written),
            now.saturating_duration_since(self.start).as_secs()
        ))
    }

    /// Returns a message for the end of the write phase, but only if the
    /// commit was slow enough to make a progress message.
    pub(super) fn finish_at(&self, now: Instant, bytes_written: u64) -> Option<String> {
        self.reported.then(|| {
            format!(
                "checkpoint {}: wrote state of all {} operators ({} written) in {} seconds, now syncing to storage",
                self.uuid,
                self.total_operators,
                HumanBytes::from(bytes_written),
                now.saturating_duration_since(self.start).as_secs()
            )
        })
    }
}

/// Build a `StorageError::StdIo { InvalidData, .. }` from an operator's
/// checkpoint-restore failure. `operation` is the static stage tag (e.g.
/// "Z1 checkpoint validation failed"); `detail` is the pre-formatted
/// `"<path>: <err>"` payload the call site already constructs.
pub(crate) fn checkpoint_invalid_data_error(operation: &'static str, detail: String) -> Error {
    Error::Storage(StorageError::StdIo {
        kind: ErrorKind::InvalidData,
        operation,
        path: Some(detail),
        os_error: None,
    })
}

/// The number of batches that a restore read from a checkpoint, indexed by the
/// runtime version that wrote them.  `None` is an unknown version.
pub type RestoredBatchVersions = BTreeMap<Option<String>, usize>;

/// Key in a [`Runtime`]'s local store for [`RestoredBatchVersions`].
#[derive(Hash, PartialEq, Eq)]
struct RestoredBatchVersionsId;

impl TypedMapKey<LocalStoreMarker> for RestoredBatchVersionsId {
    type Value = RestoredBatchVersions;
}

/// Adds `batch` to the [`RestoredBatchVersions`] of the current [`Runtime`].
///
/// Each worker's spines call this for each batch that they restore.  The
/// workers of a runtime share one count.
pub(crate) fn record_restored_batch_version<B: Batch>(batch: &B) {
    let Some(runtime) = Runtime::runtime() else {
        return;
    };
    let version = batch
        .runtime_version()
        .get()
        .map(|version| version.into_owned());
    *runtime
        .local_store()
        .entry(RestoredBatchVersionsId)
        .or_default()
        .entry(version)
        .or_default() += 1;
}

/// Returns the batches that [`record_restored_batch_version`] counted in
/// `runtime`, and resets the count to zero.
///
/// [`DBSPHandle`](crate::DBSPHandle) calls this before a restore, to discard an
/// earlier count, and after the restore, to read the new count.
pub(crate) fn take_restored_batch_versions(runtime: &Runtime) -> RestoredBatchVersions {
    runtime
        .local_store()
        .remove(&RestoredBatchVersionsId)
        .map(|entry| entry.1)
        .unwrap_or_default()
}

/// Trait for types that can be check-pointed and restored.
///
/// This is to be used for any additional state within circuit operators
/// that's not stored within a batch (which are already stored in files).
pub trait Checkpoint {
    fn checkpoint(&self) -> Result<Vec<u8>, Error>;
    fn restore(&mut self, data: &[u8]) -> Result<(), Error>;
}

impl Checkpoint for isize {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

impl Checkpoint for usize {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

impl Checkpoint for i32 {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

impl<N> Checkpoint for Box<N>
where
    N: Checkpoint + ?Sized,
{
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        self.as_ref().checkpoint()
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), Error> {
        self.as_mut().restore(data)
    }
}

impl<T> Checkpoint for Option<T>
where
    T: Checkpoint,
{
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

impl<T, D: ?Sized> Checkpoint for TypedBox<T, D> {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }
    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

impl Checkpoint for dyn dynamic::data::Data + 'static {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        Ok(SerializerInner::to_fbuf_with_thread_local(|s| self.serialize(s)).into_vec())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), Error> {
        // SAFETY: `data` came from `checkpoint` of the same concrete type,
        // through storage or an exchange that DBSP trusts to give back the
        // bytes that it wrote (see `aligned_deserialize`).
        unsafe { self.deserialize_root(data) }
    }
}

impl Checkpoint for dyn DataTyped<Type = u64> + 'static {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        todo!()
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        todo!()
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash, SizeOf)]
pub struct EmptyCheckpoint<T: Default> {
    pub val: T,
}

impl<T> NumEntries for EmptyCheckpoint<T>
where
    T: Default + NumEntries,
{
    const CONST_NUM_ENTRIES: Option<usize> = T::CONST_NUM_ENTRIES;

    fn num_entries_shallow(&self) -> usize {
        self.val.num_entries_shallow()
    }

    fn num_entries_deep(&self) -> usize {
        self.val.num_entries_deep()
    }
}

impl<T: Default> EmptyCheckpoint<T> {
    pub fn new(val: T) -> Self {
        Self { val }
    }
}

impl<T: Default> Checkpoint for EmptyCheckpoint<T> {
    fn checkpoint(&self) -> Result<Vec<u8>, Error> {
        Ok(vec![])
    }

    fn restore(&mut self, _data: &[u8]) -> Result<(), Error> {
        self.val = T::default();
        Ok(())
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use std::sync::Arc;

    use feldera_storage::{DirEntry, StorageBackend, StoragePath};
    use feldera_types::config::{FileBackendConfig, StorageCacheConfig};
    use feldera_types::constants::{CHECKPOINT_FILE_NAME, DATAFUSION_TEMP_DIR};
    use itertools::Itertools;
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering};
    use uuid::uuid;

    use crate::storage::backend::posixio_impl::PosixBackend;
    use crate::utils::LogCapture;

    use super::{Checkpointer, CommitProgressLog};

    /// A slow commit logs progress once per interval and once at the end.  A
    /// fast commit logs nothing.
    #[test]
    fn commit_progress_log() {
        use crate::utils::test::start_instant;
        use std::time::Duration;

        let uuid = uuid!("01234567-89ab-cdef-0123-456789abcdef");
        let interval = Duration::from_secs(10);
        let start = start_instant();
        let at = |secs| start + Duration::from_secs(secs);

        // Fast commit.
        let mut fast = CommitProgressLog::new_at(uuid, start, interval, 4);
        assert_eq!(fast.check_at(at(9), 2, 0), None);
        assert_eq!(fast.finish_at(at(9), 0), None);

        // Slow commit.
        let mut slow = CommitProgressLog::new_at(uuid, start, interval, 4);
        assert_eq!(slow.next_report(), at(10));
        assert_eq!(
            slow.check_at(at(10), 1, 2048).as_deref(),
            Some(
                "checkpoint 01234567-89ab-cdef-0123-456789abcdef: wrote state of 1 of 4 operators (2.00 KiB written) in 10 seconds"
            )
        );
        // Not again until the next interval.
        assert_eq!(slow.check_at(at(19), 2, 4096), None);
        assert!(slow.check_at(at(20), 2, 4096).is_some());
        // A late check skips the missed intervals.
        assert!(slow.check_at(at(45), 3, 4096).is_some());
        assert_eq!(slow.next_report(), at(50));
        // A check exactly on an interval boundary moves to the next one.
        assert!(slow.check_at(at(50), 3, 4096).is_some());
        assert_eq!(slow.next_report(), at(60));
        // A check after a long stall skips ahead in one step.
        let year = 365 * 24 * 60 * 60;
        assert!(slow.check_at(at(year + 5), 3, 4096).is_some());
        assert_eq!(slow.next_report(), at(year + 10));
        assert_eq!(
            slow.finish_at(at(47), 8192).as_deref(),
            Some(
                "checkpoint 01234567-89ab-cdef-0123-456789abcdef: wrote state of all 4 operators (8.00 KiB written) in 47 seconds, now syncing to storage"
            )
        );
    }

    /// The number of checkpoints that these tests keep in
    /// [Checkpointer::gc_keeping].
    const KEEP: usize = 2;

    /// Backend wrapper that delegates everything to an inner backend but
    /// fails writes whose path equals `fail_on`.
    struct CatalogFailingBackend {
        inner: Arc<dyn StorageBackend>,
        fail_on: StoragePath,
    }

    impl feldera_storage::StorageBackend for CatalogFailingBackend {
        fn create_named(
            &self,
            name: &StoragePath,
        ) -> Result<Box<dyn feldera_storage::FileWriter>, feldera_storage::error::StorageError>
        {
            if name == &self.fail_on {
                return Err(feldera_storage::error::StorageError::StdIo {
                    kind: std::io::ErrorKind::PermissionDenied,
                    operation: "injected catalog write failure",
                    path: None,
                    os_error: None,
                });
            }
            self.inner.create_named(name)
        }

        fn open(
            &self,
            name: &StoragePath,
        ) -> Result<Arc<dyn feldera_storage::FileReader>, feldera_storage::error::StorageError>
        {
            self.inner.open(name)
        }

        fn list(
            &self,
            parent: &StoragePath,
            cb: &mut dyn FnMut(DirEntry),
        ) -> Result<(), feldera_storage::error::StorageError> {
            self.inner.list(parent, cb)
        }

        fn delete(&self, name: &StoragePath) -> Result<(), feldera_storage::error::StorageError> {
            self.inner.delete(name)
        }

        fn delete_recursive(
            &self,
            name: &StoragePath,
        ) -> Result<(), feldera_storage::error::StorageError> {
            self.inner.delete_recursive(name)
        }

        fn usage(&self) -> Arc<std::sync::atomic::AtomicI64> {
            self.inner.usage()
        }
    }

    struct ListFailingBackend {
        inner: Arc<dyn StorageBackend>,
        fail_on: StoragePath,
        was_listed: Arc<AtomicBool>,
    }

    impl feldera_storage::StorageBackend for ListFailingBackend {
        fn create_named(
            &self,
            name: &StoragePath,
        ) -> Result<Box<dyn feldera_storage::FileWriter>, feldera_storage::error::StorageError>
        {
            self.inner.create_named(name)
        }

        fn open(
            &self,
            name: &StoragePath,
        ) -> Result<Arc<dyn feldera_storage::FileReader>, feldera_storage::error::StorageError>
        {
            self.inner.open(name)
        }

        fn list(
            &self,
            parent: &StoragePath,
            cb: &mut dyn FnMut(DirEntry),
        ) -> Result<(), feldera_storage::error::StorageError> {
            if parent == &self.fail_on {
                self.was_listed.store(true, Ordering::Relaxed);
                return Err(feldera_storage::error::StorageError::StdIo {
                    kind: std::io::ErrorKind::PermissionDenied,
                    operation: "injected directory read failure",
                    path: None,
                    os_error: None,
                });
            }
            self.inner.list(parent, cb)
        }

        fn delete(&self, name: &StoragePath) -> Result<(), feldera_storage::error::StorageError> {
            self.inner.delete(name)
        }

        fn delete_recursive(
            &self,
            name: &StoragePath,
        ) -> Result<(), feldera_storage::error::StorageError> {
            self.inner.delete_recursive(name)
        }

        fn usage(&self) -> Arc<std::sync::atomic::AtomicI64> {
            self.inner.usage()
        }
    }

    /// `verify_checkpoint_intact` errors when a state file listed in
    /// `dependencies.json` is missing from the checkpoint dir.
    #[test]
    fn verify_checkpoint_intact_detects_missing_state_file() {
        let tempdir = tempfile::tempdir().unwrap();
        let backend: Arc<dyn StorageBackend> = Arc::new(PosixBackend::new(
            tempdir.path(),
            StorageCacheConfig::default(),
            &FileBackendConfig::default(),
        ));
        let (mut checkpointer, log) =
            LogCapture::new(|| Checkpointer::new(backend.clone()).unwrap()).into_parts();
        assert_eq!(
            log,
            " INFO dbsp::circuit::checkpointer: GC kept 0/0/0 expected files/directories/other, kept 0/0/0 unexpected, and deleted 0/0/0 unused; 0 error(s) reading directory entries\n"
        );

        let uuid = uuid::Uuid::now_v7();
        // Pre-populate a per-operator state file before commit so the
        // dependencies record captures it in state_files.
        let cp_dir = tempdir.path().join(uuid.to_string());
        std::fs::create_dir_all(&cp_dir).unwrap();
        let state_file = cp_dir.join("pspine-trace.dat");
        std::fs::write(&state_file, b"spine state").unwrap();

        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let cp_path: StoragePath = uuid.to_string().into();
        Checkpointer::verify_checkpoint_intact(backend.as_ref(), &cp_path)
            .expect("intact checkpoint should verify");

        assert_eq!(
            LogCapture::new(|| drop(Checkpointer::new(backend.clone()).unwrap())).log,
            " INFO dbsp::circuit::checkpointer: GC kept 1/1/0 expected files/directories/other, kept 0/0/0 unexpected, and deleted 0/0/0 unused; 0 error(s) reading directory entries\n"
        );

        // Add a couple of stray files, one that matches Feldera's pattern and
        // one that doesn't, plus a stray directory, and make sure that they get
        // handled as they should.
        //
        // We sort the results because there's no guarantee that the directory
        // will be in any particular order.
        let expected_file = tempdir.path().join("expected.feldera");
        let unexpected_file = tempdir.path().join("unexpected.xyzzy");
        let unexpected_dir = tempdir.path().join("unexpected-dir");
        std::fs::write(&expected_file, b"").unwrap();
        std::fs::write(&unexpected_file, b"").unwrap();
        std::fs::create_dir(&unexpected_dir).unwrap();
        let log = LogCapture::new(|| drop(Checkpointer::new(backend.clone()).unwrap())).log;
        let log_sorted = log.lines().sorted().collect_vec();
        assert_eq!(
            log_sorted,
            vec![
                " INFO dbsp::circuit::checkpointer: GC kept 1/1/0 expected files/directories/other, kept 1/0/0 unexpected, and deleted 1/1/0 unused; 0 error(s) reading directory entries",
                " INFO dbsp::circuit::checkpointer: Keeping unexpected File unexpected.xyzzy",
                " INFO dbsp::circuit::checkpointer: Removing unused Directory unexpected-dir",
                " INFO dbsp::circuit::checkpointer: Removing unused File expected.feldera"
            ]
        );
        assert!(!expected_file.exists());
        assert!(unexpected_file.exists());
        assert!(!unexpected_dir.exists());

        // Lose the per-operator file. The dependencies record still names it.
        std::fs::remove_file(&state_file).unwrap();
        let err = Checkpointer::verify_checkpoint_intact(backend.as_ref(), &cp_path)
            .expect_err("missing state file should be reported");
        assert!(
            format!("{err}").contains("pspine-trace.dat"),
            "error should mention the missing file, got: {err}",
        );
    }

    #[test]
    fn startup_usage_includes_checkpoint_subdirectory_files() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid::Uuid::now_v7();
        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let nested_payload = vec![1; 1024 * 1024];
        std::fs::write(
            tempdir
                .path()
                .join(uuid.to_string())
                .join("subdirectory-payload.dat"),
            &nested_payload,
        )
        .unwrap();

        let backend = make_backend();
        let _restarted = Checkpointer::new(backend.clone()).unwrap();
        let usage = backend.usage().load(std::sync::atomic::Ordering::Relaxed);
        println!(
            "startup usage: {usage} bytes; nested checkpoint file: {} bytes",
            nested_payload.len()
        );
        assert!(
            usage >= nested_payload.len() as i64,
            "startup usage {usage} does not include {} bytes in checkpoint directory {uuid}",
            nested_payload.len(),
        );
    }

    /// Startup usage must not count files in non-checkpoint directories, such
    /// as DataFusion spill files, because they are deleted outside the backend
    /// and the usage counter would never go down again.
    #[test]
    fn startup_usage_excludes_non_checkpoint_directories() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        checkpointer
            .commit_and_publish(uuid::Uuid::now_v7(), 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let backend = make_backend();
        let _restarted = Checkpointer::new(backend.clone()).unwrap();
        let baseline = backend.usage().load(Ordering::Relaxed);

        let spill_dir = tempdir
            .path()
            .join(DATAFUSION_TEMP_DIR)
            .join("datafusion-leftover");
        std::fs::create_dir_all(&spill_dir).unwrap();
        std::fs::write(spill_dir.join("spill.arrow"), vec![1; 1024 * 1024]).unwrap();

        let backend = make_backend();
        let _restarted = Checkpointer::new(backend.clone()).unwrap();
        assert_eq!(
            backend.usage().load(Ordering::Relaxed),
            baseline,
            "startup usage should not include files under {DATAFUSION_TEMP_DIR}"
        );
    }

    #[test]
    fn startup_usage_ignores_subdirectory_read_errors() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid::Uuid::now_v7();
        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let checkpoint_dir = tempdir.path().join(uuid.to_string());
        let visible_payload = vec![1; 4096];
        std::fs::write(checkpoint_dir.join("visible.dat"), &visible_payload).unwrap();
        let unreadable_dir = checkpoint_dir.join("unreadable");
        std::fs::create_dir(&unreadable_dir).unwrap();
        std::fs::write(unreadable_dir.join("hidden.dat"), vec![1; 1024]).unwrap();

        let inner = make_backend();
        let was_listed = Arc::new(AtomicBool::new(false));
        let failing_backend: Arc<dyn StorageBackend> = Arc::new(ListFailingBackend {
            inner: inner.clone(),
            fail_on: format!("{uuid}/unreadable").into(),
            was_listed: was_listed.clone(),
        });
        let (result, log) =
            crate::utils::LogCapture::new(|| Checkpointer::new(failing_backend.clone()))
                .into_parts();

        let restarted = result.expect("an unreadable nested directory should not block startup");
        assert!(was_listed.load(Ordering::Relaxed));
        assert!(
            inner.usage().load(Ordering::Relaxed) >= visible_payload.len() as i64,
            "startup usage should include readable files"
        );
        assert!(
            log.contains("1 error(s) reading directory entries"),
            "startup log should report the skipped directory: {log}"
        );
        println!(
            "startup usage after skipping unreadable subtree: {} bytes",
            inner.usage().load(Ordering::Relaxed)
        );
        println!("{log}");
        let (usage, measurement_log) =
            crate::utils::LogCapture::new(|| restarted.measure_checkpoint_storage_use(uuid))
                .into_parts();
        let usage =
            usage.expect("a nested read error should not block checkpoint size measurement");
        assert!(
            usage >= visible_payload.len() as u64,
            "checkpoint usage should include readable files"
        );
        assert!(
            measurement_log.contains("Encountered 1 error while measuring checkpoint"),
            "checkpoint size measurement should report the skipped directory: {measurement_log}"
        );
        println!("checkpoint size after skipping unreadable subtree: {usage} bytes");
        println!("{measurement_log}");
    }

    #[test]
    fn startup_usage_limits_directory_recursion() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid::Uuid::now_v7();
        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let mut deep_fs_path = tempdir.path().join(uuid.to_string());
        let mut fail_on: StoragePath = uuid.to_string().into();
        for index in 0..super::MAX_STORAGE_RECURSION_DEPTH {
            let component = format!("nested-{index}");
            deep_fs_path.push(&component);
            std::fs::create_dir(&deep_fs_path).unwrap();
            fail_on = fail_on.join(component.as_str());
        }
        std::fs::write(deep_fs_path.join("payload.dat"), b"deep payload").unwrap();

        let inner = make_backend();
        let was_listed = Arc::new(AtomicBool::new(false));
        let failing_backend: Arc<dyn StorageBackend> = Arc::new(ListFailingBackend {
            inner: inner.clone(),
            fail_on,
            was_listed: was_listed.clone(),
        });
        let (result, log) =
            crate::utils::LogCapture::new(|| Checkpointer::new(failing_backend)).into_parts();

        let _restarted = result.expect("deep storage paths should not block startup");
        assert!(!was_listed.load(Ordering::Relaxed));
        assert!(
            log.contains("1 error(s) reading directory entries"),
            "startup log should report the recursion limit: {log}"
        );
        println!("startup completed with maximum scan depth 64");
        println!("{log}");
    }

    /// Verifies that GC uses `dependencies.json` as the authoritative list
    /// of batches to keep, so a checkpoint survives missing or corrupted
    /// `pspine-batches-*.dat` files.
    #[test]
    fn missing_pspine_batches_preserves_batches() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid!("019e4708-bac8-7c10-b2f7-5cb248871905");
        // Pre-populate a batch file and a pspine-batches entry that
        // references it before calling commit, so the commit-time
        // dependencies.json captures the batch in its snapshot.
        let cp_dir = tempdir.path().join(uuid.to_string());
        std::fs::create_dir_all(&cp_dir).unwrap();
        let batch_filename = "w0-aaaaaaaa.feldera";
        let batch_path = tempdir.path().join(batch_filename);
        std::fs::write(&batch_path, b"batch payload").unwrap();
        let pspine_batches_path = cp_dir.join("pspine-batches-trace.dat");
        std::fs::write(
            &pspine_batches_path,
            serde_json::to_vec(&serde_json::json!({
                "files": [batch_filename]
            }))
            .unwrap(),
        )
        .unwrap();

        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        // Now lose the per-spine metadata, keeping dependencies.json intact.
        std::fs::remove_file(&pspine_batches_path).unwrap();
        assert!(cp_dir.join("dependencies.json").exists());
        assert!(batch_path.exists());

        let backend = make_backend();
        let log = LogCapture::new(|| drop(Checkpointer::new(backend).unwrap())).log;
        assert_eq!(
            log,
            " INFO dbsp::circuit::checkpointer: GC kept 2/1/0 expected files/directories/other, kept 0/0/0 unexpected, and deleted 0/0/0 unused; 0 error(s) reading directory entries\n"
        );
        assert!(
            batch_path.exists(),
            "startup GC deleted live batch {} after losing pspine-batches metadata",
            batch_path.display(),
        );

        // Now delete the batch and ensure that startup reports that it's missing.
        std::fs::remove_file(&batch_path).unwrap();
        let backend = make_backend();
        assert_eq!(
            LogCapture::new(|| drop(Checkpointer::new(backend).unwrap())).log,
            r#" INFO dbsp::circuit::checkpointer: GC kept 1/1/0 expected files/directories/other, kept 0/0/0 unexpected, and deleted 0/0/0 unused; 0 error(s) reading directory entries
ERROR dbsp::circuit::checkpointer: 1 checkpoint(s) with the following UUID(s) have 1 missing file(s) in storage: 019e4708-bac8-7c10-b2f7-5cb248871905
ERROR dbsp::circuit::checkpointer: 1 checkpoint(s) need missing file: w0-aaaaaaaa.feldera
"#
        );
    }

    /// Older checkpoints predate `dependencies.json` and only carry the
    /// per-spine `pspine-batches-*.dat` files. GC must still be able to
    /// gather their batches from those files alone.
    #[test]
    fn legacy_checkpoint_without_dependencies_json_preserves_batches() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid::Uuid::now_v7();
        let cp_dir = tempdir.path().join(uuid.to_string());
        std::fs::create_dir_all(&cp_dir).unwrap();
        let batch_filename = "w0-legacy.feldera";
        let batch_path = tempdir.path().join(batch_filename);
        std::fs::write(&batch_path, b"batch payload").unwrap();
        let pspine_batches_path = cp_dir.join("pspine-batches-trace.dat");
        std::fs::write(
            &pspine_batches_path,
            serde_json::to_vec(&serde_json::json!({
                "files": [batch_filename]
            }))
            .unwrap(),
        )
        .unwrap();

        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        // Simulate an old checkpoint: drop `dependencies.json` entirely,
        // keep the per-spine file. The fallback scan should still find
        // the referenced batch.
        std::fs::remove_file(cp_dir.join("dependencies.json")).unwrap();
        assert!(pspine_batches_path.exists());
        assert!(batch_path.exists());

        let _restarted = Checkpointer::new(make_backend()).unwrap();
        assert!(
            batch_path.exists(),
            "startup GC deleted batch {} on legacy checkpoint with no dependencies.json",
            batch_path.display(),
        );
    }

    /// Losing `checkpoints.feldera` while UUID checkpoint dirs survive on
    /// disk must surface as `InvalidData` from `Checkpointer::new`. The dirs
    /// must remain untouched so an operator can recover the catalog.
    #[test]
    fn missing_catalog_preserves_checkpoint_dirs() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuids: Vec<_> = (0..KEEP)
            .map(|i| {
                let uuid = uuid::Uuid::now_v7();
                checkpointer
                    .commit_and_publish(uuid, 0, None, Some(i as u64), Some(0))
                    .unwrap();
                uuid
            })
            .collect();
        drop(checkpointer);

        std::fs::remove_file(tempdir.path().join(CHECKPOINT_FILE_NAME)).unwrap();

        let err = Checkpointer::new(make_backend())
            .expect_err("missing catalog with orphan UUID dirs must error");
        assert!(
            format!("{err}").contains("checkpoint catalog (checkpoints.feldera) missing"),
            "expected catalog-missing error, got: {err}",
        );

        for uuid in &uuids {
            let path = tempdir.path().join(uuid.to_string());
            assert!(
                path.exists(),
                "startup wiped UUID dir {uuid} after losing the catalog",
            );
        }
    }

    /// `gc_checkpoint` must not silently drop a "protect this checkpoint"
    /// request when the protected checkpoint has corrupt metadata. Otherwise
    /// shared batches are deleted out from under a retained checkpoint.
    #[test]
    fn gc_checkpoint_propagates_corrupt_protected_metadata() {
        let tempdir = tempfile::tempdir().unwrap();
        let backend: Arc<dyn StorageBackend> = Arc::new(PosixBackend::new(
            tempdir.path(),
            StorageCacheConfig::default(),
            &FileBackendConfig::default(),
        ));
        let mut checkpointer = Checkpointer::new(backend).unwrap();

        // Need more than KEEP checkpoints so gc has work.
        let mut uuids = Vec::new();
        for i in 0..KEEP + 1 {
            let uuid = uuid::Uuid::now_v7();
            checkpointer
                .commit_and_publish(uuid, 0, None, Some(i as u64), Some(0))
                .unwrap();
            uuids.push(uuid);
        }

        // Corrupt the metadata of the newest checkpoint (the one we'll protect).
        let protected = *uuids.last().unwrap();
        let deps = tempdir
            .path()
            .join(protected.to_string())
            .join("dependencies.json");
        std::fs::write(&deps, b"{not valid json").unwrap();

        let except: HashSet<_> = [protected].into_iter().collect();
        let result = checkpointer.gc_keeping(except, KEEP);
        assert!(
            result.is_err(),
            "gc_checkpoint should not return Ok with corrupt metadata on protected checkpoint {protected}",
        );
    }

    /// When a restart resumes from an older checkpoint than the newest one in
    /// the catalog, GC must keep the batches of every retained checkpoint.
    #[test]
    fn gc_checkpoint_keeps_batches_of_forked_checkpoints() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };
        let commit = |checkpointer: &mut Checkpointer, steps: u64, batches: &[&str]| {
            let uuid = uuid::Uuid::now_v7();
            let cp_dir = tempdir.path().join(uuid.to_string());
            std::fs::create_dir_all(&cp_dir).unwrap();
            for batch in batches {
                std::fs::write(tempdir.path().join(batch), b"batch payload").unwrap();
            }
            std::fs::write(
                cp_dir.join("pspine-batches-trace.dat"),
                serde_json::to_vec(&serde_json::json!({ "files": batches })).unwrap(),
            )
            .unwrap();
            checkpointer
                .commit_and_publish(uuid, 0, None, Some(steps), Some(0))
                .unwrap();
            uuid
        };

        // B no longer references A's batch: its process merged it away.
        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        commit(&mut checkpointer, 330, &["w0-a.feldera"]);
        commit(&mut checkpointer, 335, &["w0-b.feldera"]);
        drop(checkpointer);

        // The process that wrote B died before the root state file pointed at
        // it, so its successor resumes from A and checkpoints C from A's batches.
        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let c = commit(&mut checkpointer, 335, &["w0-a.feldera", "w0-c.feldera"]);
        checkpointer.gc_keeping(HashSet::new(), KEEP).unwrap();
        drop(checkpointer);

        let log = LogCapture::new(|| drop(Checkpointer::new(make_backend()).unwrap())).log;
        assert!(
            tempdir.path().join("w0-a.feldera").exists(),
            "GC deleted w0-a.feldera, which retained checkpoint {c} references:\n{log}",
        );
    }

    /// Startup must not panic when a checkpoint dir contains malformed
    /// dependency metadata. The corrupt metadata should surface as an
    /// `Err` from `Checkpointer::new` so the caller can decide what to do.
    #[test]
    fn corrupt_pspine_batches_returns_error_not_panic() {
        let tempdir = tempfile::tempdir().unwrap();
        let make_backend = || -> Arc<dyn StorageBackend> {
            Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ))
        };

        let mut checkpointer = Checkpointer::new(make_backend()).unwrap();
        let uuid = uuid::Uuid::now_v7();
        checkpointer
            .commit_and_publish(uuid, 0, None, Some(0), Some(0))
            .unwrap();
        drop(checkpointer);

        let deps = tempdir
            .path()
            .join(uuid.to_string())
            .join("dependencies.json");
        std::fs::write(&deps, b"{not valid json").unwrap();

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            Checkpointer::new(make_backend())
        }));
        match result {
            Ok(Err(_)) => {}
            Ok(Ok(_)) => panic!("Checkpointer accepted corrupt metadata without an error"),
            Err(_) => panic!("Checkpointer panicked on corrupt pspine-batches"),
        }
    }

    /// A failed `commit` must not leave the new checkpoint in the in-memory
    /// list. Otherwise callers see a checkpoint that no restart will find.
    #[test]
    fn failed_publish_rolls_back_in_memory_list() {
        use feldera_types::constants::CHECKPOINT_FILE_NAME;
        let tempdir = tempfile::tempdir().unwrap();
        let posix: Arc<dyn StorageBackend> = Arc::new(PosixBackend::new(
            tempdir.path(),
            StorageCacheConfig::default(),
            &FileBackendConfig::default(),
        ));
        let backend: Arc<dyn StorageBackend> = Arc::new(CatalogFailingBackend {
            inner: posix,
            fail_on: CHECKPOINT_FILE_NAME.into(),
        });
        let mut checkpointer = Checkpointer::new(backend).unwrap();

        let uuid = uuid::Uuid::now_v7();
        let result = checkpointer.commit_and_publish(uuid, 0, None, Some(0), Some(0));
        assert!(
            result.is_err(),
            "publishing should fail when the catalog write fails"
        );

        assert!(
            !checkpointer
                .checkpoint_list
                .iter()
                .any(|cpm| cpm.uuid == uuid),
            "failed publication left UUID {uuid} in the in-memory checkpoint list",
        );
    }

    struct Empty;
    struct MinCheckpoints;
    struct ExtraCheckpoints;

    struct TestState<S> {
        checkpointer: Checkpointer,
        tempdir: tempfile::TempDir,
        _phantom: std::marker::PhantomData<S>,
    }

    impl<S> TestState<S> {
        fn extras(&self) -> Vec<uuid::Uuid> {
            self.checkpointer
                .checkpoint_list
                .iter()
                .map(|cpm| cpm.uuid)
                .take(self.checkpointer.checkpoint_list.len().saturating_sub(KEEP))
                .collect()
        }

        fn oldest_extra(&self) -> uuid::Uuid {
            self.extras().first().cloned().unwrap()
        }

        fn newest_extra(&self) -> uuid::Uuid {
            self.extras().last().cloned().unwrap()
        }
    }

    impl TestState<Empty> {
        fn new() -> Self {
            let tempdir = tempfile::tempdir().unwrap();

            let backend: Arc<dyn StorageBackend> = Arc::new(PosixBackend::new(
                tempdir.path(),
                StorageCacheConfig::default(),
                &FileBackendConfig::default(),
            ));

            Self {
                checkpointer: Checkpointer::new(backend).unwrap(),
                tempdir,
                _phantom: std::marker::PhantomData,
            }
        }

        fn precondition(&self) {
            assert_eq!(self.checkpointer.checkpoint_list.len(), 0);
        }

        fn checkpoint(mut self) -> TestState<MinCheckpoints> {
            self.precondition();

            for i in 0..KEEP {
                self.checkpointer
                    .commit_and_publish(uuid::Uuid::now_v7(), 0, None, Some(i as u64), Some(0))
                    .unwrap();
            }

            TestState::<MinCheckpoints> {
                checkpointer: self.checkpointer,
                tempdir: self.tempdir,
                _phantom: std::marker::PhantomData,
            }
        }
    }

    impl TestState<MinCheckpoints> {
        fn precondition(&self) {
            assert_eq!(self.checkpointer.checkpoint_list.len(), KEEP);

            assert!(self.extras().is_empty());
        }

        fn checkpoint(mut self) -> TestState<ExtraCheckpoints> {
            self.precondition();

            let uuid = uuid::Uuid::now_v7();
            self.checkpointer
                .commit_and_publish(uuid, 0, None, Some(2), Some(0))
                .unwrap();

            TestState::<ExtraCheckpoints> {
                checkpointer: self.checkpointer,
                tempdir: self.tempdir,
                _phantom: std::marker::PhantomData,
            }
        }
    }

    impl TestState<ExtraCheckpoints> {
        fn precondition(&self) {
            assert!(self.checkpointer.checkpoint_list.len() > KEEP);

            assert!(!self.extras().is_empty());
        }

        fn checkpoint(mut self) -> TestState<ExtraCheckpoints> {
            self.precondition();

            self.checkpointer
                .commit_and_publish(uuid::Uuid::now_v7(), 0, None, Some(3), Some(0))
                .unwrap();

            TestState::<ExtraCheckpoints> {
                checkpointer: self.checkpointer,
                tempdir: self.tempdir,
                _phantom: std::marker::PhantomData,
            }
        }

        fn gc(mut self) -> TestState<MinCheckpoints> {
            self.precondition();

            let removed = self.checkpointer.gc_keeping(HashSet::new(), KEEP).unwrap();
            assert!(!removed.is_empty());

            TestState::<MinCheckpoints> {
                checkpointer: self.checkpointer,
                tempdir: self.tempdir,
                _phantom: std::marker::PhantomData,
            }
        }

        fn gc_with_except(mut self, except: uuid::Uuid) -> TestState<ExtraCheckpoints> {
            self.precondition();

            self.checkpointer.gc_keeping([except].into(), KEEP).unwrap();

            assert!(self.extras().contains(&except));

            TestState::<ExtraCheckpoints> {
                checkpointer: self.checkpointer,
                tempdir: self.tempdir,
                _phantom: std::marker::PhantomData,
            }
        }
    }

    #[test]
    fn test_checkpointer() {
        // Empty checkpointer.
        let empty_checkpoints = TestState::<Empty>::new();

        // Add minimum number of checkpoints.
        let min_checkpoints = empty_checkpoints.checkpoint();

        // Add one extra checkpoint.
        let extra_checkpoints = min_checkpoints.checkpoint();

        // Veify we can GC back to minimum.
        let min_checkpoints = extra_checkpoints.gc();

        // Add two extra checkpoints.
        let one_extra = min_checkpoints.checkpoint();
        let two_extra = one_extra.checkpoint();

        // There should be more than the minimum number of checkpoints.
        let keep = two_extra.newest_extra();

        // And GC while keeping the newest extra checkpoint.
        // This should be the only extra checkpoint remaining.
        let one_extra = two_extra.gc_with_except(keep);
        assert!(one_extra.extras().contains(&keep) && one_extra.extras().len() == 1);

        // Add one extra checkpoint.
        let two_extra = one_extra.checkpoint();

        // Now lets try to GC while keeping the oldest extra checkpoint.
        let keep = two_extra.oldest_extra();
        let one_extra = two_extra.gc_with_except(keep);
        assert!(one_extra.extras().contains(&keep) && one_extra.extras().len() == 1);

        // Finally, GC back to minimum.
        let min_checkpoints = one_extra.gc();
        // Verify that this is a valid minimum checkpoint state.
        min_checkpoints.precondition();
    }

    /// Checkpoints `value` as a `dyn Data` and restores it into a fresh
    /// value, then does the same from a misaligned copy of the checkpoint.
    fn dyn_data_round_trip<T>(value: T)
    where
        T: crate::DBData,
    {
        use super::Checkpoint;
        use crate::dynamic::{DowncastTrait, DynData};

        let src: Box<DynData> = Box::new(value.clone());
        let bytes = src.checkpoint().unwrap();

        let mut dst: Box<DynData> = Box::<T>::default();
        dst.restore(&bytes).unwrap();
        assert_eq!((*dst).downcast_checked::<T>(), &value);

        let mut misaligned = vec![0u8];
        misaligned.extend_from_slice(&bytes);
        let mut dst: Box<DynData> = Box::<T>::default();
        dst.restore(&misaligned[1..]).unwrap();
        assert_eq!((*dst).downcast_checked::<T>(), &value);
    }

    /// `restore` for `dyn Data` reads the root object from the end of the
    /// checkpoint, so values with out-of-line data come back correctly.
    #[test]
    fn dyn_data_checkpoint_round_trip() {
        use crate::utils::Tup2;

        dyn_data_round_trip(String::from("short"));
        dyn_data_round_trip(String::from(
            "a string that is longer than the inline capacity of rkyv strings",
        ));
        dyn_data_round_trip(12345u64);
        dyn_data_round_trip(-7i32);
        dyn_data_round_trip(Some(-1i64));
        dyn_data_round_trip(Tup2(
            1u64,
            String::from("another string that does not fit inline"),
        ));
        dyn_data_round_trip(vec![
            String::from("one string"),
            String::from("two strings, the second longer"),
        ]);
        dyn_data_round_trip(());
    }

    /// `restore` for `dyn Data` rejects a buffer that is too short to hold the
    /// root object.
    #[test]
    fn dyn_data_restore_short_buffer() {
        use super::Checkpoint;
        use crate::dynamic::DynData;

        let mut dst: Box<DynData> = Box::new(String::from("x"));
        assert!(dst.restore(&[]).is_err());
        assert!(dst.restore(&[0xaa]).is_err());
    }
}
