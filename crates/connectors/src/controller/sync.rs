//! Pulls checkpoints from object storage into a pipeline's storage, and holds the metrics of
//! checkpoint pulls and pushes.

#[cfg(feature = "feldera-enterprise")]
use anyhow::Context;
use anyhow::anyhow;
use std::sync::atomic::AtomicU64;
#[cfg(feature = "feldera-enterprise")]
use std::sync::atomic::Ordering;

use crate::engine::{CheckpointSync, PipelineStorage};
use feldera_adapterlib::errors::journal::ControllerError;
use feldera_storage::histogram::ExponentialHistogram;
#[cfg(any(test, feature = "feldera-enterprise"))]
use feldera_types::checkpoint::{CheckpointMetadata, CheckpointSyncMetrics};
#[cfg(feature = "feldera-enterprise")]
use feldera_types::config::{FileBackendConfig, StorageBackendConfig, StorageOptions};
use feldera_types::{
    checkpoint::{HostInfo, RemoteMultihostCheckpoint},
    config::{PipelineIdentity, SyncConfig},
};

// Pull metrics
/// Bytes transferred when pulling a checkpoint.
pub static CHECKPOINT_SYNC_PULL_TRANSFERRED_BYTES: ExponentialHistogram =
    ExponentialHistogram::new();

/// Transfer speed when pulling a checkpoint, in bytes per second.
pub static CHECKPOINT_SYNC_PULL_TRANSFER_SPEED: ExponentialHistogram = ExponentialHistogram::new();

/// Number of checkpoints pulled successfully.
pub static CHECKPOINT_SYNC_PULL_SUCCESS: AtomicU64 = AtomicU64::new(0);

/// Number of failures when pulling a checkpoint.
pub static CHECKPOINT_SYNC_PULL_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Time taken to pull a checkpoint from object store in seconds.
pub static CHECKPOINT_SYNC_PULL_DURATION_SECONDS: ExponentialHistogram =
    ExponentialHistogram::new();

// Push metrics
/// Bytes transferred when pushing a checkpoint.
pub static CHECKPOINT_SYNC_PUSH_TRANSFERRED_BYTES: ExponentialHistogram =
    ExponentialHistogram::new();

/// Transfer speed when pushing a checkpoint, in bytes per second.
pub static CHECKPOINT_SYNC_PUSH_TRANSFER_SPEED: ExponentialHistogram = ExponentialHistogram::new();

/// Number of checkpoints pushed successfully.
pub static CHECKPOINT_SYNC_PUSH_SUCCESS: AtomicU64 = AtomicU64::new(0);

/// Number of failures when pushing a checkpoint.
pub static CHECKPOINT_SYNC_PUSH_FAILURES: AtomicU64 = AtomicU64::new(0);

/// Time taken to push a checkpoint to object store in seconds.
pub static CHECKPOINT_SYNC_PUSH_DURATION_SECONDS: ExponentialHistogram =
    ExponentialHistogram::new();

/// The checkpoint sync of `storage`, or an error if its engine has none.
pub(crate) fn checkpoint_sync(
    storage: &dyn PipelineStorage,
) -> anyhow::Result<&dyn CheckpointSync> {
    storage.sync().ok_or_else(|| {
        anyhow!("this pipeline's engine cannot sync checkpoints with object storage")
    })
}

/// Pulls `checkpoint` with [CheckpointSync::pull_multihost] if it is set, and
/// otherwise the checkpoint that `sync` names with [CheckpointSync::pull].
///
/// Only a host of a multihost pipeline, with `host_info`, can pull
/// `checkpoint`.
#[cfg(any(test, feature = "feldera-enterprise"))]
fn pull_target(
    checkpoint_sync: &dyn CheckpointSync,
    sync: &SyncConfig,
    host_info: Option<HostInfo>,
    standby: bool,
    checkpoint: Option<RemoteMultihostCheckpoint>,
    pipeline: &PipelineIdentity,
) -> anyhow::Result<(CheckpointMetadata, Option<CheckpointSyncMetrics>)> {
    match (checkpoint, host_info) {
        (None, _) => checkpoint_sync.pull(sync.to_owned(), host_info, standby, pipeline.clone()),
        (Some(checkpoint), Some(host_info)) => checkpoint_sync.pull_multihost(
            sync.to_owned(),
            host_info,
            standby,
            checkpoint,
            pipeline.clone(),
        ),
        (Some(_), None) => Err(anyhow!(
            "only a host of a multihost pipeline can pull a multihost checkpoint"
        )),
    }
}

/// Pulls the checkpoint specified by the sync config, or `checkpoint` if it is
/// set, and garbage collects all older checkpoints.
#[cfg(feature = "feldera-enterprise")]
fn pull_and_gc(
    storage: &dyn PipelineStorage,
    sync: &SyncConfig,
    prev: &mut uuid::Uuid,
    host_info: Option<HostInfo>,
    standby: bool,
    checkpoint: Option<RemoteMultihostCheckpoint>,
    pipeline: &PipelineIdentity,
) -> Result<CheckpointMetadata, ControllerError> {
    match checkpoint_sync(storage)
        .and_then(|checkpoint_sync| {
            pull_target(
                checkpoint_sync,
                sync,
                host_info,
                standby,
                checkpoint,
                pipeline,
            )
        })
        .map_err(|e| ControllerError::checkpoint_fetch_error(format!("{e:?}")))
    {
        Err(err) => {
            tracing::error!("{}", feldera_types::error::DetailedError::log_message(&err));
            feldera_types::log_debug_data!(tracing, "{err}");
            CHECKPOINT_SYNC_PULL_FAILURES.fetch_add(1, Ordering::Relaxed);
            Err(err)
        }
        Ok((cpm, metrics)) => {
            if cpm.uuid != *prev {
                CHECKPOINT_SYNC_PULL_SUCCESS.fetch_add(1, Ordering::Relaxed);
                *prev = cpm.uuid;
                if let Some(metrics) = metrics {
                    CHECKPOINT_SYNC_PULL_TRANSFER_SPEED.record(metrics.speed);
                    CHECKPOINT_SYNC_PULL_DURATION_SECONDS.record(metrics.duration.as_secs());
                    CHECKPOINT_SYNC_PULL_TRANSFERRED_BYTES.record(metrics.bytes);
                }
            }

            storage.gc_startup()?;

            Ok(cpm)
        }
    }
}

#[cfg(feature = "feldera-enterprise")]
pub fn is_pull_necessary(options: &StorageOptions) -> Option<&SyncConfig> {
    let StorageBackendConfig::File(ref file_cfg) = options.backend else {
        return None;
    };

    let FileBackendConfig {
        sync: Some(ref sync),
        ..
    } = **file_cfg
    else {
        return None;
    };

    sync.start_from_checkpoint.as_ref()?;

    Some(sync)
}

/// Pulls the latest checkpoint from object storage into `storage`, once, or
/// `checkpoint` if it is set (see [CheckpointSync::pull_multihost]).
///
/// Used as a pipeline starts, and by the multihost coordinator's pull endpoint.
#[cfg(feature = "feldera-enterprise")]
pub fn pull_once(
    storage: &dyn PipelineStorage,
    sync: &SyncConfig,
    host_info: Option<HostInfo>,
    standby: bool,
    checkpoint: Option<RemoteMultihostCheckpoint>,
    pipeline: &PipelineIdentity,
) -> Result<(), ControllerError> {
    pull_and_gc(
        storage,
        sync,
        &mut uuid::Uuid::nil(),
        host_info,
        standby,
        checkpoint,
        pipeline,
    )?;
    Ok(())
}

/// Takes ownership of the sync bucket for `pipeline` as it starts.
///
/// Called once per run, before the pipeline starts processing, when
/// `take_bucket_ownership` is set; see
/// [`CheckpointSync::take_ownership`].
///
/// # Arguments
/// - `storage`: local storage, used to stage the ownership file.
/// - `sync`: the pipeline's sync configuration.
/// - `pipeline`: identity of this pipeline.
///
/// # Returns
/// `Ok(())` once this pipeline owns the bucket; otherwise the error that fails
/// pipeline startup.
#[cfg(feature = "feldera-enterprise")]
pub fn take_bucket_ownership(
    storage: &dyn PipelineStorage,
    sync: &SyncConfig,
    pipeline: &PipelineIdentity,
) -> Result<(), ControllerError> {
    checkpoint_sync(storage)
        .and_then(|checkpoint_sync| {
            checkpoint_sync.take_ownership(sync.to_owned(), pipeline.clone())
        })
        .map_err(|e| {
            ControllerError::checkpoint_push_error(format!(
                "cannot take ownership of bucket '{}' at startup: {e:?}",
                sync.bucket
            ))
        })
}

#[cfg(not(feature = "feldera-enterprise"))]
pub fn pull_once(
    _storage: &dyn PipelineStorage,
    _sync: &SyncConfig,
    _host_info: Option<HostInfo>,
    _standby: bool,
    _checkpoint: Option<RemoteMultihostCheckpoint>,
    _pipeline: &PipelineIdentity,
) -> Result<(), ControllerError> {
    Err(ControllerError::EnterpriseFeature("checkpoint pull"))
}

#[cfg(feature = "feldera-enterprise")]
pub fn list_remote_checkpoints(
    storage: &dyn PipelineStorage,
    sync: &SyncConfig,
) -> Result<Vec<feldera_types::checkpoint::RemoteCheckpoint>, ControllerError> {
    checkpoint_sync(storage)
        .and_then(|checkpoint_sync| checkpoint_sync.list_remote(sync.to_owned()))
        .map_err(|e| ControllerError::checkpoint_fetch_error(format!("{e:?}")))
}

#[cfg(not(feature = "feldera-enterprise"))]
pub fn list_remote_checkpoints(
    _storage: &dyn PipelineStorage,
    _sync: &SyncConfig,
) -> Result<Vec<feldera_types::checkpoint::RemoteCheckpoint>, ControllerError> {
    Err(ControllerError::EnterpriseFeature("list S3 checkpoints"))
}

#[cfg(feature = "feldera-enterprise")]
pub fn continuous_pull<F>(
    storage: &dyn PipelineStorage,
    options: &StorageOptions,
    is_activated: F,
    host_info: Option<HostInfo>,
    pipeline: &PipelineIdentity,
) -> Result<(), ControllerError>
where
    F: Fn() -> bool,
{
    let StorageBackendConfig::File(ref file_cfg) = options.backend else {
        return Err(ControllerError::InvalidStandby(
            "standby mode requires file storage backend",
        ));
    };

    let FileBackendConfig {
        sync: Some(ref sync),
        ..
    } = **file_cfg
    else {
        return Err(ControllerError::InvalidStandby(
            "standby mode requires file storage backend to have synchronization configured",
        ));
    };

    sync.validate()
        .map_err(ControllerError::checkpoint_fetch_error)?;

    if sync.start_from_checkpoint.is_none() {
        return Err(ControllerError::InvalidStandby(
            "standby mode requires file storage backend to have synchronization configured to start from a checkpoint",
        ));
    }

    let mut cpm = None;
    let activation = checkpoint_sync(storage)
        .map_err(|e| ControllerError::checkpoint_fetch_error(format!("{e:?}")))?;

    if let Some(previous_activation) = activation.read_activation() {
        tracing::info!(
            "this pipeline was previously activated from {}, skipping standby mode",
            previous_activation
                .map(|p| format!("checkpoint '{}'", p.uuid))
                .unwrap_or_else(|| "scratch".to_owned())
        );
        return Ok(());
    }

    let mut prev = uuid::Uuid::nil();
    let mut pull_once_again_after_activation = false;

    // This should run at least once before checking for activation, to ensure
    // that we pull a checkpoint if one is available.
    // Also, if we receive an activation signal, we run one more iteration to
    // ensure that we have the latest checkpoint before activating.
    loop {
        match pull_and_gc(storage, sync, &mut prev, host_info, true, None, pipeline) {
            Err(err) => {
                // On our final attempt to pull the checkpoint after activation, if we fail, we should error out and not activate with a potentially stale or missing checkpoint.
                if pull_once_again_after_activation {
                    return Err(err);
                }
            }
            Ok(c) => {
                cpm = Some(c);
            }
        };

        if is_activated() {
            if pull_once_again_after_activation {
                // We've already done one iteration after activation, now we're done
                break;
            }
            pull_once_again_after_activation = true;
            // Continue to pull one more time to get the latest checkpoint
        }

        std::thread::sleep(sync.standby_pull_interval().into());
    }

    if let Err(marker_err) = activation
        .write_activation(&cpm)
        .context("failed to write activation marker file")
    {
        tracing::error!("{marker_err:?}");
        if sync.fail_if_no_checkpoint {
            return Err(ControllerError::checkpoint_fetch_error(format!(
                "{marker_err:?}"
            )));
        }
    }

    tracing::info!("pipeline activated");

    Ok(())
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use std::sync::Mutex;

    use anyhow::Result as AnyResult;
    use feldera_types::checkpoint::{
        CheckpointMetadata, CheckpointSyncMetrics, HostInfo, MultihostCheckpointKey,
        RemoteCheckpoint, RemoteMultihostCheckpoint,
    };
    use feldera_types::config::{PipelineIdentity, SyncConfig};
    use uuid::Uuid;

    use super::pull_target;
    use crate::engine::CheckpointSync;

    /// A [CheckpointSync] that records the pulls it gets.
    #[derive(Default)]
    struct RecordingSync {
        pulls: Mutex<Vec<String>>,
    }

    impl RecordingSync {
        fn pulls(&self) -> Vec<String> {
            self.pulls.lock().unwrap().clone()
        }
    }

    impl CheckpointSync for RecordingSync {
        fn push(
            &self,
            _checkpoint: Uuid,
            _sync: SyncConfig,
            _host_info: Option<HostInfo>,
            _pipeline: PipelineIdentity,
        ) -> AnyResult<Option<CheckpointSyncMetrics>> {
            unreachable!()
        }

        fn pull(
            &self,
            _sync: SyncConfig,
            host_info: Option<HostInfo>,
            standby: bool,
            _pipeline: PipelineIdentity,
        ) -> AnyResult<(CheckpointMetadata, Option<CheckpointSyncMetrics>)> {
            self.pulls
                .lock()
                .unwrap()
                .push(format!("pull {host_info:?} standby={standby}"));
            Ok((CheckpointMetadata::default(), None))
        }

        fn take_ownership(&self, _sync: SyncConfig, _pipeline: PipelineIdentity) -> AnyResult<()> {
            unreachable!()
        }

        fn list_remote(&self, _sync: SyncConfig) -> AnyResult<Vec<RemoteCheckpoint>> {
            unreachable!()
        }

        fn can_pull_multihost(&self) -> bool {
            true
        }

        fn pull_multihost(
            &self,
            _sync: SyncConfig,
            host_info: HostInfo,
            standby: bool,
            checkpoint: RemoteMultihostCheckpoint,
            _pipeline: PipelineIdentity,
        ) -> AnyResult<(CheckpointMetadata, Option<CheckpointSyncMetrics>)> {
            self.pulls.lock().unwrap().push(format!(
                "pull_multihost {} of {} standby={standby} steps={}",
                host_info.host_idx, host_info.n_hosts, checkpoint.key.steps
            ));
            Ok((CheckpointMetadata::default(), None))
        }

        fn read_activation(&self) -> Option<Option<CheckpointMetadata>> {
            unreachable!()
        }

        fn write_activation(&self, _checkpoint: &Option<CheckpointMetadata>) -> AnyResult<()> {
            unreachable!()
        }
    }

    fn sync_config() -> SyncConfig {
        serde_json::from_value(serde_json::json!({"bucket": "b"})).unwrap()
    }

    fn pipeline() -> PipelineIdentity {
        PipelineIdentity {
            name: "pipeline-test".into(),
            given_name: None,
        }
    }

    fn host(host_idx: usize) -> Option<HostInfo> {
        Some(HostInfo {
            host_idx,
            n_hosts: 2,
        })
    }

    fn checkpoint() -> Option<RemoteMultihostCheckpoint> {
        Some(RemoteMultihostCheckpoint {
            key: MultihostCheckpointKey {
                multihost_uuid: Some(Uuid::now_v7()),
                steps: 5,
                fingerprint: 7,
            },
            read_bucket: false,
        })
    }

    /// A resolved checkpoint goes to `pull_multihost`, with this host.
    #[test]
    fn a_checkpoint_pulls_with_pull_multihost() {
        let sync = RecordingSync::default();
        pull_target(
            &sync,
            &sync_config(),
            host(1),
            true,
            checkpoint(),
            &pipeline(),
        )
        .unwrap();
        assert_eq!(sync.pulls(), ["pull_multihost 1 of 2 standby=true steps=5"]);
    }

    /// Without a resolved checkpoint, the host pulls as the sync config says,
    /// as an older coordinator expects.
    #[test]
    fn no_checkpoint_pulls_as_the_config_says() {
        let sync = RecordingSync::default();
        pull_target(&sync, &sync_config(), host(0), false, None, &pipeline()).unwrap();
        pull_target(&sync, &sync_config(), None, true, None, &pipeline()).unwrap();
        assert_eq!(
            sync.pulls(),
            [
                "pull Some(HostInfo { host_idx: 0, n_hosts: 2 }) standby=false",
                "pull None standby=true",
            ]
        );
    }

    /// A single-host pipeline cannot pull a multihost checkpoint.
    #[test]
    fn a_checkpoint_without_host_info_fails() {
        let sync = RecordingSync::default();
        let error = pull_target(
            &sync,
            &sync_config(),
            None,
            false,
            checkpoint(),
            &pipeline(),
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("only a host of a multihost pipeline"),
            "{error:#}"
        );
        assert!(sync.pulls().is_empty());
    }
}
