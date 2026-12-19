//! The targets of a Delta Lake input connector in the `manual` transaction
//! mode.
//!
//! In this mode the client names a table version with the `set_target_version`
//! command, and the connector ingests everything up to that version in one
//! transaction: a window.  The command and the connector's worker share a
//! [`ManualTargets`].  The command opens a window, and the worker reads it.
//!
//! A command changes the phase with solid edges, and the worker with dotted
//! ones.
//!
//! ```text
//!                 ┌────────┐
//!                 │  Busy  │
//!                 └───┬────┘
//!                     ┆ waits for a target
//!                     ▼
//!                 ┌────────┐ no more input ┌────────┐
//!                 │  Idle  ├┄┄┄┄┄┄┄┄┄┄┄┄┄┄►│  Done  │
//!                 └─┬──────┘               └────────┘
//!    accepts a      │    ▲
//!    target         │    ┆ reaches the target
//!                   ▼    ┆
//!                 ┌──────┴─┐
//!                 │ Window │
//!                 └────────┘
//! ```
//!
//! A worker that ends in a phase other than `Done` leaves `Stopped`.

use feldera_adapterlib::transport::InputCommandError;
use serde::Deserialize;
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, watch};

/// A command of the Delta Lake input connector.
#[derive(Debug, Deserialize, PartialEq, Eq)]
pub(super) enum DeltaInputCommand {
    /// Ingest the table up to and including this version in one transaction.
    #[serde(rename = "set_target_version")]
    SetTargetVersion(i64),
}

impl DeltaInputCommand {
    /// Parses a command.
    ///
    /// # Arguments
    ///
    /// * `command` - The JSON value that the client sent.
    ///
    /// # Returns
    ///
    /// The command, or an error that shows the form that the connector
    /// accepts.
    pub(super) fn parse(command: serde_json::Value) -> Result<Self, InputCommandError> {
        let parsed = serde_json::from_value::<Self>(command).map_err(|error| {
            InputCommandError::Invalid(format!(
                "invalid command: {error}; the DeltaLake input connector supports {{\"set_target_version\": <table version>}}"
            ))
        })?;
        let Self::SetTargetVersion(target) = parsed;
        if target < 0 {
            return Err(InputCommandError::Invalid(format!(
                "invalid target version {target}: a table version is not negative"
            )));
        }
        Ok(parsed)
    }
}

/// The table versions that a connector ingests in one transaction, up to and
/// including `target`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ManualWindow {
    /// The last table version of the window.
    pub(super) target: i64,

    /// The label of the window's transaction.
    pub(super) label: String,
}

/// What a connector in the manual transaction mode does about targets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum ManualPhase {
    /// The worker does not wait for a target: it starts, or it finishes the
    /// snapshot that a restart interrupted.
    Busy,

    /// The worker waits for a target.  It has ingested the table up to
    /// `version`, or nothing if it must read a snapshot first.
    Idle { version: Option<i64> },

    /// A command accepted a target, and the worker reads up to it.
    Window(ManualWindow),

    /// The connector is at the end of its input, at `version`.
    Done {
        version: Option<i64>,

        /// True on a host of a distributed connector that leaves the table's
        /// log to another host.  False if no host follows the log.
        follows_elsewhere: bool,
    },

    /// The worker ended without reaching the end of its input.
    Stopped,
}

/// What a `set_target_version` command does.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum TargetDecision {
    /// Open a window up to the target, if the table has that version.
    Accept,

    /// The window up to the target is open already: wait until the connector
    /// is in its transaction.
    Open,

    /// Nothing: the connector is at the target, or this host reads nothing
    /// more.
    Reached,

    /// Refuse the target.
    Refuse(InputCommandError),
}

impl ManualPhase {
    /// Decides what a `set_target_version` command does in this phase.
    ///
    /// # Arguments
    ///
    /// * `target` - The table version that the command names.
    ///
    /// # Returns
    ///
    /// The decision.  It does not cover what the phase does not show: whether
    /// the table has the version, and whether the pipeline can start a
    /// transaction for the connector now.
    pub(super) fn decide(&self, target: i64) -> TargetDecision {
        use TargetDecision::{Accept, Open, Reached, Refuse};

        let lower = |version: i64| {
            Refuse(InputCommandError::Invalid(format!(
                "target version {target} is lower than table version {version}, which the connector has ingested already"
            )))
        };
        match self {
            Self::Busy => Refuse(InputCommandError::Conflict(
                "the connector is not ready for a target version: it is starting, or it is finishing the snapshot that a restart interrupted"
                    .to_string(),
            )),
            Self::Stopped => Refuse(InputCommandError::Conflict(
                "the connector has stopped".to_string(),
            )),
            Self::Window(window) if window.target == target => Open,
            Self::Window(window) => Refuse(InputCommandError::Conflict(format!(
                "the connector is ingesting the table up to target version {}; it accepts another target version when it has reached this one and the transaction has committed",
                window.target
            ))),
            Self::Idle {
                version: Some(version),
            }
            | Self::Done {
                version: Some(version),
                ..
            } if target < *version => lower(*version),
            Self::Idle {
                version: Some(version),
            }
            | Self::Done {
                version: Some(version),
                ..
            } if target == *version => Reached,
            Self::Idle { .. } => Accept,
            Self::Done {
                follows_elsewhere: true,
                ..
            } => Reached,
            Self::Done {
                version,
                follows_elsewhere: false,
            } => Refuse(InputCommandError::Invalid(format!(
                "the connector is at the end of its input{} and accepts no other target version",
                version.map_or_else(String::new, |version| format!(
                    ", at table version {version},"
                ))
            ))),
        }
    }
}

/// The state that the `set_target_version` command and the worker of a
/// connector in the manual transaction mode share.
pub(super) struct ManualTargets {
    /// The phase.  The worker waits on it for a window.
    phase: watch::Sender<ManualPhase>,

    /// Held by a command while it decides on a target and opens a window, so
    /// that two commands cannot open two windows.
    pub(super) deciding: AsyncMutex<()>,
}

impl ManualTargets {
    pub(super) fn new() -> Self {
        Self {
            phase: watch::Sender::new(ManualPhase::Busy),
            deciding: AsyncMutex::new(()),
        }
    }

    /// Returns the current phase.
    pub(super) fn phase(&self) -> ManualPhase {
        self.phase.borrow().clone()
    }

    /// For a command: waits until the worker has left the phase in which it
    /// starts, so that a client can set a target as soon as it has started
    /// the pipeline.
    ///
    /// # Arguments
    ///
    /// * `limit` - The longest time to wait.
    ///
    /// # Returns
    ///
    /// The phase after the wait, which is still [`ManualPhase::Busy`] if the
    /// worker did not leave it in time.
    pub(super) async fn started_phase(&self, limit: Duration) -> ManualPhase {
        let mut phases = self.phase.subscribe();
        let _ =
            tokio::time::timeout(limit, phases.wait_for(|phase| *phase != ManualPhase::Busy)).await;
        self.phase()
    }

    /// For the worker: waits until a command opens a window.
    ///
    /// # Arguments
    ///
    /// * `version` - The table version that the connector has ingested up to,
    ///   or `None` if the window must start with a snapshot.
    ///
    /// # Returns
    ///
    /// The window to read.
    pub(super) async fn next_window(&self, version: Option<i64>) -> ManualWindow {
        self.phase.send_replace(ManualPhase::Idle { version });
        let mut phases = self.phase.subscribe();
        let phase = phases
            .wait_for(|phase| matches!(phase, ManualPhase::Window(_)))
            .await
            .expect("the sender of the phase lives as long as `self`");
        match &*phase {
            ManualPhase::Window(window) => window.clone(),
            _ => unreachable!("the wait ends only in a window"),
        }
    }

    /// Records that the connector reads `window`: for a command, the window
    /// that it accepted, and for the worker, the window that it continues
    /// after a restart.
    pub(super) fn open_window(&self, window: ManualWindow) {
        self.phase.send_replace(ManualPhase::Window(window));
    }

    /// For the worker: records that the connector is at the end of its input.
    ///
    /// # Arguments
    ///
    /// * `version` - The table version that the connector has ingested up to.
    /// * `follows_elsewhere` - True if another host of the connector follows
    ///   the table's log.
    pub(super) fn finish(&self, version: Option<i64>, follows_elsewhere: bool) {
        self.phase.send_replace(ManualPhase::Done {
            version,
            follows_elsewhere,
        });
    }

    /// Records that the worker ended.  A worker that reached the end of its
    /// input stays in that phase.
    pub(super) fn stop(&self) {
        self.phase.send_if_modified(|phase| {
            let stop = !matches!(phase, ManualPhase::Done { .. });
            if stop {
                *phase = ManualPhase::Stopped;
            }
            stop
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn window(target: i64) -> ManualWindow {
        ManualWindow {
            target,
            label: format!("follow-{target}"),
        }
    }

    fn is_invalid(decision: &TargetDecision) -> bool {
        matches!(
            decision,
            TargetDecision::Refuse(InputCommandError::Invalid(_))
        )
    }

    fn is_conflict(decision: &TargetDecision) -> bool {
        matches!(
            decision,
            TargetDecision::Refuse(InputCommandError::Conflict(_))
        )
    }

    #[test]
    fn parses_the_command() {
        assert_eq!(
            DeltaInputCommand::parse(json!({"set_target_version": 7})),
            Ok(DeltaInputCommand::SetTargetVersion(7))
        );
        assert_eq!(
            DeltaInputCommand::parse(json!({"set_target_version": 0})),
            Ok(DeltaInputCommand::SetTargetVersion(0))
        );
    }

    #[test]
    fn rejects_malformed_commands() {
        for command in [
            json!({"set_target_version": -1}),
            json!({"set_target_version": "7"}),
            json!({"set_target_version": 1.5}),
            json!({"set_target_version": null}),
            json!({"flush": 7}),
            json!("set_target_version"),
            json!({}),
        ] {
            let error = DeltaInputCommand::parse(command.clone()).unwrap_err();
            assert!(
                matches!(error, InputCommandError::Invalid(_)),
                "{command}: {error:?}"
            );
        }
    }

    /// Before the snapshot, any version can be the first target.
    #[test]
    fn idle_without_a_version_accepts_any_target() {
        let phase = ManualPhase::Idle { version: None };
        assert_eq!(phase.decide(0), TargetDecision::Accept);
        assert_eq!(phase.decide(12), TargetDecision::Accept);
    }

    #[test]
    fn idle_compares_the_target_with_its_version() {
        let phase = ManualPhase::Idle { version: Some(5) };
        assert!(is_invalid(&phase.decide(4)));
        assert_eq!(phase.decide(5), TargetDecision::Reached);
        assert_eq!(phase.decide(6), TargetDecision::Accept);
    }

    /// An open window takes its own target again and no other target.
    #[test]
    fn window_refuses_another_target() {
        let phase = ManualPhase::Window(window(9));
        assert_eq!(phase.decide(9), TargetDecision::Open);
        assert!(is_conflict(&phase.decide(8)));
        assert!(is_conflict(&phase.decide(10)));
    }

    #[test]
    fn busy_and_stopped_refuse_every_target() {
        for phase in [ManualPhase::Busy, ManualPhase::Stopped] {
            assert!(is_conflict(&phase.decide(3)), "{phase:?}");
        }
    }

    /// In `snapshot` mode the connector takes one target.
    #[test]
    fn done_without_a_follower_takes_only_its_version() {
        let phase = ManualPhase::Done {
            version: Some(5),
            follows_elsewhere: false,
        };
        assert!(is_invalid(&phase.decide(4)));
        assert_eq!(phase.decide(5), TargetDecision::Reached);
        assert!(is_invalid(&phase.decide(6)));

        let unknown = ManualPhase::Done {
            version: None,
            follows_elsewhere: false,
        };
        assert!(is_invalid(&unknown.decide(6)));
    }

    /// A host that leaves the log to another host has nothing to do for a
    /// later target.
    #[test]
    fn done_with_a_follower_elsewhere_ignores_later_targets() {
        let phase = ManualPhase::Done {
            version: Some(5),
            follows_elsewhere: true,
        };
        assert!(is_invalid(&phase.decide(4)));
        assert_eq!(phase.decide(5), TargetDecision::Reached);
        assert_eq!(phase.decide(6), TargetDecision::Reached);
    }

    #[tokio::test]
    async fn the_worker_gets_the_window_that_a_command_opens() {
        let targets = Arc::new(ManualTargets::new());
        assert_eq!(targets.phase(), ManualPhase::Busy);

        let worker = tokio::spawn({
            let targets = Arc::clone(&targets);
            async move { targets.next_window(Some(3)).await }
        });
        let idle = ManualPhase::Idle { version: Some(3) };
        while targets.phase() != idle {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(!worker.is_finished());

        targets.open_window(window(8));
        assert_eq!(worker.await.unwrap(), window(8));
        assert_eq!(targets.phase(), ManualPhase::Window(window(8)));
    }

    /// A command waits for a worker that is starting, but not for longer
    /// than its limit.
    #[tokio::test(start_paused = true)]
    async fn a_command_waits_for_the_worker_to_start() {
        let targets = Arc::new(ManualTargets::new());
        assert_eq!(
            targets.started_phase(Duration::from_secs(5)).await,
            ManualPhase::Busy
        );

        let command = tokio::spawn({
            let targets = Arc::clone(&targets);
            async move { targets.started_phase(Duration::from_secs(5)).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        targets.finish(Some(4), false);
        assert_eq!(
            command.await.unwrap(),
            ManualPhase::Done {
                version: Some(4),
                follows_elsewhere: false
            }
        );
    }

    #[test]
    fn stop_keeps_the_end_of_input() {
        let targets = ManualTargets::new();
        targets.stop();
        assert_eq!(targets.phase(), ManualPhase::Stopped);

        let done = ManualPhase::Done {
            version: Some(2),
            follows_elsewhere: false,
        };
        targets.finish(Some(2), false);
        targets.stop();
        assert_eq!(targets.phase(), done);
    }
}
