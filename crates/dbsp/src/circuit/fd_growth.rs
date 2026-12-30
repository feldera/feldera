//! Logs the growth of the process's open file descriptors.
//!
//! A process that opens more file descriptors than its limit gets `EMFILE`
//! (see #8173). The log shows how the count grew before that, and warns as
//! it gets near the limit.

use std::{
    fmt::{Display, Formatter, Result as FmtResult},
    time::{Duration, Instant},
};

/// How long after startup to wait before the first line, so that the first
/// line does not record a count that startup is still building up.
const SETTLE: Duration = Duration::from_secs(30);

/// No line for fewer open file descriptors than this.
const FLOOR: u64 = 1_000;

/// Logs a new line if the count grows by this factor (as a ratio) since the
/// last line.
const GROWTH: (u64, u64) = (3, 2);

/// The action that raises the limit on open files. The warning here and
/// the `EMFILE` panic text both give it.
pub(crate) const RAISE_FD_LIMIT: &str = r#" * Increase the open-file limit of the pipeline's container.  The pipeline
   sets its soft limit to the hard limit when it starts, so increase the hard
   limit (`nofile`) in the container runtime."#;

/// The actions that make the pipeline use fewer open files. The warning here
/// and the panic texts for `EMFILE` and `ENFILE` all give them.
pub(crate) const USE_FEWER_FDS: &str = r#" * Decrease the number of workers (`workers` in the runtime configuration).

 * Give the pipeline more memory (`resources.memory_max`), so that fewer
   batches go to storage."#;

/// A line that [FdGrowth::observe] asks the caller to log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FdLine {
    /// Open file descriptors.
    pub open: u64,

    /// The process's soft limit on open file descriptors, if it has one.
    pub limit: Option<u64>,

    /// Open storage files, a part of `open`.
    pub storage_files: u64,

    /// The count and the time since the previous line, if there is one.
    pub previous: Option<(u64, Duration)>,
}

impl FdLine {
    /// True if this line is a warning: the count is more than half of the
    /// limit.
    pub fn is_warning(&self) -> bool {
        self.limit.is_some_and(|limit| self.open > limit / 2)
    }
}

impl Display for FdLine {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{} open file descriptors", self.open)?;
        if let Some(limit) = self.limit {
            let percent = self.open as f64 / limit as f64 * 100.0;
            write!(f, " ({percent:.0}% of the limit of {limit})")?;
        }
        write!(f, ", of which {} are storage files", self.storage_files)?;
        if let Some((open, elapsed)) = self.previous {
            write!(f, "; up from {open} {}s ago", elapsed.as_secs())?;
        }
        if self.is_warning() {
            write!(
                f,
                ". The pipeline crashes if it reaches the limit. To prevent this, do one of these actions, then restart the pipeline:\n\n{RAISE_FD_LIMIT}\n\n{USE_FEWER_FDS}"
            )?;
        }
        Ok(())
    }
}

/// The count that the last line logged.
#[derive(Copy, Clone, Debug)]
struct Logged {
    open: u64,
    headroom: Option<u64>,
    at: Instant,
}

/// Decides when to log the number of open file descriptors.
///
/// It logs a line at a new high-water mark when the count is at least
/// [GROWTH] times the count of the last line, or when the headroom (the limit
/// minus the count) is at most half of the headroom at the last line. The
/// first rule shows the trajectory with a logarithmic number of lines. The
/// second rule adds lines at about 50%, 75%, 87.5%, ... of the limit.
#[derive(Debug)]
pub(crate) struct FdGrowth {
    start: Instant,
    last: Option<Logged>,
}

impl FdGrowth {
    pub fn new(start: Instant) -> Self {
        Self { start, last: None }
    }

    /// Records that `open` file descriptors are open at `now`, `storage_files`
    /// of them for storage, with soft limit `limit`. Returns a line to log,
    /// if there is one.
    pub fn observe(
        &mut self,
        now: Instant,
        open: u64,
        storage_files: u64,
        limit: Option<u64>,
    ) -> Option<FdLine> {
        let headroom = limit.map(|limit| limit.saturating_sub(open));
        let log = match self.last {
            None => now.duration_since(self.start) >= SETTLE && open >= FLOOR,
            Some(last) => {
                open > last.open
                    && (open * GROWTH.1 >= last.open * GROWTH.0
                        || matches!((headroom, last.headroom),
                                    (Some(headroom), Some(last_headroom)) if headroom * 2 <= last_headroom))
            }
        };
        if !log {
            return None;
        }
        let previous = self
            .last
            .map(|last| (last.open, now.duration_since(last.at)));
        self.last = Some(Logged {
            open,
            headroom,
            at: now,
        });
        Some(FdLine {
            open,
            limit,
            storage_files,
            previous,
        })
    }
}

/// Returns the number of file descriptors that this process has open, or
/// `None` if it cannot count them.
pub(crate) fn open_fds() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        // Less 1 for the fd that `read_dir` uses to read the directory.
        let n = std::fs::read_dir("/proc/self/fd").ok()?.count() as u64;
        Some(n.saturating_sub(1))
    }
    #[cfg(not(target_os = "linux"))]
    None
}

/// Returns the soft limit on this process's open file descriptors, or `None`
/// if there is no limit or it is not known.
pub(crate) fn max_fds() -> Option<u64> {
    use nix::sys::resource::{RLIM_INFINITY, Resource, getrlimit};

    getrlimit(Resource::RLIMIT_NOFILE)
        .ok()
        .map(|(soft, _hard)| soft)
        .filter(|&soft| soft != RLIM_INFINITY)
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use std::time::Duration;

    use super::{FdGrowth, FdLine, RAISE_FD_LIMIT, USE_FEWER_FDS};
    use crate::utils::test::start_instant;

    const LIMIT: Option<u64> = Some(1_000_000);

    /// Feeds `counts`, one each 10 s from startup, and returns the counts
    /// that were logged.
    fn logged(counts: &[u64], limit: Option<u64>) -> Vec<u64> {
        let start = start_instant();
        let mut growth = FdGrowth::new(start);
        counts
            .iter()
            .enumerate()
            .filter_map(|(i, &open)| {
                let now = start + Duration::from_secs(10 * i as u64);
                growth.observe(now, open, 0, limit).map(|line| line.open)
            })
            .collect()
    }

    #[test]
    fn waits_to_settle_and_for_floor() {
        // Times 0, 10, 20 s are before the settle time; 30 s is below the
        // floor; 40 s is the first line.
        assert_eq!(
            logged(&[5_000, 5_000, 5_000, 999, 1_000], LIMIT),
            vec![1_000]
        );
    }

    #[test]
    fn logs_each_50_percent_of_growth() {
        assert_eq!(
            logged(
                &[0, 0, 0, 10_000, 14_999, 15_000, 20_000, 22_499, 22_500],
                LIMIT
            ),
            vec![10_000, 15_000, 22_500]
        );
    }

    #[test]
    fn logs_only_new_high_water_marks() {
        assert_eq!(
            logged(&[0, 0, 0, 10_000, 2_000, 4_000, 14_000, 15_000], LIMIT),
            vec![10_000, 15_000]
        );
    }

    #[test]
    fn logs_as_headroom_halves() {
        // 600,000 has headroom 400,000. Without the headroom rule, the next
        // line would wait for 900,000.
        assert_eq!(
            logged(
                &[
                    0, 0, 0, 600_000, 799_999, 800_000, 899_999, 900_000, 950_000
                ],
                LIMIT
            ),
            vec![600_000, 800_000, 900_000, 950_000]
        );
    }

    #[test]
    fn lower_limit_is_not_a_new_high() {
        // Less headroom only because the limit went down: no line.
        let start = start_instant();
        let mut growth = FdGrowth::new(start);
        let t = |secs| start + Duration::from_secs(secs);
        assert!(growth.observe(t(30), 10_000, 0, LIMIT).is_some());
        assert!(growth.observe(t(40), 9_000, 0, Some(20_000)).is_none());
    }

    #[test]
    fn no_limit_uses_growth_only() {
        assert_eq!(
            logged(&[0, 0, 0, 600_000, 800_000, 900_000], None),
            vec![600_000, 900_000]
        );
    }

    #[test]
    fn text() {
        let line = FdLine {
            open: 301_000,
            limit: Some(1_048_576),
            storage_files: 298_000,
            previous: Some((200_000, Duration::from_secs(720))),
        };
        assert!(!line.is_warning());
        assert_eq!(
            line.to_string(),
            "301000 open file descriptors (29% of the limit of 1048576), of which 298000 are storage files; up from 200000 720s ago"
        );

        let line = FdLine {
            open: 600_000,
            previous: None,
            ..line
        };
        assert!(line.is_warning());
        assert!(
            line.to_string()
                .starts_with("600000 open file descriptors (57% of the limit of 1048576), of which 298000 are storage files. The pipeline crashes")
        );
        assert!(line.to_string().contains(RAISE_FD_LIMIT));
        assert!(line.to_string().contains(USE_FEWER_FDS));
    }
}
