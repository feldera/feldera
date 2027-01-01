//! The clocks that the CPU profiler reads.

use crate::circuit::ThreadCpuTime;
use std::{
    fmt::Debug,
    sync::LazyLock,
    time::{Duration, Instant},
};

/// The wall time and the CPU time of the thread that reads them.
pub(crate) trait ThreadClock: Debug + Send + Sync {
    /// Returns the time that has passed since a fixed instant.
    fn wall(&self) -> Duration;

    /// Returns the time that the current thread has spent on the CPU.
    fn cpu(&self) -> Duration;
}

/// The clocks of the operating system.
#[derive(Debug)]
pub(crate) struct SystemClock;

impl ThreadClock for SystemClock {
    fn wall(&self) -> Duration {
        static BASE: LazyLock<Instant> = LazyLock::new(Instant::now);
        BASE.elapsed()
    }

    fn cpu(&self) -> Duration {
        ThreadCpuTime::now().0
    }
}

#[cfg(test)]
pub(crate) use scripted::ScriptedClock;

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod scripted {
    use super::ThreadClock;
    use crate::profile::{ParkReason, RuntimeIdle};
    use feldera_test::wait;
    use std::{
        sync::atomic::{AtomicU64, Ordering},
        time::Duration,
    };

    /// A clock that moves only when a test moves it, or by a fixed time after
    /// each reading.
    #[derive(Debug, Default)]
    pub(crate) struct ScriptedClock {
        wall_ns: AtomicU64,
        cpu_ns: AtomicU64,
        wall_tick: Duration,
        cpu_tick: Duration,
    }

    impl ScriptedClock {
        /// Returns a clock on which the time between two readings is always
        /// `wall`, of which the thread spends `cpu` on the CPU.
        pub(crate) fn ticking(wall: Duration, cpu: Duration) -> Self {
            Self {
                wall_tick: wall,
                cpu_tick: cpu,
                ..Self::default()
            }
        }

        /// Lets `duration` pass with the thread on the CPU.
        pub(crate) fn run(&self, duration: Duration) {
            advance(&self.cpu_ns, duration);
            self.block(duration);
        }

        /// Lets `duration` pass with the thread off the CPU.
        pub(crate) fn block(&self, duration: Duration) {
            advance(&self.wall_ns, duration);
        }

        /// Lets `duration` pass, at least once, while every one of `runtimes`
        /// is parked for `reason`.
        pub(crate) fn block_while_parked<'a>(
            &self,
            duration: Duration,
            reason: ParkReason,
            runtimes: impl Iterator<Item = &'a RuntimeIdle> + Clone,
        ) {
            wait(
                &format!("every runtime to wait for {}", reason.name()),
                || {
                    let parks = || runtimes.clone().map(|idle| idle.parked_for(reason));
                    let before = parks().collect::<Vec<_>>();
                    if before.contains(&None) {
                        return false;
                    }
                    self.block(duration);
                    // A runtime that woke up in the meantime parks again at a
                    // later time, or not at all.
                    parks().eq(before)
                },
            )
            .unwrap();
        }
    }

    impl ThreadClock for ScriptedClock {
        fn wall(&self) -> Duration {
            advance(&self.wall_ns, self.wall_tick)
        }

        fn cpu(&self) -> Duration {
            advance(&self.cpu_ns, self.cpu_tick)
        }
    }

    /// Moves `clock_ns` on by `duration`, and returns the time before.
    fn advance(clock_ns: &AtomicU64, duration: Duration) -> Duration {
        Duration::from_nanos(clock_ns.fetch_add(duration.as_nanos() as u64, Ordering::AcqRel))
    }
}
