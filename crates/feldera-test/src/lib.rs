//! Waiting in a test for an event of another thread or process.
//!
//! Any crate can use this one in its tests, so it depends on no other Feldera crate.
//!
//! `clippy.toml` bans the clock and the sleeps in test modules. These functions hold every use of
//! real time that a test needs, so the ban is off in this crate. None takes a time limit, because
//! a limit that is short enough to notice is also short enough to fail on a busy machine. The
//! common limit, [`default_timeout_ms`], only ends a test that would otherwise hang. Each function
//! takes a text that says what the test waits for, which the failure shows.
//!
//! | The test waits for | Use |
//! |---|---|
//! | a condition that another thread makes true | [`wait`], [`async_wait`] |
//! | a message | [`recv`] |
//! | the end of a future | [`completes`] |
//!
//! A test with `start_paused` reads the time with [`paused_now`].

use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::pin::pin;
use std::sync::LazyLock;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// The time limit of the waits when `FELDERA_TEST_WAIT_MS` is not set.
const DEFAULT_TIMEOUT_MS: u64 = 600_000;

/// The pause between two checks of a condition.
const POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Returns the time limit of the waits, in milliseconds: 600 s, or the value of the
/// `FELDERA_TEST_WAIT_MS` environment variable.
///
/// A mutation run sets the variable lower, so that a mutant that keeps rows from arriving
/// fails in seconds rather than after the full wait.
///
/// Panics if the variable is set but is not a number of milliseconds.
pub fn default_timeout_ms() -> u64 {
    static TIMEOUT_MS: LazyLock<u64> =
        LazyLock::new(|| timeout_ms_from(std::env::var("FELDERA_TEST_WAIT_MS").ok()));
    *TIMEOUT_MS
}

/// Returns the time limit that `FELDERA_TEST_WAIT_MS`, with the value `variable`, sets.
fn timeout_ms_from(variable: Option<String>) -> u64 {
    match variable {
        None => DEFAULT_TIMEOUT_MS,
        Some(text) => text.trim().parse().unwrap_or_else(|_| {
            panic!("FELDERA_TEST_WAIT_MS is not a number of milliseconds: '{text}'")
        }),
    }
}

/// Returns [`default_timeout_ms`] as a duration.
pub fn default_timeout() -> Duration {
    Duration::from_millis(default_timeout_ms())
}

/// A wait that ended at the time limit, with what it waited for.
#[derive(Clone, PartialEq, Eq)]
pub struct TimedOut {
    what: String,
    limit: Duration,
}

impl TimedOut {
    fn new(what: &str, limit: Duration) -> Self {
        Self {
            what: what.to_string(),
            limit,
        }
    }
}

impl Display for TimedOut {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "timed out after {:?} waiting for {}",
            self.limit, self.what
        )
    }
}

/// The same text as [`Display`], so that `unwrap` shows it.
impl Debug for TimedOut {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

impl std::error::Error for TimedOut {}

/// Waits until `predicate` is true, or returns an error that names `what` after
/// [`default_timeout_ms`].
///
/// `predicate` must return promptly: the limit does not end a call that blocks.
pub fn wait(what: &str, predicate: impl FnMut() -> bool) -> Result<(), TimedOut> {
    let start = Instant::now();
    poll(
        what,
        predicate,
        default_timeout(),
        || start.elapsed(),
        || std::thread::sleep(POLL_INTERVAL),
    )
}

/// Checks `predicate`, with `pause` between two checks, until it is true or `elapsed` reaches
/// `timeout`.
fn poll(
    what: &str,
    mut predicate: impl FnMut() -> bool,
    timeout: Duration,
    elapsed: impl Fn() -> Duration,
    pause: impl Fn(),
) -> Result<(), TimedOut> {
    loop {
        // The clock is read first: a predicate that becomes true during a
        // pause of this thread is not reported as a timeout.
        let timed_out = elapsed() >= timeout;
        if predicate() {
            return Ok(());
        }
        if timed_out {
            return Err(TimedOut::new(what, timeout));
        }
        pause();
    }
}

/// Waits until `predicate` is true, or returns an error that names `what` after
/// [`default_timeout_ms`]. One call of `predicate` has the same limit.
///
/// Time is tokio's, so the wait is deterministic in a test with `start_paused`.
pub async fn async_wait<P, Fut>(what: &str, predicate: P) -> Result<(), TimedOut>
where
    P: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let start = tokio::time::Instant::now();
    loop {
        // The clock is read first, as in `poll`.
        let timed_out = start.elapsed() >= default_timeout();
        match tokio::time::timeout(default_timeout(), predicate()).await {
            Ok(true) => return Ok(()),
            Ok(false) if !timed_out => tokio::time::sleep(POLL_INTERVAL).await,
            Ok(false) | Err(_) => return Err(TimedOut::new(what, default_timeout())),
        }
    }
}

/// Returns the next message of `receiver`.
///
/// Panics, naming `what`, if the sender is gone or no message arrives within
/// [`default_timeout_ms`].
#[track_caller]
pub fn recv<T>(what: &str, receiver: &Receiver<T>) -> T {
    match receiver.recv_timeout(default_timeout()) {
        Ok(message) => message,
        Err(RecvTimeoutError::Timeout) => panic!("{}", TimedOut::new(what, default_timeout())),
        Err(RecvTimeoutError::Disconnected) => panic!("the sender of {what} is gone"),
    }
}

/// Returns the output of `future`.
///
/// Panics, naming `what`, if the future does not end within [`default_timeout_ms`].
pub async fn completes<F: Future>(what: &str, future: F) -> F::Output {
    match tokio::time::timeout(default_timeout(), pin!(future)).await {
        Ok(output) => output,
        Err(_) => panic!("{}", TimedOut::new(what, default_timeout())),
    }
}

/// Returns the time of tokio's clock, which only a paused clock makes the same in every run.
///
/// Panics if the clock is not paused.
#[track_caller]
pub fn paused_now() -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    let real = Instant::now();
    while Instant::now() == real {
        std::hint::spin_loop();
    }
    assert_eq!(
        tokio::time::Instant::now(),
        now,
        "the clock of tokio is not paused"
    );
    now
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{
        TimedOut, async_wait, completes, default_timeout, paused_now, poll, recv, timeout_ms_from,
    };
    use std::cell::Cell;
    use std::sync::mpsc::channel;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_millis(20);

    /// A predicate that turns true while the thread was paused past the
    /// timeout is not a timeout.
    #[test]
    fn a_pause_past_the_timeout_checks_the_predicate_again() {
        let now = Cell::new(Duration::ZERO);
        let calls = Cell::new(0);
        let result = poll(
            "the second call",
            || {
                calls.set(calls.get() + 1);
                calls.get() == 2
            },
            TIMEOUT,
            || now.get(),
            || now.set(now.get() + 3 * TIMEOUT),
        );
        assert_eq!((result, calls.get()), (Ok(()), 2));
    }

    /// A predicate that stays false ends at the timeout, and the error names what it waited for.
    #[test]
    fn a_predicate_that_stays_false_times_out() {
        let now = Cell::new(Duration::ZERO);
        let result = poll(
            "the row",
            || false,
            TIMEOUT,
            || now.get(),
            || now.set(now.get() + TIMEOUT / 4),
        );
        assert_eq!(now.get(), TIMEOUT);
        assert_eq!(
            format!("{:?}", result.unwrap_err()),
            "timed out after 20ms waiting for the row"
        );
    }

    /// The same as the first test, for `async_wait`.
    #[tokio::test(start_paused = true)]
    async fn an_async_pause_past_the_timeout_checks_the_predicate_again() {
        let calls = Cell::new(0);
        let result = async_wait("the second call", || async {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                // The condition becomes true during this pause.
                tokio::time::advance(default_timeout() * 2).await;
                return false;
            }
            true
        })
        .await;
        assert_eq!((result, calls.get()), (Ok(()), 2));
    }

    /// A predicate that does not return ends at the timeout.
    #[tokio::test(start_paused = true)]
    async fn an_async_predicate_that_blocks_times_out() {
        let result = async_wait("the answer", std::future::pending).await;
        assert_eq!(result, Err(TimedOut::new("the answer", default_timeout())));
    }

    /// `paused_now` follows a paused clock, and refuses one that runs.
    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "the clock of tokio is not paused")]
    async fn paused_now_needs_a_paused_clock() {
        let start = paused_now();
        tokio::time::advance(TIMEOUT).await;
        assert_eq!(paused_now() - start, TIMEOUT);
        tokio::time::resume();
        paused_now();
    }

    /// `recv` returns the message, and a sender that is gone panics with the name of the message.
    #[test]
    #[should_panic(expected = "the sender of the second answer is gone")]
    fn recv_names_a_message_that_cannot_arrive() {
        let (sender, receiver) = channel();
        sender.send(1).unwrap();
        drop(sender);
        assert_eq!(recv("the first answer", &receiver), 1);
        recv("the second answer", &receiver);
    }

    /// A future that never ends panics with its name.
    #[tokio::test(start_paused = true)]
    #[should_panic(expected = "waiting for the reply")]
    async fn completes_names_a_future_that_does_not_end() {
        assert_eq!(completes("the first reply", async { 1 }).await, 1);
        completes("the reply", std::future::pending::<()>()).await;
    }

    /// Without the variable the waits take 600 s; with it, its value.
    #[test]
    fn the_variable_sets_the_default_timeout() {
        assert_eq!(timeout_ms_from(None), 600_000);
        assert_eq!(timeout_ms_from(Some("2500".to_string())), 2_500);
    }

    #[test]
    #[should_panic(expected = "FELDERA_TEST_WAIT_MS is not a number of milliseconds")]
    fn a_variable_that_is_not_a_number_panics() {
        timeout_ms_from(Some("ten seconds".to_string()));
    }
}
