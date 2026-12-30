use feldera_types::error::DetailedError;
use std::borrow::Cow;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::mpsc::RecvTimeoutError;
use std::time::{Duration, Instant};

use anyhow::{Result as AnyResult, bail};
use dashmap::DashMap;
pub(crate) use feldera_adapterlib::utils::long_operation::LongOperationWarning;
pub(crate) use feldera_adapterlib::utils::truncate_ellipse;
use feldera_adapterlib::{
    catalog::SerCursor, diagnostic::ConnectorDiagnostic, format::ErrorWithUserData,
};
use feldera_types::program_schema::SqlIdentifier;
use feldera_types::{adapter_stats::INVALID_FRAGMENT_MARKER, secret_redaction::SecretRedactor};
use itertools::Itertools;
use size_of::HumanBytes;
use tracing::{info, warn};

/// Tracks and reports memory use.
pub(crate) struct MemoryUseReporter {
    /// When we were created.
    ///
    /// We don't want to report on memory use for a while afterward, since it
    /// will take some time to reach what we hope is a steady state.
    start: Instant,

    /// The most recently measured memory use, in bytes.
    current: u64,

    /// The peak memory use we last reported, in bytes, and when we reported it.
    ///
    /// This is a peak value: we only ever report a new value when the usage
    /// increases substantially from the previously reported value.
    peak: Option<(Instant, u64)>,

    /// Minimum amount of memory to report on, in bytes.
    min_memory: u64,

    /// Name of the resource being reported, for use in log messages.
    name: &'static str,
}

impl MemoryUseReporter {
    pub(crate) fn new(name: &'static str, min_memory: u64) -> Self {
        Self {
            start: Instant::now(),
            current: 0,
            peak: None,
            min_memory,
            name,
        }
    }

    /// The most recent measured memory use in bytes.
    pub(crate) fn current(&self) -> usize {
        self.current as usize
    }

    /// Updates the record of memory in use to `memory`, in bytes, and logs the
    /// change if appropriate, which means either:
    ///
    /// - Over `min_memory`, after 60 seconds from initialization, or
    ///
    /// - Over 10% growth since the previous report.
    pub(crate) fn update(&mut self, memory: u64) {
        /// Minimum time before first report.
        const REPORT_DELAY: Duration = Duration::from_secs(60);

        self.current = memory;
        if self.start.elapsed() < REPORT_DELAY {
            return;
        }

        match &self.peak {
            None if memory > self.min_memory => {
                info!(
                    "{}: {} after {} seconds",
                    self.name,
                    HumanBytes::new(memory),
                    self.start.elapsed().as_secs()
                );
            }
            Some((last_time, last_memory)) if memory > *last_memory * 11 / 10 => {
                info!(
                    "{}: Grew {:.0}%, from {} to {}, in last {} seconds",
                    self.name,
                    memory as f64 / *last_memory as f64 * 100.0 - 100.0,
                    HumanBytes::new(*last_memory),
                    HumanBytes::new(memory),
                    last_time.elapsed().as_secs()
                );
            }
            _ => return,
        }
        self.peak = Some((Instant::now(), memory));
    }
}

/// Operations over an indexed view.
#[derive(Debug)]
pub enum IndexedOperationType {
    Insert,
    Delete,
    Upsert,
}

/// Report unique key constraint violation in an output connector.
pub fn non_unique_key_error(
    view_name: &SqlIdentifier,
    index_name: &SqlIdentifier,
    error: &str,
    cursor: &mut dyn SerCursor,
) -> ErrorWithUserData {
    cursor.rewind_vals();
    let key_json = cursor.key_to_json().unwrap_or_else(|e| {
        serde_json::Value::String(format!(
            "(unable to display key: error converting record key to JSON format: {e})"
        ))
    });

    let mut updates = Vec::new();
    let mut counter = 0;

    // Print up to 10 updates. 3 is sufficient to show non-uniqueness.
    while cursor.val_valid() && counter < 10 {
        let w = cursor.weight();

        if w == 0 {
            cursor.step_val();
            continue;
        }

        updates.push(format!(
            "    {}: {:+}",
            cursor.val_to_json().unwrap_or_else(|e| {
                serde_json::Value::String(format!(
                    "(unable to display record: error converting record to JSON format: {e})"
                ))
            }),
            w
        ));

        cursor.step_val();
        counter += 1;
    }

    if cursor.val_valid() {
        updates.push("    ...".to_string());
    }

    let record = format!("Key: {key_json}\nUpdates:\n{}", updates.join("\n"));
    ErrorWithUserData::new(
        format!(
            "Output index '{index_name}' requires unique keys in view '{view_name}'. Change the view or remove the connector's index setting. Error description: {error}."
        ),
        &record,
        None,
    )
}

/// Redact secrets in an error from `non_unique_key_error`.
///
/// Redact the quoted key and updates apart from the description, so that the result is still
/// an `ErrorWithUserData` and the status can store the two parts.
pub(crate) fn redact_non_unique_key_error(
    error: anyhow::Error,
    redactor: &SecretRedactor,
) -> anyhow::Error {
    let Some(quoted) = error.downcast_ref::<ErrorWithUserData>() else {
        return ConnectorDiagnostic::from_anyhow(error, redactor).into();
    };
    let record =
        ConnectorDiagnostic::from_anyhow(anyhow::anyhow!("{}", quoted.user_data()), redactor);
    let diagnostic = ConnectorDiagnostic::from_anyhow(error, redactor);
    if let Some(description) = diagnostic
        .message()
        .strip_suffix(&format!("\n{INVALID_FRAGMENT_MARKER} '{record}'"))
    {
        return ErrorWithUserData::new(description, record.message(), None).into();
    }
    // A secret crosses the boundary. The remaining text can still contain row data.
    ConnectorDiagnostic::fixed("Cannot display the duplicate index key after secret redaction.")
        .into()
}

/// Determine whether the key under an indexed cursor is an insert, delete or upsert.
pub fn indexed_operation_type(
    view_name: &SqlIdentifier,
    index_name: &SqlIdentifier,
    cursor: &mut dyn SerCursor,
) -> AnyResult<Option<IndexedOperationType>> {
    let mut found_insert = false;
    let mut found_delete = false;

    // First pass: determine the operation type.
    while cursor.val_valid() {
        let w = cursor.weight();

        if w == 0 {
            cursor.step_val();
            continue;
        }

        if w > 1 {
            bail!(non_unique_key_error(
                view_name,
                index_name,
                &format!("A record is inserted {w} times"),
                cursor
            ));
        }

        if w < -1 {
            bail!(non_unique_key_error(
                view_name,
                index_name,
                &format!("A record is deleted {} times", w.unsigned_abs()),
                cursor
            ));
        }

        if w == 1 {
            if found_insert {
                bail!(non_unique_key_error(
                    view_name,
                    index_name,
                    "Multiple new values for the same key",
                    cursor
                ));
            }

            found_insert = true;
        }

        if w == -1 {
            if found_delete {
                bail!(non_unique_key_error(
                    view_name,
                    index_name,
                    "Multiple deleted values for the same key",
                    cursor
                ));
            }

            found_delete = true;
        }

        cursor.step_val();
    }

    Ok(match (found_insert, found_delete) {
        (true, false) => Some(IndexedOperationType::Insert),
        (false, true) => Some(IndexedOperationType::Delete),
        (true, true) => Some(IndexedOperationType::Upsert),
        (false, false) => return Ok(None),
    })
}

/// Largest offset `<= index` that falls on a char boundary of `s`.
fn floor_char_boundary(s: &str, index: usize) -> usize {
    let mut index = index.min(s.len());
    while index > 0 && !s.is_char_boundary(index) {
        index -= 1;
    }
    index
}

/// Smallest offset `>= index` that falls on a char boundary of `s`.
fn ceil_char_boundary(s: &str, index: usize) -> usize {
    let mut index = index.min(s.len());
    while index < s.len() && !s.is_char_boundary(index) {
        index += 1;
    }
    index
}

/// Truncates `s` to roughly `len` bytes by cutting out the middle, reporting how
/// many bytes were dropped.
///
/// Use this instead of [`truncate_ellipse`] when the tail of the string carries
/// as much information as the head. An `anyhow` error chain formatted with
/// `{:?}` is the motivating case: it leads with the outermost context and ends
/// with the root cause, so dropping the tail throws away the actual failure.
pub(crate) fn truncate_ellipse_middle(s: &str, len: usize) -> Cow<'_, str> {
    if s.len() <= len {
        return Cow::Borrowed(s);
    }

    let head_len = len / 2;
    let head_end = floor_char_boundary(s, head_len);
    let tail_start = ceil_char_boundary(s, s.len() - (len - head_len));

    let marker = elision_marker(tail_start - head_end);
    format!("{}{marker}{}", &s[..head_end], &s[tail_start..]).into()
}

fn elision_marker(bytes: usize) -> String {
    format!("\n... [{bytes} bytes elided] ...\n")
}

/// Include the elision marker in the byte budget.
pub(crate) fn truncate_ellipse_middle_to_fit(s: &str, budget: usize) -> Cow<'_, str> {
    if s.len() <= budget {
        return Cow::Borrowed(s);
    }
    let marker_len = elision_marker(s.len()).len();
    if marker_len > budget {
        return truncate_ellipse(s, budget.saturating_sub(3), "...");
    }
    truncate_ellipse_middle(s, budget - marker_len)
}

pub(crate) fn missing_pipeline_identity_message(operation: &str) -> String {
    format!(
        "{operation}: pipeline has no system-assigned name (config.name), which is necessary to verify ownership"
    )
}

/// For logging with a non-constant level.  From
/// <https://github.com/tokio-rs/tracing/issues/2730>
#[macro_export]
macro_rules! dyn_event {
    ($lvl:expr_2021, $($arg:tt)+) => {
        match $lvl {
            ::tracing::Level::TRACE => ::tracing::trace!($($arg)+),
            ::tracing::Level::DEBUG => ::tracing::debug!($($arg)+),
            ::tracing::Level::INFO => ::tracing::info!($($arg)+),
            ::tracing::Level::WARN => ::tracing::warn!($($arg)+),
            ::tracing::Level::ERROR => ::tracing::error!($($arg)+),
        }
    };
}

/// Execute a set of `tasks` on a thread pool with `num_threads`.
///
/// Each of the `tasks` is a `(name, closure)` pair.  The names allow the names
/// of tasks that run a long time to be logged.
///
/// Will execute up to `num_threads` tasks in parallel.
///
/// # Error handling
///
/// If one of the tasks returns an error, this error is returned to the caller.
/// At this point any tasks that are not yet running will be canceled; however
/// tasks that are a already running will be allowed to finish; however tasks that
/// are already running will continue running, since we don't have a way to cancel them.
/// The function doesn't wait for these tasks to finish; they will continue running
/// in the background after the function returns.
///
// TODO:
// * add a flag to wait for all tasks to finish on error.
// * if we go async, it may be possible to cancel tasks.
//
// # Panics
//
// This function doesn't implement any form of panic handling. If a task can panic,
// you can wrap it in `catch_unwind` and convert a panic into an error.
pub(crate) fn run_on_thread_pool<I, T, E>(name: &str, num_threads: usize, tasks: I) -> Result<(), E>
where
    I: IntoIterator<Item = (String, Box<dyn FnOnce() -> Result<T, E> + Send>)>,
    T: Send + 'static,
    // The log gets `DetailedError::log_message`: the text of an error of a
    // connector can quote a record.
    E: Send + DetailedError + 'static,
{
    let thread_pool = threadpool::Builder::new()
        .num_threads(num_threads)
        .thread_name(name.to_string())
        .build();
    let (tx, rx) = std::sync::mpsc::channel();
    let cancel = Arc::new(AtomicBool::new(false));

    let mut names = Vec::new();
    for (name, task) in tasks {
        names.push(name.clone());
        let cancel = cancel.clone();
        let tx = tx.clone();
        thread_pool.execute(move || {
            if cancel.load(Ordering::Acquire) {
                return;
            }

            let result = task();
            if result.is_err() {
                cancel.store(true, Ordering::Release);
            }
            let _ = tx.send((result, name));
        })
    }

    let mut long_operation = LongOperationWarning::new(Duration::from_secs(5));
    while !names.is_empty() {
        match rx.recv_timeout(Duration::from_secs(1)) {
            Ok((Err(error), name)) => {
                warn!("{name}: task failed: {}", error.log_message());
                feldera_types::error::log_debug_detail(&error);
                return Err(error);
            }
            Ok((Ok(_), name)) => {
                // Remove name of completed task from list.  We know that the
                // task name has be in there, hence the `unwrap()`.  Even if
                // there are duplicate names, we only remove one of them, so it
                // is safe in that case too.
                names.swap_remove(names.iter().position(|s| s == &name).unwrap());
            }
            Err(RecvTimeoutError::Disconnected) => unreachable!(),
            Err(RecvTimeoutError::Timeout) => (),
        }
        long_operation.check(|duration| {
            warn!(
                "tasks still running after {} seconds: {}",
                duration.as_secs(),
                names.iter().join(", ")
            )
        });
    }

    thread_pool.join();

    Ok(())
}

struct TokenBucket {
    /// Number of tokens currently available in the bucket.
    available_tokens: AtomicU32,

    /// Timestamp when the bucket was last refilled.
    /// Used to calculate how many tokens to add based on elapsed time.
    last_refill_ms: AtomicU64,

    /// Number of consecutive suppressed attempts since last successful consumption
    /// in the current suppression window.
    suppressed_count: AtomicU64,

    /// Timestamp of the first suppressed attempt in the current suppression window.
    /// 0 indicates no suppressions recorded yet.
    first_suppression_ms: AtomicU64,

    /// Timestamp of the last suppressed attempt in the current suppression window.
    /// 0 indicates no suppressions recorded yet.
    last_suppression_ms: AtomicU64,

    /// Maximum tokens the bucket can hold.
    max_tokens: u32,

    /// Milliseconds per token refill (== ceil(window_ms / capacity)).
    token_refill_interval_ms: u64,
}

impl TokenBucket {
    fn new(max_tokens: u32, refill_window: Duration, now: u64) -> Self {
        let refill_window_ms = refill_window.as_millis() as u64;

        // token_refill_interval = ceil(window_duration / max_tokens)
        let token_refill_interval_ms = if max_tokens == 0 {
            // checked_div_ceil isn't available for u64
            // so we check if max_tokens is 0 to avoid
            // panic caused due to div by 0
            1
        } else {
            refill_window_ms.div_ceil(max_tokens as u64)
        };

        Self {
            available_tokens: AtomicU32::new(max_tokens),
            last_refill_ms: AtomicU64::new(now),
            suppressed_count: AtomicU64::new(0),
            first_suppression_ms: AtomicU64::new(0),
            last_suppression_ms: AtomicU64::new(0),
            max_tokens,
            token_refill_interval_ms,
        }
    }

    /// Attempt to consume a token, returning the rate limit result if successful.
    ///
    /// # Thread Safety
    ///
    /// This method is thread-safe and atomic: it uses atomic operations to ensure that
    /// token consumption and suppression counters are updated correctly even when called
    /// concurrently from multiple threads.
    fn try_consume_token(&self) -> Option<RateLimitCheckResult> {
        if self
            .available_tokens
            .try_update(Ordering::AcqRel, Ordering::Relaxed, |old| {
                if old > 0 { Some(old - 1) } else { None }
            })
            .is_ok()
        {
            // If there were suppressed attempts while tokens were exhausted,
            // capture and reset suppression counters and report them upstream.
            let suppressed = self.suppressed_count.swap(0, Ordering::AcqRel);
            let check_result = if suppressed > 0 {
                let first = self.first_suppression_ms.swap(0, Ordering::AcqRel);
                let last = self.last_suppression_ms.swap(0, Ordering::AcqRel);
                RateLimitCheckResult::AllowedAfterSuppression {
                    suppressed,
                    first_suppression: first,
                    last_suppression: last,
                }
            } else {
                RateLimitCheckResult::Allowed
            };
            return Some(check_result);
        }
        None
    }

    /// Try refilling tokens based on elapsed time.
    ///
    /// This method atomically updates `last_refill` and `available` to ensure that
    /// multiple threads do not over-refill tokens. The use of `compare_exchange` on
    /// `last_refill` ensures only one thread performs the refill for a given time window,
    /// while others will observe the updated timestamp and skip redundant refills.
    /// There is a possible race where multiple threads may attempt to refill simultaneously,
    /// but only one will succeed in updating `last_refill`, preventing double-counting tokens.
    fn try_refill_tokens(&self, now_ms: u64) {
        // Load the last refill timestamp. If no time has passed, nothing to do.
        let last = self.last_refill_ms.load(Ordering::Acquire);
        if now_ms <= last {
            return;
        }

        let elapsed = now_ms.saturating_sub(last);

        // Calculate how many tokens to add based on elapsed time and refill interval.
        //
        // NOTE: self.token_refill_interval_ms is guaranteed to be > 0 in constructor.
        // Hence this division is safe.
        let tokens_to_add = elapsed / self.token_refill_interval_ms;

        if tokens_to_add == 0 {
            return;
        }

        // Only one thread should update last_refill_ms for this interval. Use
        // compare_exchange to ensure only one thread performs the refill and
        // the increment of available_tokens.
        if self
            .last_refill_ms
            .compare_exchange(last, now_ms, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            // Safely add tokens but cap to capacity.
            self.available_tokens
                .try_update(Ordering::AcqRel, Ordering::Relaxed, |old| {
                    Some((old.saturating_add(tokens_to_add as u32)).min(self.max_tokens))
                })
                .ok();
        }
    }

    /// Checks if a token can be consumed, refilling if needed.
    ///
    /// Returns:
    /// - `RateLimitCheckResult::Allowed` if a token is available and consumed.
    /// - `RateLimitCheckResult::Suppressed` if no tokens are available; increments suppression counters.
    /// - `RateLimitCheckResult::AllowedAfterSuppression` if a token is consumed after previous suppressions,
    ///   including the count and timing of suppressed attempts.
    ///
    /// Suppression logic: When tokens are exhausted, each failed attempt increments a suppression counter.
    /// Upon the next successful token consumption, the suppression count and timing are reported and reset.
    pub fn check(&self, now_ms: u64) -> RateLimitCheckResult {
        // Fast path: try to consume immediately
        if let Some(result) = self.try_consume_token() {
            return result;
        }

        // Attempt refill if needed
        self.try_refill_tokens(now_ms);

        // Retry consume after potential refill
        if let Some(result) = self.try_consume_token() {
            return result;
        }

        // No tokens - record suppression and reject
        let prev_count = self.suppressed_count.fetch_add(1, Ordering::AcqRel);
        if prev_count == 0 {
            self.first_suppression_ms.store(now_ms, Ordering::Release);
        }
        self.last_suppression_ms.store(now_ms, Ordering::Release);

        RateLimitCheckResult::Suppressed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RateLimitCheckResult {
    Allowed,
    AllowedAfterSuppression {
        suppressed: u64,
        first_suppression: u64, // ms since start
        last_suppression: u64,  // ms since start
    },
    Suppressed,
}

#[derive(Clone)]
/// A rate limiter keyed by `K`.
///
/// Each key is associated with a `TokenBucket`. The limiter tracks a global
/// `start_instant` which is used to convert `Instant` durations into a
/// monotonic millisecond counter used by the buckets.
pub(crate) struct TokenBucketRateLimiter<K: Eq + Hash> {
    /// Map of keys to their corresponding token buckets.
    buckets: Arc<DashMap<K, TokenBucket>>,

    /// Maximum number of tokens per bucket.
    max_tokens: u32,

    /// Window within which a maximum of `max_tokens` events are allowed.
    /// In other words: up to `max_tokens` events are permitted per `refill_window` duration.
    refill_window: Duration,

    /// Start instant for measuring elapsed time.
    start_instant: Instant,
}

impl<K: Eq + Hash> TokenBucketRateLimiter<K> {
    pub fn new(max_tokens: u32, window: Duration) -> Self {
        Self {
            buckets: Arc::new(DashMap::new()),
            max_tokens,
            refill_window: window,
            start_instant: Instant::now(),
        }
    }

    #[inline]
    pub(crate) fn now_ms(&self) -> u64 {
        self.start_instant.elapsed().as_millis() as u64
    }

    pub fn check(&self, key: K) -> RateLimitCheckResult {
        self.check_at(key, self.now_ms())
    }

    /// Like [`Self::check`], at `now_ms` on the clock of [`Self::now_ms`].
    fn check_at(&self, key: K, now_ms: u64) -> RateLimitCheckResult {
        // fast path: get read lock if key already exits
        if let Some(bucket) = self.buckets.get(&key) {
            return bucket.check(now_ms);
        }

        // slower path: create entry of new bucket for key
        let bucket = self
            .buckets
            .entry(key)
            .or_insert_with(|| TokenBucket::new(self.max_tokens, self.refill_window, now_ms));
        bucket.check(now_ms)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use std::{sync::Barrier, thread, time::Duration};

    use crate::util::{
        RateLimitCheckResult::{Allowed, AllowedAfterSuppression, Suppressed},
        TokenBucketRateLimiter, truncate_ellipse_middle,
    };

    #[test]
    fn index_error_keeps_only_the_redacted_record() {
        let redactor = super::SecretRedactor::new();
        redactor.register("${secret:kubernetes:index/key}", "private-index-key");
        let error =
            super::ErrorWithUserData::new("index private-index-key", "private-index-key", None);
        let error = super::redact_non_unique_key_error(error.into(), &redactor);
        let quoted = error.downcast_ref::<super::ErrorWithUserData>().unwrap();
        assert_eq!(quoted.user_data(), "${secret:kubernetes:index/key}");
        assert!(!error.to_string().contains("private-index-key"));

        redactor.register("${secret:kubernetes:index/boundary}", "'boundary-value");
        let error = super::ErrorWithUserData::new("duplicate", "boundary-value", None);
        let error = super::redact_non_unique_key_error(error.into(), &redactor);
        assert!(error.downcast_ref::<super::ErrorWithUserData>().is_none());
        assert!(!error.to_string().contains("boundary-value"));
    }

    // -------- Truncation tests -------- //

    #[test]
    fn truncate_ellipse_middle_keeps_both_ends() {
        let s = format!("head{}tail", "x".repeat(1000));
        let truncated = truncate_ellipse_middle(&s, 100);

        assert!(truncated.starts_with("head"), "{truncated}");
        assert!(truncated.ends_with("tail"), "{truncated}");
        assert!(truncated.contains("bytes elided"), "{truncated}");
        // The retained text is bounded even though the marker adds to it.
        assert!(truncated.len() < 100 + 64, "{}", truncated.len());
    }

    #[test]
    fn truncate_ellipse_middle_leaves_short_strings_alone() {
        assert_eq!(truncate_ellipse_middle("abcdef", 6), "abcdef");
        assert_eq!(truncate_ellipse_middle("abcdef", 7), "abcdef");
        assert!(!truncate_ellipse_middle("abcdef", 6).contains("elided"));
    }

    // Cutting in the middle of a multi-byte char would panic on a slice.
    #[test]
    fn truncate_ellipse_middle_respects_char_boundaries() {
        let s = "日".repeat(100);
        for len in 0..32 {
            let truncated = truncate_ellipse_middle(&s, len);
            assert!(truncated.contains("bytes elided"), "len={len}");
        }
    }

    // The elided-byte count must add up: head + elided + tail == original.
    #[test]
    fn truncate_ellipse_middle_reports_the_elided_byte_count() {
        let s = "abcdefghijklmnopqrstuvwxyz".repeat(10);
        let truncated = truncate_ellipse_middle(&s, 40);

        let elided: usize = truncated
            .split("... [")
            .nth(1)
            .and_then(|s| s.split(" bytes elided] ...").next())
            .expect("elision marker")
            .parse()
            .expect("elided byte count");
        let retained =
            truncated.len() - "\n... [ bytes elided] ...\n".len() - elided.to_string().len();
        assert_eq!(retained + elided, s.len());
    }

    // -------- Rate limiter tests -------- //

    /// A bucket allows `max_tokens` checks, and suppresses the next one. Each key has its own
    /// bucket.
    #[test]
    fn a_key_uses_up_its_own_tokens() {
        let limiter = TokenBucketRateLimiter::new(3, Duration::from_millis(300));
        for key in ["alice", "bob"] {
            let checks = [(); 4].map(|()| limiter.check_at(key, 0));
            assert_eq!(checks, [Allowed, Allowed, Allowed, Suppressed], "{key}");
        }
    }

    /// Each `window / max_tokens` gives one token back, and the check that takes it reports the
    /// suppressed checks before it.
    #[test]
    fn a_refill_reports_the_suppressed_checks() {
        let limiter = TokenBucketRateLimiter::new(2, Duration::from_millis(200));
        let check_at = |now_ms| limiter.check_at("user", now_ms);
        assert_eq!([0, 0].map(check_at), [Allowed, Allowed]);
        assert_eq!([10, 60, 99].map(check_at), [(); 3].map(|()| Suppressed));
        assert_eq!(
            check_at(100),
            AllowedAfterSuppression {
                suppressed: 3,
                first_suppression: 10,
                last_suppression: 99,
            }
        );
        assert_eq!(check_at(100), Suppressed);
    }

    /// A long pause fills the bucket, but not beyond `max_tokens`.
    #[test]
    fn a_long_pause_refills_all_tokens() {
        let limiter = TokenBucketRateLimiter::new(2, Duration::from_millis(200));
        let check_at = |now_ms| limiter.check_at("user", now_ms);
        assert_eq!([0, 0].map(check_at), [Allowed, Allowed]);
        assert_eq!(
            [1000, 1000, 1000].map(check_at),
            [Allowed, Allowed, Suppressed]
        );
    }

    /// Threads that check one key together share its tokens, and none of their suppressed checks
    /// is lost.
    #[test]
    fn concurrent_checks_share_the_tokens() {
        const THREADS: usize = 10;
        let limiter = TokenBucketRateLimiter::new(5, Duration::from_millis(500));
        let barrier = Barrier::new(THREADS);
        let checks: Vec<_> = thread::scope(|scope| {
            let threads = [(); THREADS].map(|()| {
                scope.spawn(|| {
                    barrier.wait();
                    limiter.check_at("shared", 7)
                })
            });
            threads.map(|thread| thread.join().unwrap()).into()
        });
        let count = |result| checks.iter().filter(|check| **check == result).count();
        assert_eq!((count(Allowed), count(Suppressed)), (5, 5));

        assert_eq!(
            limiter.check_at("shared", 107),
            AllowedAfterSuppression {
                suppressed: 5,
                first_suppression: 7,
                last_suppression: 7,
            }
        );
    }

    /// Threads that make the buckets of different keys at the same time do not disturb each
    /// other.
    #[test]
    fn concurrent_checks_of_independent_keys() {
        let limiter = TokenBucketRateLimiter::new(1, Duration::from_millis(300));
        let checks = thread::scope(|scope| {
            ["alice", "bob", "carol", "dave"]
                .map(|key| {
                    scope.spawn({
                        let limiter = &limiter;
                        move || limiter.check_at(key, 0)
                    })
                })
                .map(|thread| thread.join().unwrap())
        });
        assert_eq!(checks, [(); 4].map(|()| Allowed));
    }
}
