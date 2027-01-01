//! The summary of a panic: its message without the values of the data.
//!
//! A SQL runtime error is a panic. Some of these errors quote the value that
//! caused the panic, for example `Cannot convert 'abc' to INTEGER`. A log of
//! the pipeline must not hold that value, but the error of the pipeline and
//! the tests need the full message. So the payload of the panic is the full
//! message, as before. The code that panics also stores a summary, and the
//! panic hooks read it:
//!
//! ```text
//! sqllib      panic_with_summary(message, summary)
//!               stores (message, summary) for this thread, then executes
//!               panic!("{message}")
//! panic hook  summary_of(payload)
//!               the summary, if the payload is the stored message
//! ```
//!
//! The summary lives only while the panic runs: the unwind clears it, after
//! the hooks ran. So a pooled thread does not keep the value, and a later
//! panic with the same text gets no summary. A caller that catches the panic
//! and needs the summary uses [`catch_with_summary`]. With `panic = "abort"`
//! the process ends after the hooks.

use std::any::Any;
use std::cell::RefCell;
use std::panic::{UnwindSafe, catch_unwind};

thread_local! {
    static SUMMARY: RefCell<Option<(String, String)>> = const { RefCell::new(None) };
    /// `Some` while [`catch_with_summary`] runs: the unwind puts the summary here.
    static CAUGHT: RefCell<Option<Option<String>>> = const { RefCell::new(None) };
}

/// Clears the stored summary when the panic unwinds through
/// [`panic_with_summary`], which is after the panic hooks ran.
struct ClearOnUnwind;

impl Drop for ClearOnUnwind {
    fn drop(&mut self) {
        let taken = SUMMARY
            .try_with(|slot| slot.try_borrow_mut().ok().and_then(|mut slot| slot.take()))
            .ok()
            .flatten();
        let _ = CAUGHT.try_with(|caught| {
            if let Ok(mut caught) = caught.try_borrow_mut()
                && let Some(caught) = caught.as_mut()
            {
                *caught = taken.map(|(_, summary)| summary);
            }
        });
    }
}

/// Panics with `message`, as `panic!("{message}")` does, and stores `summary`
/// for [`summary_of`] until the unwind. `summary` must not hold any value of
/// the data.
#[track_caller]
pub fn panic_with_summary(message: String, summary: String) -> ! {
    let stored = (message.clone(), summary);
    // A thread that is being destroyed has no slot: the panic has no summary.
    let _ = SUMMARY.try_with(|slot| {
        if let Ok(mut slot) = slot.try_borrow_mut() {
            *slot = Some(stored);
        }
    });
    let _clear = ClearOnUnwind;
    panic!("{message}")
}

/// The summary of the panic whose message is `message`, for a panic hook: the
/// summary exists only while the hooks of that panic run. This function
/// leaves the summary in place, so each hook can read it.
pub fn summary_of(message: &str) -> Option<String> {
    SUMMARY
        .try_with(|slot| {
            let slot = slot.try_borrow().ok()?;
            let (stored, summary) = slot.as_ref()?;
            (stored == message).then(|| summary.clone())
        })
        .ok()
        .flatten()
}

/// Runs `f` as [`catch_unwind`] does. On a panic, also gives the summary of
/// that panic, if the code that panicked gave one.
#[allow(clippy::type_complexity)]
pub fn catch_with_summary<R>(
    f: impl FnOnce() -> R + UnwindSafe,
) -> Result<R, (Box<dyn Any + Send>, Option<String>)> {
    let outer = CAUGHT.with(|caught| caught.borrow_mut().replace(None));
    let result = catch_unwind(f);
    let summary = CAUGHT.with(|caught| std::mem::replace(&mut *caught.borrow_mut(), outer));
    result.map_err(|payload| (payload, summary.flatten()))
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use super::{catch_with_summary, panic_with_summary, summary_of};
    use std::panic::catch_unwind;

    /// The payload of the panic is the message, and the caller gets the
    /// summary of that panic.
    #[test]
    fn a_panic_keeps_its_message_and_gives_its_summary() {
        let (payload, summary) = catch_with_summary(|| {
            panic_with_summary(
                "Cannot convert 'abc' to INTEGER".to_string(),
                "Cannot convert [value withheld] to INTEGER".to_string(),
            )
        })
        .unwrap_err();
        let message = payload.downcast_ref::<String>().unwrap();
        assert_eq!(message, "Cannot convert 'abc' to INTEGER");
        assert_eq!(
            summary.as_deref(),
            Some("Cannot convert [value withheld] to INTEGER")
        );
    }

    /// After the unwind, the thread keeps neither the message nor the summary,
    /// so a later panic with the same text gets no summary.
    #[test]
    fn the_unwind_clears_the_summary() {
        let message = "Cannot convert 'abc-2136' to INTEGER";
        let _ = catch_unwind(|| panic_with_summary(message.to_string(), "s".to_string()));
        assert_eq!(summary_of(message), None);
        let (_, summary) = catch_with_summary(|| panic!("{message}")).unwrap_err();
        assert_eq!(summary, None);
    }

    /// A panic without a summary gives none, and `catch_with_summary` gives
    /// the result of `f` when it does not panic.
    #[test]
    fn a_plain_panic_has_no_summary() {
        let (_, summary) = catch_with_summary(|| panic!("index out of bounds")).unwrap_err();
        assert_eq!(summary, None);
        assert_eq!(catch_with_summary(|| 42).ok(), Some(42));
    }
}
