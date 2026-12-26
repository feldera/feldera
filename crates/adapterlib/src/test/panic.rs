//! Test switch that makes a connector operation panic.

use std::{collections::BTreeMap, sync::Mutex};

/// A connector operation that a test can make panic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum PanicSite {
    /// A table read.
    Read,
    /// The parse of one record batch.
    Parse,
}

/// For each operation and table, the number of calls left before a panic.
static PANIC_AFTER: Mutex<BTreeMap<(PanicSite, String), usize>> = Mutex::new(BTreeMap::new());

/// Makes `site` on `table` panic after `count` calls.
pub fn panic_after(site: PanicSite, table: &str, count: usize) {
    PANIC_AFTER
        .lock()
        .unwrap()
        .insert((site, table.to_string()), count);
}

/// Undoes [`panic_after`].
pub fn clear_panic(site: PanicSite, table: &str) {
    PANIC_AFTER
        .lock()
        .unwrap()
        .remove(&(site, table.to_string()));
}

/// Panics if a test asked for it.
pub fn maybe_panic(site: PanicSite, table: &str) {
    // Release the lock first, so that the panic does not poison it.
    let due = PANIC_AFTER
        .lock()
        .unwrap()
        .get_mut(&(site, table.to_string()))
        .is_some_and(|left| match left.checked_sub(1) {
            Some(fewer) => {
                *left = fewer;
                false
            }
            None => true,
        });
    if due {
        panic!("a test made this {site:?} operation panic");
    }
}
