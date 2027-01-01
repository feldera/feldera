//! Global allocator of the unit tests that records the peak of live heap bytes of each thread, so
//! that a test can check an upper bound on the memory that a request uses.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use tokio::runtime::{Handle, RuntimeFlavor};

struct PeakAlloc;

thread_local! {
    /// The bytes that this thread allocated, less the bytes that it freed. Negative if it frees
    /// the blocks of other threads.
    static LIVE: Cell<isize> = const { Cell::new(0) };
    /// The largest value of `LIVE` since the last call of `peak_growth`.
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

// SAFETY: each method forwards to `System` with the same arguments, and only updates counters of
// the thread, which neither allocate nor have a destructor.
unsafe impl GlobalAlloc for PeakAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract for `layout`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller upholds the `GlobalAlloc::alloc_zeroed` contract for `layout`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            add(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller passes a block that this allocator, and so `System`, returned.
        unsafe { System.dealloc(ptr, layout) };
        subtract(layout.size());
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller upholds the `GlobalAlloc::realloc` contract, and `ptr` came
        // from `System`.
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            subtract(layout.size());
            add(new_size);
        }
        new_ptr
    }
}

// The size of a block is at most `isize::MAX`, so the casts keep the value.
fn add(size: usize) {
    let live = LIVE.get() + size as isize;
    LIVE.set(live);
    PEAK.set(PEAK.get().max(live));
}

fn subtract(size: usize) {
    LIVE.set(LIVE.get() - size as isize);
}

#[global_allocator]
static GLOBAL: PeakAlloc = PeakAlloc;

/// Runs `f` and returns its output with the largest growth of live heap bytes during the call.
///
/// Counts this thread only, so that tests that run in parallel do not move the count. Panics in a
/// multi-threaded runtime, where other threads can run a part of `f`.
pub(crate) async fn peak_growth<T>(f: impl Future<Output = T>) -> (T, usize) {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::CurrentThread
    );
    let base = LIVE.get();
    PEAK.set(base);
    let out = f.await;
    (out, (PEAK.get() - base) as usize)
}
