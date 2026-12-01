//! Map read-only batches on scoped threads and return them in input order.

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

pub(crate) fn threads() -> usize {
    std::env::var("SQL2DBSP_THREADS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| thread::available_parallelism().map_or(1, usize::from))
}

pub(crate) fn map_batches<S, T: Send>(
    len: usize,
    batch_size: usize,
    threads: usize,
    scratch: impl Fn() -> S + Sync,
    map: impl Fn(&mut S, Range<usize>) -> T + Sync,
) -> Vec<T> {
    let count = len.div_ceil(batch_size);
    let batch = |i: usize| {
        let start = i * batch_size;
        start..start + (len - start).min(batch_size)
    };
    let workers = threads.min(count);
    if workers <= 1 {
        let mut state = scratch();
        return (0..count).map(|i| map(&mut state, batch(i))).collect();
    }

    let next = AtomicUsize::new(0);
    let run = || {
        let mut state = scratch();
        let mut results = Vec::new();
        loop {
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i >= count {
                break;
            }
            results.push((i, map(&mut state, batch(i))));
        }
        results
    };

    thread::scope(|scope| {
        let handles: Vec<_> = (1..workers).map(|_| scope.spawn(run)).collect();
        let mut ordered: Vec<_> = (0..count).map(|_| None).collect();
        let mut save = |results: Vec<(usize, T)>| {
            for (i, result) in results {
                ordered[i] = Some(result);
            }
        };
        save(run());
        for handle in handles {
            save(
                handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
            );
        }
        ordered.into_iter().map(Option::unwrap).collect()
    })
}
