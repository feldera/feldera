//! Optional timings for compiler stages and optimizer passes.
use serde::Serialize;
use std::{
    cell::Cell,
    collections::BTreeMap,
    fs, io,
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
    time::{Duration, Instant},
};

static ENABLED: AtomicBool = AtomicBool::new(false);
static SPANS: Mutex<BTreeMap<&'static str, Entry>> = Mutex::new(BTreeMap::new());

#[derive(Default, Serialize)]
struct Entry {
    count: u64,
    total_ns: u128,
}

pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

#[must_use]
pub struct Span {
    label: &'static str,
    start: Instant,
    pass: Option<&'static str>,
    count: u64,
}

#[inline]
pub fn span(label: &'static str) -> Option<Span> {
    ENABLED.load(Ordering::Relaxed).then(|| Span {
        label,
        start: Instant::now(),
        pass: None,
        count: 1,
    })
}

thread_local! {
    static REBUILD_LABEL: Cell<&'static str> = const { Cell::new("rebuild.unattributed") };
}

pub fn in_pass<T>(label: &'static str, rebuild: &'static str, run: impl FnOnce() -> T) -> T {
    let Some(_span) = span(label) else {
        return run();
    };
    struct Restore(&'static str);
    impl Drop for Restore {
        fn drop(&mut self) {
            REBUILD_LABEL.set(self.0);
        }
    }
    let _restore = Restore(REBUILD_LABEL.replace(rebuild));
    run()
}

pub(crate) fn rebuild_span(count_call: bool) -> Option<Span> {
    let mut span = span("rebuild.total")?;
    span.pass = Some(REBUILD_LABEL.get());
    span.count = u64::from(count_call);
    Some(span)
}

impl Drop for Span {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_nanos();
        let mut spans = SPANS.lock().unwrap();
        for label in [Some(self.label), self.pass].into_iter().flatten() {
            let entry = spans.entry(label).or_default();
            entry.count += self.count;
            entry.total_ns += elapsed;
        }
    }
}

pub fn write(path: &Path, wall: Duration) -> io::Result<()> {
    #[derive(Serialize)]
    struct Report<'a> {
        wall_ns: u128,
        spans: &'a BTreeMap<&'static str, Entry>,
    }
    let mut bytes = serde_json::to_vec_pretty(&Report {
        wall_ns: wall.as_nanos(),
        spans: &SPANS.lock().unwrap(),
    })?;
    bytes.push(b'\n');
    fs::write(path, bytes)
}
