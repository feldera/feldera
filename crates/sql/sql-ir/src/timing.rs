//! Optional timings for compiler stages and optimizer passes.
use serde::Serialize;
use std::{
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
}

#[inline]
pub fn span(label: &'static str) -> Option<Span> {
    ENABLED.load(Ordering::Relaxed).then(|| Span {
        label,
        start: Instant::now(),
    })
}

impl Drop for Span {
    fn drop(&mut self) {
        let elapsed = self.start.elapsed().as_nanos();
        let mut spans = SPANS.lock().unwrap();
        let entry = spans.entry(self.label).or_default();
        entry.count += 1;
        entry.total_ns += elapsed;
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
