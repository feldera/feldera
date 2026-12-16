//! Captures what a test logs with `tracing`, to check which level holds what.

use std::sync::{Arc, LazyLock, Mutex};
use tracing::Level;
use tracing::subscriber::DefaultGuard;

/// The log lines of this thread, at `debug` and above, until it drops.
pub(crate) struct Capture {
    log: Log,
    _guard: DefaultGuard,
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for Log {
    type Writer = Self;
    fn make_writer(&self) -> Self {
        self.clone()
    }
}

impl Capture {
    pub(crate) fn start() -> Self {
        let log = Log::default();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_max_level(Level::DEBUG)
            .with_writer(log.clone())
            .finish();
        // `tracing` keeps a global maximum level and a cache of which events each subscriber
        // wants. Tests on other threads update both and can leave `debug` off. A subscriber
        // that wants `debug` and lives for the whole test binary, and a cache rebuild,
        // keep the `debug` events of this capture.
        static KEEP: LazyLock<tracing::Dispatch> = LazyLock::new(|| {
            tracing::Dispatch::new(
                tracing_subscriber::fmt()
                    .with_max_level(Level::DEBUG)
                    .with_writer(std::io::sink)
                    .finish(),
            )
        });
        LazyLock::force(&KEEP);
        let guard = tracing::subscriber::set_default(subscriber);
        tracing::callsite::rebuild_interest_cache();
        Self { log, _guard: guard }
    }

    fn lines(&self, debug: bool) -> String {
        String::from_utf8(self.log.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|line| line.trim_start().starts_with("DEBUG") == debug)
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The lines at `info`, `warn` and `error`.
    pub(crate) fn info_and_above(&self) -> String {
        self.lines(false)
    }

    /// The lines at `debug`.
    pub(crate) fn debug(&self) -> String {
        self.lines(true)
    }
}
