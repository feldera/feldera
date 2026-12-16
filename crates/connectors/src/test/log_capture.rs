//! Captures what a test logs with `tracing`, to check which level holds what.

use std::sync::{Arc, LazyLock, Mutex};
use tracing::Level;
use tracing::subscriber::DefaultGuard;

/// The log lines, one per event, without the time and the target.
#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<Vec<u8>>>);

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

impl Log {
    /// Captures the events of this thread, at `debug` and above, until the guard drops.
    pub(crate) fn set_default(&self) -> DefaultGuard {
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .with_max_level(Level::DEBUG)
            .with_writer(self.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        keep_debug_enabled();
        guard
    }

    fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    /// The lines at `info`, `warn` and `error`.
    pub(crate) fn info_and_above(&self) -> String {
        self.text()
            .lines()
            .filter(|line| !line.trim_start().starts_with("DEBUG"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The lines at `debug`.
    pub(crate) fn debug(&self) -> String {
        self.text()
            .lines()
            .filter(|line| line.trim_start().starts_with("DEBUG"))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// Call after the capture subscriber is set. `tracing` keeps a global maximum level and a
/// cache of which events each subscriber wants. Tests on other threads update both and can
/// leave `debug` off, so a capture loses its `debug` events. A subscriber that wants `debug`
/// and lives for the whole test binary, and a cache rebuild, prevent that.
fn keep_debug_enabled() {
    static KEEP: LazyLock<tracing::Dispatch> = LazyLock::new(|| {
        tracing::Dispatch::new(
            tracing_subscriber::fmt()
                .with_max_level(Level::DEBUG)
                .with_writer(std::io::sink)
                .finish(),
        )
    });
    LazyLock::force(&KEEP);
    tracing::callsite::rebuild_interest_cache();
}
