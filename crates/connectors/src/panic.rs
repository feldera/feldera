use feldera_types::constants::USER_DATA_LOG_TARGET;
use feldera_types::error::{PANIC_MESSAGE_WITHHELD, debug_detail_of_panic};
use std::{
    backtrace::{Backtrace, BacktraceStatus},
    io::Write,
    panic::{PanicHookInfo, set_hook},
    sync::{
        Once,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

/// Number of times the process has panicked.
pub static N_PANICS: AtomicU64 = AtomicU64::new(0);

/// Whether the log of the pipeline is at the `debug` level, where the hook
/// also prints the start of the panic message.
static MESSAGE_AT_DEBUG: AtomicBool = AtomicBool::new(false);

/// Tells the hook whether the log is at the `debug` level. Call it after the
/// logger is set: the hook itself must not ask the logger.
pub fn note_log_level() {
    MESSAGE_AT_DEBUG.store(tracing::enabled!(tracing::Level::DEBUG), Ordering::Relaxed);
}

/// Installs the panic hook of the pipeline process. Call it before the
/// circuit runtime starts: the runtime installs a hook of its own that calls
/// this one, and this one calls no earlier hook.
pub fn enable_counting_panics() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        set_hook(Box::new(move |info| {
            N_PANICS.fetch_add(1, Ordering::Relaxed);
            // A panic message can quote a value of a record: a SQL runtime
            // error is a panic with the value that it refused. So the hook
            // prints where the panic occurred, and the start of the message
            // only when the log is at the `debug` level. The error of the
            // pipeline has the message of a panic of a circuit worker. A
            // panic of another thread has its message nowhere else.
            //
            // The hook does not use the logger, and does not wait for the
            // secret registry: the thread that panics can hold their locks. A
            // failed write must not panic again.
            write_to_stderr(&format!("{}\n{}\n", panic_location(info), backtrace_note()));
        }));
    });
}

/// Writes `text` to the standard error without the lock of
/// [`std::io::Stderr`]: another thread can hold that lock while it waits for
/// the thread that panics. On Unix, the write goes to a duplicate of the file
/// descriptor; elsewhere, through [`std::io::Stderr`].
fn write_to_stderr(text: &str) {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        if let Ok(fd) = std::io::stderr().as_fd().try_clone_to_owned() {
            let _ = std::fs::File::from(fd).write_all(text.as_bytes());
            return;
        }
    }
    let _ = std::io::stderr().write_all(text.as_bytes());
}

/// The first lines that the default hook prints. In the place of the panic
/// message: its start at the `debug` level, else a note.
fn panic_location(info: &PanicHookInfo<'_>) -> String {
    let location = info
        .location()
        .map(|l| format!(" at {}:{}:{}", l.file(), l.line(), l.column()))
        .unwrap_or_default();
    let thread = std::thread::current();
    let payload = info.payload();
    let message = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    let message = match message {
        Some(message) if MESSAGE_AT_DEBUG.load(Ordering::Relaxed) => {
            format!(
                "{USER_DATA_LOG_TARGET}: panic message (debug level): {}",
                debug_detail_of_panic(message)
            )
        }
        _ => format!("({PANIC_MESSAGE_WITHHELD})"),
    };
    format!(
        "thread '{}' panicked{location}:\n{message}",
        thread.name().unwrap_or("<unnamed>")
    )
}

/// What follows the message: the backtrace when `RUST_BACKTRACE` asks for one,
/// else the note that says how to get it.
fn backtrace_note() -> String {
    let backtrace = Backtrace::capture();
    match backtrace.status() {
        BacktraceStatus::Captured => captured_backtrace(&backtrace),
        _ => "note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace"
            .to_string(),
    }
}

/// The frames of `backtrace` with their addresses, and the address where the
/// executable is loaded. `addr2line` can resolve a frame from the log with the
/// difference of the two. The frames hold no payload, so they are safe to print.
fn captured_backtrace(backtrace: &Backtrace) -> String {
    // Only the alternate form has the addresses.
    let frames = format!("stack backtrace:\n{backtrace:#}");
    match load_address() {
        Some(address) => format!(
            "{}\nnote: the executable is loaded at {address:#x}, subtract it from an address for addr2line",
            frames.trim_end()
        ),
        None => frames,
    }
}

/// What the loader added to the addresses in the file of the executable. It
/// differs in each process.
#[cfg(target_os = "linux")]
fn load_address() -> Option<usize> {
    use libc::{c_int, c_void, dl_iterate_phdr, dl_phdr_info, size_t};

    /// Stores the address of the first object, which is the executable, and
    /// ends the iteration.
    unsafe extern "C" fn store_first(
        object: *mut dl_phdr_info,
        _object_size: size_t,
        address: *mut c_void,
    ) -> c_int {
        // SAFETY: `dl_iterate_phdr` passes a valid `object`, and `address` is
        // the `Option<usize>` below, which nothing else uses during the call.
        unsafe { *address.cast::<Option<usize>>() = Some((*object).dlpi_addr as usize) };
        1
    }

    let mut address: Option<usize> = None;
    // SAFETY: `store_first` has the signature that `dl_iterate_phdr` expects,
    // does not unwind, and gets a pointer that is valid during the call.
    unsafe { dl_iterate_phdr(Some(store_first), (&raw mut address).cast()) };
    address
}

#[cfg(not(target_os = "linux"))]
fn load_address() -> Option<usize> {
    None
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use crate::panic::{N_PANICS, backtrace_note, enable_counting_panics, note_log_level};
    use feldera_types::secret_redaction::secret_redactor;

    /// A test that installs the hook runs in a process of its own, apart
    /// from the hooks of the test harness and of proptest.
    fn child_output(test_name: &str) -> Option<std::process::Output> {
        const CHILD: &str = "FELDERA_TEST_PANIC_CHILD";
        if std::env::var(CHILD).as_deref() == Ok(test_name) {
            return None;
        }
        Some(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", test_name, "--nocapture"])
                .env(CHILD, test_name)
                .env("RUST_BACKTRACE", "0")
                .env("RUST_LIB_BACKTRACE", "0")
                .output()
                .unwrap(),
        )
    }

    /// The hook keeps what the default hook prints after the message: the
    /// backtrace, or the note on how to enable it.
    #[test]
    fn the_hook_keeps_the_backtrace_or_its_note() {
        let note = backtrace_note();
        assert!(
            note.starts_with("stack backtrace:\n") || note.contains("RUST_BACKTRACE=1"),
            "{note}"
        );
    }

    /// The log of a panic is enough to resolve its frames: each has an address,
    /// and the load address is where the executable is mapped.
    #[test]
    #[cfg(target_os = "linux")]
    fn a_backtrace_has_the_addresses_of_its_frames_and_of_the_executable() {
        let log = super::captured_backtrace(&std::backtrace::Backtrace::force_capture());
        let first_frame = log.lines().find(|line| line.starts_with("   0: ")).unwrap();
        let address = first_frame.split_whitespace().nth(1).unwrap();
        assert!(address.starts_with("0x"), "{log}");

        let executable = std::env::current_exe().unwrap();
        let mappings = std::fs::read_to_string("/proc/self/maps").unwrap();
        let first_mapping = mappings
            .lines()
            .find(|mapping| mapping.ends_with(executable.to_str().unwrap()))
            .unwrap();
        let (start, _) = first_mapping.split_once('-').unwrap();
        assert!(log.contains(&format!("loaded at 0x{start},")), "{log}");
    }

    /// The hook does not wait for the lock of the standard error: here the
    /// test thread holds it while another thread panics and is joined.
    #[test]
    fn the_hook_does_not_wait_for_the_stderr_lock() {
        const TEST: &str = "panic::tests::the_hook_does_not_wait_for_the_stderr_lock";
        if let Some(output) = child_output(TEST) {
            assert!(output.status.success(), "{output:?}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(stderr.contains("panicked at "), "{stderr}");
            return;
        }
        enable_counting_panics();
        let (done, finished) = std::sync::mpsc::channel();
        let lock = std::io::stderr().lock();
        std::thread::spawn(move || {
            let _ = std::thread::spawn(|| panic!("worker")).join();
            done.send(()).unwrap();
        });
        let joined = finished.recv_timeout(std::time::Duration::from_secs(20));
        drop(lock);
        assert!(joined.is_ok(), "the panic hook waited for the stderr lock");
    }

    /// A panic message can quote a value of a record, and a resolved secret.
    /// The hook prints where the panic occurred, and not the message.
    #[test]
    fn counting_hook_prints_the_location_and_not_the_message() {
        const TEST: &str = "panic::tests::counting_hook_prints_the_location_and_not_the_message";
        if let Some(output) = child_output(TEST) {
            assert!(output.status.success(), "{output:?}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(stderr.matches("panicked at ").count(), 2, "{stderr}");
            assert!(stderr.contains("panic.rs:"), "{stderr}");
            assert!(stderr.contains("only at the debug level"), "{stderr}");
            assert!(!stderr.contains("record-value-2136"), "{stderr}");
            assert!(!stderr.contains("hook-secret-value-2136"), "{stderr}");
            assert!(stderr.contains("RUST_BACKTRACE=1"), "{stderr}");
            return;
        }
        enable_counting_panics();
        let before = N_PANICS.load(Ordering::Relaxed);
        secret_redactor().register("${secret:kubernetes:panic/key}", "hook-secret-value-2136");
        let result = std::panic::catch_unwind(|| {
            panic!("cannot cast 'record-value-2136' with hook-secret-value-2136")
        });
        assert!(result.is_err());
        // A payload that is no text has the same lines.
        let result = std::panic::catch_unwind(|| std::panic::panic_any(2136_u32));
        assert!(result.is_err());
        assert_eq!(N_PANICS.load(Ordering::Relaxed), before + 2);
    }

    /// A panic of a thread that is not a circuit worker has its message
    /// nowhere else. At the `debug` level, the hook prints the start of the
    /// message, without the secrets.
    #[test]
    fn the_hook_prints_the_start_of_the_message_at_debug() {
        const TEST: &str = "panic::tests::the_hook_prints_the_start_of_the_message_at_debug";
        if let Some(output) = child_output(TEST) {
            assert!(output.status.success(), "{output:?}");
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(stderr.contains("panicked at "), "{stderr}");
            assert!(stderr.contains("head-2136"), "{stderr}");
            let message = stderr
                .lines()
                .find(|line| line.contains("head-2136"))
                .unwrap();
            assert!(message.starts_with(super::USER_DATA_LOG_TARGET), "{stderr}");
            assert!(
                message.contains(r"head-2136\n\r\\ ${secret:kubernetes:panic/key}"),
                "{stderr}"
            );
            assert!(!stderr.contains("hook-secret-value-2136"), "{stderr}");
            assert!(!stderr.contains("tail-2136"), "{stderr}");
            assert!(!stderr.contains("only at the debug level"), "{stderr}");
            return;
        }
        enable_counting_panics();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(std::io::sink)
            .init();
        note_log_level();
        secret_redactor().register("${secret:kubernetes:panic/key}", "hook-secret-value-2136");
        let message = format!(
            "head-2136\n\r\\ hook-secret-value-2136 {} tail-2136",
            "x".repeat(600)
        );
        let result = std::thread::spawn(move || panic!("{message}")).join();
        assert!(result.is_err());
    }
}
