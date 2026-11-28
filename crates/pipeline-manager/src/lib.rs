use rustls::crypto::CryptoProvider;
use std::collections::HashSet;
use std::sync::OnceLock;
use tracing::{debug, warn};

mod auth;

pub mod all_in_one;
pub mod api;
pub mod cluster_monitor;
pub mod common_error;
pub mod compiler;
pub mod config;
pub mod db;
pub mod diagnostic_redaction;
pub mod error;
pub mod events_cleaner;
pub mod license;
pub mod logging;
pub mod oidc;
pub mod pipeline_env;
pub mod runner;
#[cfg(test)]
mod test_alloc;

/// Edition reported by `/config` and the startup banner.
pub fn edition() -> &'static str {
    if cfg!(feature = "feldera-enterprise-dev") {
        "EnterpriseDev"
    } else if cfg!(feature = "feldera-enterprise") {
        "Enterprise"
    } else {
        "Open source"
    }
}

/// Feature gate for new/unstable features that aren't rolled out or will change
/// substantially in the future.
static UNSTABLE_FEATURES: OnceLock<HashSet<&'static str>> = OnceLock::new();

/// Initialization function to set the platform's unstable feature gate.
pub fn platform_enable_unstable(requested_features: &str) {
    let all_features: HashSet<&'static str> = HashSet::from_iter(vec![
        "compiler_selection",
        "runtime_version",
        "testing",
        "rust_compiler_full_cleanup",
        "sql_shadow_compiler",
    ]);
    let mut enabled = HashSet::new();
    for requested_feature in requested_features.split(',') {
        if let Some(supported_feature) = all_features.get(requested_feature) {
            enabled.insert(*supported_feature);
        } else {
            warn!(
                "Requested unstable feature '{requested_feature}' is not supported by the platform."
            );
        }
    }
    UNSTABLE_FEATURES
        .set(enabled)
        .expect("UNSTABLE_FEATURES already initialized");
}

pub fn unstable_features() -> Option<&'static HashSet<&'static str>> {
    UNSTABLE_FEATURES.get()
}

/// Enables the unstable features the test suite depends on. `UNSTABLE_FEATURES` is a
/// process-wide `OnceLock`, so every test that needs a gate must request the same set:
/// whichever test runs first then enables it for the whole binary, whatever the order.
///
/// The set is installed with a discarded `set`, not a check-then-act: cargo runs tests on
/// parallel threads, so two callers can both observe an empty lock and the loser of the
/// race would panic on the second `set`.
#[cfg(test)]
pub(crate) fn enable_test_unstable_features() {
    let _ = UNSTABLE_FEATURES.set(HashSet::from_iter([
        "compiler_selection",
        "runtime_version",
        "testing",
        "sql_shadow_compiler",
    ]));
}

/// Runs one test of this binary in a new process, where process-wide state starts unset.
/// The child must run exactly one test: after a rename, `--exact` matches none and still succeeds.
#[cfg(test)]
pub(crate) fn run_test_in_new_process<K, V>(test_path: &str, env: impl IntoIterator<Item = (K, V)>)
where
    K: AsRef<std::ffi::OsStr>,
    V: AsRef<std::ffi::OsStr>,
{
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_path])
        .envs(env)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("test result: ok. 1 passed"),
        "{test_path} in a new process:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// To query whether the platform enabled a certain unstable feature.
pub fn has_unstable_feature(feature: &str) -> bool {
    UNSTABLE_FEATURES
        .get()
        .map(|features| features.contains(feature))
        .unwrap_or(false)
}

/// Some dependencies of this crate use the `rustls` library. This library has two features
/// `ring` and `aws-lc-rs`. When both are enabled, the library requires a process-wide default
/// crypto provider to be configured. While no single dependency enables both these features,
/// Rust's feature unification may end up enabling both of them, depending on the exact rustls
/// dependency versions in use.
///
/// Bottom line: this function must be called in the `main` function in this crate, as well as
/// in all tests that exercise libraries that use `rustls` internally.
pub fn ensure_default_crypto_provider() {
    let _ = CryptoProvider::install_default(rustls::crypto::aws_lc_rs::default_provider());
}

/// Try to increase the file descriptor limit to avoid surprises when starting the manager on
/// many cores.
pub fn init_fd_limit() {
    match fdlimit::raise_fd_limit() {
        Ok(_) => {}
        Err(e) => {
            debug!("Failed to raise fd limit: {}", e);
        }
    }
}

/// Check if a pipeline compiled for the specificed `runtime_version` is compatible with the current `platform_version`.
// TODO: this is a placeholder implementation for now.
// TODO: do we need `platform_version` here at all? This can be implicitly the current running platform version.
pub fn is_supported_runtime(_platform_version: &str, _runtime_version: &str) -> bool {
    true
}
