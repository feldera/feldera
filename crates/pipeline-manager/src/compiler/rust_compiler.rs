use super::prebuilt::GeneratedCrateNames;
use super::rustc_diagnostics::parse_cargo_json_messages;
use crate::compiler::gen2_udf_compiler::{
    cleanup_gen2_udf_compilation, perform_gen2_udf_compilation,
};
use crate::compiler::util::{
    CleanupDecision, DirectoryContent, DiskSpace, ProcessGroupTerminator, UtilError,
    checksum_buffer, checksum_encoded_dir_contents, checksum_file, cleanup_specific_directories,
    cleanup_specific_files, copy_file, copy_file_if_checksum_differs, crate_name_pipeline_globals,
    crate_name_pipeline_main, create_dir_if_not_exists, create_new_file, decode_string_as_dir,
    pipeline_binary_filename, program_info_filename, read_file_content, recreate_dir,
    recreate_file_with_content, sha256, truncate_sha256_checksum, write_file,
};
use crate::config::{CommonConfig, CompilerConfig};
use crate::db::error::DBError;
use crate::db::storage::Storage;
use crate::db::storage_postgres::StoragePostgres;
use crate::db::types::pipeline::PipelineId;
use crate::db::types::program::{
    CompilationProfile, PipelineProgramArtifacts, ProgramStatus, RUST_UDFS_NOT_ALLOWED,
    RuntimeSelector, RustCompilationInfo, has_rust_udfs,
};
use crate::db::types::tenant::TenantId;
use crate::db::types::utils::{validate_program_config, validate_program_info};
use crate::db::types::version::Version;
use crate::error::source_error;
use crate::has_unstable_feature;
use aws_lc_rs::digest;
use feldera_datetime::DateTime;
use feldera_types::config::PipelineConfigProgramInfo;
use feldera_types::error::DetailedError;
use futures_util::stream;
use indoc::formatdoc;
use jiff::Timestamp;
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime};
use std::{process::Stdio, sync::Arc};
use tokio::{
    fs,
    io::AsyncReadExt,
    process::Command,
    time::{Duration, sleep},
};
use tracing::{debug, error, info, trace, warn};

/// The frequency at which the compiler polls the database for new Rust compilation requests.
/// It balances resource consumption due to polling and a fast Rust compilation response.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Minimum frequency at which the compiler polls the database.
/// This minimum is a preventative measure to avoid the Rust compiler
/// from ever polling the database in an uninterrupted loop.
const POLL_INTERVAL_MINIMUM: Duration = Duration::from_millis(25);

/// The poll frequency when an unexpected database error occurred.
/// This is set relatively long to not flood the logs when
/// for instance the database becomes temporarily unreachable.
const POLL_ERROR_INTERVAL: Duration = Duration::from_secs(30);

/// The frequency at which during Rust compilation it is checked whether
/// the process has finished and as well whether it needs to be canceled
/// if the program is outdated.
const COMPILATION_CHECK_INTERVAL: Duration = Duration::from_millis(250);

/// The frequency at which Rust cleanup is performed.
pub(crate) const CLEANUP_INTERVAL: Duration = Duration::from_secs(120);

/// Age above which a `.tmp-` upload file is an orphan of a crashed upload
/// rather than an upload in flight, and is removed by the binaries cleanup.
const STALE_TEMP_UPLOAD_MAX_AGE: Duration = Duration::from_secs(3600);

/// Minimum time between when the Rust cleanup has detected a pipeline to be deleted until
/// its compilation artifacts are actually cleaned up. It is a minimum, as cleanup both
/// happens at an interval, and as well is interleaved with compilation which can take
/// a significant amount of time.
const CLEANUP_RETENTION: Duration = Duration::from_secs(3600);

/// Maximum chunk size for uploading binary to HTTP endpoint.
/// This balances memory usage and upload performance.
const MAX_CHUNK_SIZE_FOR_UPLOAD_BINARY: usize = 10 * 1024 * 1024; // 10MB

/// When this threshold (disk space used fraction) is exceeded, the compiler will print a warning
/// that it is getting full.
const THRESHOLD_COMPILATION_TARGET_WARNING: f64 = 0.7;

/// When this threshold (disk space used fraction) is exceeded, the compiler will remove the target
/// directory to make space.
const THRESHOLD_COMPILATION_TARGET_CLEAR: f64 = 0.9;

/// Rust compilation task that wakes up periodically.
/// Sleeps inbetween ticks which affects the response time of Rust compilation.
/// This task only returns if the Rust compiler wants to be restarted to have any precompilation
/// reapplied because it cleared the target directory. Otherwise, this task cannot fail, and any
/// internal errors are caught and written to log if need-be.
pub async fn rust_compiler_task(
    worker_id: usize,
    total_workers: usize,
    common_config: CommonConfig,
    config: CompilerConfig,
    db: Arc<StoragePostgres>,
    allow_exit_upon_target_cleared: bool,
) -> Result<(), ()> {
    let mut last_cleanup: Option<Instant> = None;
    loop {
        let mut unexpected_error = false;

        // Clean up
        if last_cleanup.is_none_or(|ts| ts.elapsed() >= CLEANUP_INTERVAL) {
            if let Err(e) = cleanup_rust_compilation(&config, db.clone()).await {
                match e {
                    RustCompilationCleanupError::Database(e) => {
                        error!(
                            "Rust worker {worker_id}: compilation cleanup failed: database error occurred: {e}"
                        );
                    }
                    RustCompilationCleanupError::Utility(e) => {
                        error!(
                            "Rust worker {worker_id}: compilation cleanup failed: utility error occurred: {e}"
                        );
                    }
                    RustCompilationCleanupError::TargetCleared => {
                        if allow_exit_upon_target_cleared {
                            // This restart behavior only occurs for a standalone compiler server
                            warn!(
                                "Rust worker {worker_id}: target directory has been cleared due to lack of space -- restarting to have any precompilation re-applied"
                            );
                            return Err(());
                        } else {
                            warn!(
                                "Rust worker {worker_id}: target directory has been cleared due to lack of space -- the next compilation will be slow"
                            );
                        }
                    }
                }
                unexpected_error = true;
            }
            last_cleanup = Some(Instant::now());
        }

        // Compile
        let result = attempt_end_to_end_rust_compilation(
            worker_id,
            total_workers,
            &common_config,
            &config,
            db.clone(),
        )
        .await;
        if let Err(e) = &result {
            match e {
                DBError::UnknownPipeline { pipeline_id } => {
                    debug!(
                        pipeline_id = %pipeline_id,
                        pipeline = "N/A",
                        "Rust worker {worker_id}: compilation canceled: pipeline no longer exists"
                    );
                }
                DBError::OutdatedProgramVersion {
                    outdated_version,
                    latest_version,
                } => {
                    debug!(
                        "Rust worker {worker_id}: compilation canceled: pipeline program version ({outdated_version}) is outdated by latest ({latest_version})"
                    );
                }
                e => {
                    unexpected_error = true;
                    error!(
                        "Rust worker {worker_id}: compilation canceled: unexpected database error occurred: {}",
                        e.log_message()
                    );
                }
            }
        }

        // Wait
        if unexpected_error {
            // Unexpected error occurred
            sleep(POLL_ERROR_INTERVAL).await;
        } else if result.is_ok_and(|found| !found) {
            // No pipeline was found to attempt to be compiled
            sleep(POLL_INTERVAL).await;
        } else {
            // A pipeline was attempted to be compiled or an expected
            // database error occurred (e.g., no longer exists, outdated)
            sleep(POLL_INTERVAL_MINIMUM).await;
        }
    }
}

/// Performs Rust compilation:
/// 1. Reset in the database any pipeline with `program_status` of `CompilingRust` back to
///    `SqlCompiled` if they are of the current `platform_version`. Any pipeline with
///    `program_status` of `SqlCompiled` or `CompilingRust` with a non-current `platform_version`
///    will have it updated to current and its `program_status` set back to `Pending`.
/// 2. Queries the database for a pipeline which has `program_status` of `SqlCompiled` the longest
/// 3. Updates pipeline database `program_status` to `CompilingRust`
/// 4. Performs Rust compilation on `program_info.main`, `udf_rust` and `udf_toml`, configured
///    with `program_config`; a Gen-2 program compiles only `udf_rust` and `udf_toml`
/// 5. Upon completion, the compilation status is set to `Success`
///
/// Note that this function assumes it runs in isolation, and as such at the beginning resets
/// any lingering pipelines that have `CompilingRust` status to `SqlCompiled`. This recovers from
/// if the compiler was interrupted (e.g., it was unexpectedly terminated) or a database
/// operation failed.
///
/// Returns with `Ok(true)` if there was an attempt to compile the Rust of a pipeline.
/// It does not necessarily mean the compilation was a success.
/// Returns with `Ok(false)` if no pipeline is found for which to compile Rust.
/// Returns with `Err(...)` if a database operation fails, e.g., due to:
/// - The pipeline no longer exists
/// - The pipeline program is detected to be updated (it became outdated)
/// - The database cannot be reached
async fn attempt_end_to_end_rust_compilation(
    worker_id: usize,
    total_workers: usize,
    common_config: &CommonConfig,
    config: &CompilerConfig,
    db: Arc<StoragePostgres>,
) -> Result<bool, DBError> {
    trace!("Rust worker {worker_id}: Performing Rust compilation...");

    // (1) Reset any pipeline which is `CompilingRust` back to `SqlCompiled`
    // Only the owner worker (by modulo) resets stuck CompilingRust pipelines to SqlCompiled
    // This ensures that only the assigned worker for a pipeline can reset its status
    db.clear_ongoing_rust_compilation_for_worker(
        &common_config.platform_version,
        worker_id,
        total_workers,
    )
    .await?;

    // (2) Find pipeline which needs Rust compilation
    // Atomically claim the next pipeline for Rust compilation using modulo sharding
    let Some((tenant_id, pipeline)) = db
        .get_next_rust_compilation(&common_config.platform_version, worker_id, total_workers)
        .await?
    else {
        trace!("No pipeline found which needs Rust compilation");
        return Ok(false);
    };

    // (3) Update database that Rust compilation is ongoing
    db.transit_program_status_to_compiling_rust(tenant_id, pipeline.id, pipeline.program_version)
        .await?;

    // (4) Perform Rust compilation
    let compilation_result = perform_rust_compilation(
        common_config,
        config,
        Some(db.clone()),
        tenant_id,
        pipeline.id,
        Some(pipeline.name.clone()),
        &pipeline.platform_version,
        pipeline.program_version,
        &pipeline.program_config,
        &pipeline.program_info,
        &pipeline.udf_rust,
        &pipeline.udf_toml,
    )
    .await;

    // (5) Update database that Rust compilation is finished
    match compilation_result {
        Ok(RustCompilationResult {
            source_checksum,
            binary_integrity_checksum,
            binary_size,
            program_info_integrity_checksum,
            profile,
            duration,
            rustc_result,
            prebuilt_binary_key: _,
        }) => {
            info!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                "Rust compilation success (program version: {}) (took {:.2}s; source checksum: {}; binary integrity checksum: {}, size: {} bytes, program info integrity checksum: {}, profile: {})",
                pipeline.program_version,
                duration.as_secs_f64(),
                truncate_sha256_checksum(&source_checksum),
                truncate_sha256_checksum(&binary_integrity_checksum),
                binary_size,
                truncate_sha256_checksum(&program_info_integrity_checksum),
                profile
            );
            db.transit_program_status_to_success(
                tenant_id,
                pipeline.id,
                pipeline.program_version,
                &rustc_result,
                &source_checksum,
                &binary_integrity_checksum,
                &program_info_integrity_checksum,
            )
            .await?;
        }
        Err(e) => match e {
            RustCompilationError::NoLongerExists => {
                info!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation canceled: pipeline no longer exists"
                );
            }
            RustCompilationError::Outdated => {
                info!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation canceled: program version {} is outdated",
                    pipeline.program_version
                );
            }
            RustCompilationError::TerminatedBySignal => {
                error!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation interrupted: compilation process was terminated by a signal (program version: {})",
                    pipeline.program_version
                );
            }
            RustCompilationError::RustError(compilation_info) => {
                db.transit_program_status_to_rust_error(
                    tenant_id,
                    pipeline.id,
                    pipeline.program_version,
                    &compilation_info,
                )
                .await?;
                info!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation failed due to Rust error (program version: {})",
                    pipeline.program_version
                );
                // The compilation output is otherwise only stored in the database.
                if let Some(message) = sccache_message(&compilation_info) {
                    error!(
                        pipeline_id = %pipeline.id,
                        pipeline = %pipeline.name,
                        "Rust compilation failed due to an sccache problem (program version: {}):\n{message}",
                        pipeline.program_version
                    );
                }
            }
            RustCompilationError::SystemError(internal_system_error) => {
                db.transit_program_status_to_system_error(
                    tenant_id,
                    pipeline.id,
                    pipeline.program_version,
                    &internal_system_error,
                )
                .await?;
                error!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation failed due to system error (program version: {}): {internal_system_error}",
                    pipeline.program_version
                );
            }
            RustCompilationError::FileUploadError(upload_error) => {
                // The in-cycle retry budget already absorbed transient blips, so a
                // failure here (endpoint down for long, disk full) needs an operator;
                // a terminal status tells the user why their compile failed.
                db.transit_program_status_to_system_error(
                    tenant_id,
                    pipeline.id,
                    pipeline.program_version,
                    &upload_error,
                )
                .await?;
                error!(
                    pipeline_id = %pipeline.id,
                    pipeline = %pipeline.name,
                    "Rust compilation failed due to binary upload error (program version: {}): {upload_error}",
                    pipeline.program_version
                );
            }
        },
    }
    Ok(true)
}

/// Returns what sccache reported in the compilation output, or `None` if the compilation
/// failed for reasons of its own. Starts at sccache's own message, e.g.
/// `sccache: error: Timed out waiting for server startup.`, and runs to the next cargo
/// message, so it picks up the `Context:` and `Backtrace:` blocks sccache continues into
/// while leaving out the diagnostics that quote the user's program.
fn sccache_message(compilation_info: &RustCompilationInfo) -> Option<String> {
    let lines: Vec<&str> = compilation_info.stderr.lines().collect();
    let start = lines
        .iter()
        .position(|line| line.trim_start().starts_with("sccache: "))?;
    // Cargo starts each of its own messages at the first column.
    let message = lines[start..]
        .iter()
        .take_while(|line| !line.starts_with("error") && !line.starts_with("warning"))
        .copied()
        .collect::<Vec<&str>>()
        .join("\n");
    Some(redact_url_queries(message.trim_end()))
}

/// Strips the query string from every URL in `message`. sccache names the request it failed
/// to sign, and under IRSA that is the `AssumeRoleWithWebIdentity` call whose query carries
/// the web identity token: a credential for the compiler's role. Presigned S3 URLs put their
/// signature there too, so drop the whole query rather than named parameters.
fn redact_url_queries(message: &str) -> String {
    let mut redacted = String::with_capacity(message.len());
    let mut rest = message;
    while let Some(scheme) = rest.find("://") {
        let authority = scheme + "://".len();
        // The URL ends where the surrounding prose resumes.
        let url_end = rest[authority..]
            .find(|c: char| c.is_whitespace() || matches!(c, ')' | '"' | '\''))
            .map(|offset| authority + offset)
            .unwrap_or(rest.len());
        match rest[authority..url_end].find('?') {
            Some(offset) => {
                redacted.push_str(&rest[..authority + offset]);
                redacted.push_str("?<redacted>");
            }
            None => redacted.push_str(&rest[..url_end]),
        }
        rest = &rest[url_end..];
    }
    redacted.push_str(rest);
    redacted
}

/// Calculates sha256 checksum across the fields.
/// It is calculated using: `H(H(field1) || H(field2) || ...)`.
/// `H(x)` is the hashing function. `||` represents concatenation.
/// The order of the fields is always the same.
#[allow(clippy::too_many_arguments)]
fn calculate_source_checksum(
    platform_version: &str,
    runtime_version: &RuntimeSelector,
    profile: &CompilationProfile,
    main_rust: &str,
    udf_stubs: &str,
    udf_rust: &str,
    udf_toml: &str,
) -> String {
    let profile = profile.to_string();
    checksum_fields(&[
        ("platform_version", platform_version.as_bytes()),
        ("runtime_version", runtime_version.as_bytes()),
        ("profile", profile.as_bytes()),
        ("program_info.main_rust", main_rust.as_bytes()),
        ("program_info.udf_stubs", udf_stubs.as_bytes()),
        ("udf_rust", udf_rust.as_bytes()),
        ("udf_toml", udf_toml.as_bytes()),
    ])
}

/// Hex-encoded `H(H(field1) || H(field2) || ...)` over the named fields in the given order,
/// with `H` sha256. Hashing each field first keeps two field lists from colliding by
/// shifting bytes from one field into its neighbor.
pub(super) fn checksum_fields(fields: &[(&str, &[u8])]) -> String {
    let mut hasher = digest::Context::new(&digest::SHA256);
    for (name, data) in fields {
        let checksum = sha256(data);
        hasher.update(&checksum);
        trace!(
            "Rust compilation: checksum of {name}: {}",
            hex::encode(checksum)
        );
    }
    hex::encode(hasher.finish())
}

/// Name of the prebuilt binary of a program: its source checksum, except that
/// the generated Rust code counts by file contents with the crate names of the
/// nil pipeline. The encoded generated code carries file modification times,
/// and its crate names embed the pipeline id, so the plain source checksum
/// differs on every compilation. `--precompile` builds as the nil pipeline.
#[allow(clippy::too_many_arguments)]
fn prebuilt_binary_key(
    platform_version: &str,
    runtime_version: &RuntimeSelector,
    profile: &CompilationProfile,
    pipeline_id: PipelineId,
    main_rust: &str,
    udf_stubs: &str,
    udf_rust: &str,
    udf_toml: &str,
) -> Result<String, RustCompilationError> {
    let names = GeneratedCrateNames::new(pipeline_id);
    let generated_rust_checksum = checksum_encoded_dir_contents(main_rust, |path, content| {
        names.normalize_file(path, content)
    })?;
    Ok(calculate_source_checksum(
        platform_version,
        runtime_version,
        profile,
        &generated_rust_checksum,
        &names.normalize_rust(udf_stubs)?,
        udf_rust,
        udf_toml,
    ))
}

/// Metadata for a compiler output file (binary or program info)
#[derive(Debug, Clone)]
pub(super) struct FileUploadMetadata {
    pub(super) pipeline_id: PipelineId,
    pub(super) program_version: Version,
    pub(super) source_checksum: String,
    pub(super) integrity_checksum: String,
}

impl FileUploadMetadata {
    /// Generate filename for the binary
    fn binary_filename(&self) -> String {
        pipeline_binary_filename(
            &self.pipeline_id,
            self.program_version,
            &self.source_checksum,
            &self.integrity_checksum,
        )
    }

    /// Generate filename for the program info file
    fn program_info_filename(&self) -> String {
        program_info_filename(
            &self.pipeline_id,
            self.program_version,
            &self.source_checksum,
            &self.integrity_checksum,
        )
    }
}

/// Binary delivery mode for compiled pipeline binaries.
#[derive(Debug, Clone)]
pub enum FileDeliveryMode {
    /// Copy binary to local filesystem destination
    LocalCopy,
    /// Upload binary to HTTP endpoint
    HttpUpload {
        endpoint: String,
        timeout_secs: u64,
        max_retries: u32,
        retry_delay_ms: u64,
    },
}

impl FileDeliveryMode {
    /// Create binary delivery mode from configuration
    pub fn from_config(config: &CompilerConfig) -> Self {
        match &config.binary_upload_endpoint {
            Some(endpoint) => Self::HttpUpload {
                endpoint: endpoint.clone(),
                timeout_secs: config.binary_upload_timeout_secs,
                max_retries: config.binary_upload_max_retries,
                retry_delay_ms: config.binary_upload_retry_delay_ms,
            },
            None => Self::LocalCopy,
        }
    }
}

/// Rust compilation possible error outcomes.
#[derive(Debug)]
pub enum RustCompilationError {
    /// In the meanwhile the pipeline was deleted, as such the Rust
    /// compilation is no longer useful.
    NoLongerExists,
    /// In the meanwhile the pipeline was already updated, as such the
    /// Rust compilation is outdated and no longer useful.
    Outdated,
    /// The Rust compilation process was terminated by a signal.
    /// This can happen for instance when the compiler server is terminated by signal,
    /// and processes started by it are first terminated before itself. The signal is likely not
    /// related to the program itself inherently being unable to compile, nor the compiler
    /// server reaching an inconsistent state. As such, retrying is the desired
    /// behavior rather than declaring failure to compile the specific program.
    TerminatedBySignal,
    /// Rust compilation was unable to be performed.
    /// This is either due to:
    /// - A check failed when setting up the working directory in which
    ///   the Rust compiler will be called
    /// - The Rust compiler call failed and returned an error
    ///   (e.g., a syntax error in the SQL-generated Rust or
    ///   the user-provided Rust implementation of UDFs).
    RustError(RustCompilationInfo),
    /// General system problem occurred (e.g., I/O error)
    SystemError(String),
    /// File upload (binary or program info) to HTTP endpoint failed
    FileUploadError(String),
}

/// Utility errors are system errors during Rust compilation.
impl From<UtilError> for RustCompilationError {
    fn from(value: UtilError) -> Self {
        RustCompilationError::SystemError(value.to_string())
    }
}

/// Delivers the compiled binary according to the configured delivery mode.
///
/// For local copy mode, the binary is copied to the pipeline-binaries directory.
/// For HTTP upload mode, the binary is uploaded to the configured endpoint as multipart/form-data.
///
/// Returns the final binary location/identifier.
pub(super) async fn deliver_binary(
    common_config: &CommonConfig,
    delivery_mode: &FileDeliveryMode,
    source_file_path: &Path,
    metadata: &FileUploadMetadata,
    pipeline_binaries_dir: &Path,
) -> Result<String, RustCompilationError> {
    match delivery_mode {
        FileDeliveryMode::LocalCopy => {
            // Original behavior: copy to local directory
            let target_file_path = pipeline_binaries_dir.join(metadata.binary_filename());

            // Copy binary from Cargo target profile directory to the pipeline-binaries directory
            copy_file(source_file_path, &target_file_path).await?;

            Ok(target_file_path.to_string_lossy().to_string())
        }
        FileDeliveryMode::HttpUpload { .. } => {
            // New behavior: upload to HTTP endpoint with retries
            upload_binary_to_endpoint_with_retries(
                common_config,
                delivery_mode,
                source_file_path,
                metadata,
            )
            .await
        }
    }
}

pub(super) async fn deliver_program_info(
    common_config: &CommonConfig,
    delivery_mode: &FileDeliveryMode,
    program_info: &str,
    metadata: &FileUploadMetadata,
    pipeline_binaries_dir: &Path,
) -> Result<(), RustCompilationError> {
    match delivery_mode {
        FileDeliveryMode::LocalCopy => {
            // Original behavior: copy to local directory
            let target_file_path = pipeline_binaries_dir.join(metadata.program_info_filename());

            write_file(program_info.as_bytes(), &target_file_path).await?;

            Ok(())
        }
        FileDeliveryMode::HttpUpload { .. } => {
            // New behavior: upload to HTTP endpoint with retries
            upload_program_info_to_endpoint_with_retries(
                common_config,
                delivery_mode,
                program_info,
                metadata,
            )
            .await?;
            Ok(())
        }
    }
}

/// Uploads the compiled binary to an HTTP endpoint with retry logic.
async fn upload_binary_to_endpoint_with_retries(
    common_config: &CommonConfig,
    delivery_mode: &FileDeliveryMode,
    binary_path: &Path,
    metadata: &FileUploadMetadata,
) -> Result<String, RustCompilationError> {
    let mut attempts = 0;

    let (endpoint, timeout_secs, max_retries, mut retry_delay_ms) = match delivery_mode {
        FileDeliveryMode::HttpUpload {
            endpoint,
            timeout_secs,
            max_retries,
            retry_delay_ms,
        } => (endpoint, *timeout_secs, *max_retries, *retry_delay_ms),
        _ => {
            return Err(RustCompilationError::SystemError(
                "Invalid delivery mode for HTTP upload".to_string(),
            ));
        }
    };

    loop {
        attempts += 1;

        match upload_binary_to_endpoint(
            common_config,
            endpoint,
            timeout_secs,
            binary_path,
            metadata,
        )
        .await
        {
            Ok(result) => {
                if attempts >= 1 {
                    info!(
                        pipeline_id = %metadata.pipeline_id,
                        pipeline = "N/A",
                        "Binary upload succeeded on attempt {} (program version: {})",
                        attempts,
                        metadata.program_version
                    );
                }
                return Ok(result);
            }
            Err(e) => {
                // Permanent rejections skip the retry budget.
                if matches!(e, RustCompilationError::SystemError(_)) {
                    return Err(e);
                }
                if attempts > max_retries {
                    error!(
                        pipeline_id = %metadata.pipeline_id,
                        pipeline = "N/A",
                        "Binary upload failed after {} attempts (program version: {}): {:?}",
                        attempts,
                        metadata.program_version,
                        e
                    );
                    return Err(e);
                }

                warn!(
                    pipeline_id = %metadata.pipeline_id,
                    pipeline = "N/A",
                    "Binary upload attempt {} failed (program version: {}): {:?}. Retrying in {}ms...",
                    attempts,
                    metadata.program_version,
                    e,
                    retry_delay_ms
                );

                // Wait before retrying with exponential backoff
                sleep(Duration::from_millis(retry_delay_ms)).await;
                retry_delay_ms *= 2; // Double the delay for next attempt
            }
        }
    }
}

/// Uploads program info to an HTTP endpoint with retry logic.
async fn upload_program_info_to_endpoint_with_retries(
    common_config: &CommonConfig,
    delivery_mode: &FileDeliveryMode,
    program_info: &str,
    metadata: &FileUploadMetadata,
) -> Result<String, RustCompilationError> {
    let mut attempts = 0;

    let (endpoint, timeout_secs, max_retries, mut retry_delay_ms) = match delivery_mode {
        FileDeliveryMode::HttpUpload {
            endpoint,
            timeout_secs,
            max_retries,
            retry_delay_ms,
        } => (endpoint, *timeout_secs, *max_retries, *retry_delay_ms),
        _ => {
            return Err(RustCompilationError::SystemError(
                "Invalid delivery mode for HTTP upload".to_string(),
            ));
        }
    };

    loop {
        attempts += 1;

        match upload_program_info_to_endpoint(
            common_config,
            endpoint,
            timeout_secs,
            program_info,
            metadata,
        )
        .await
        {
            Ok(result) => {
                if attempts >= 1 {
                    info!(
                        pipeline_id = %metadata.pipeline_id,
                        pipeline = "N/A",
                        "Program info upload succeeded on attempt {} (program version: {})",
                        attempts,
                        metadata.program_version
                    );
                }
                return Ok(result);
            }
            Err(e) => {
                // Permanent rejections skip the retry budget.
                if matches!(e, RustCompilationError::SystemError(_)) {
                    return Err(e);
                }
                if attempts > max_retries {
                    error!(
                        pipeline_id = %metadata.pipeline_id,
                        pipeline = "N/A",
                        "Program info upload failed after {} attempts (program version: {}): {:?}",
                        attempts,
                        metadata.program_version,
                        e
                    );
                    return Err(e);
                }

                warn!(
                    pipeline_id = %metadata.pipeline_id,
                    pipeline = "N/A",
                    "Program info upload attempt {} failed (program version: {}): {:?}. Retrying in {}ms...",
                    attempts,
                    metadata.program_version,
                    e,
                    retry_delay_ms
                );

                // Wait before retrying with exponential backoff
                sleep(Duration::from_millis(retry_delay_ms)).await;
                retry_delay_ms *= 2; // Double the delay for next attempt
            }
        }
    }
}

/// Returns true when the upload response status indicates a permanent
/// rejection that no retry can fix: a 4xx other than 408 and 429, or 507
/// Insufficient Storage (the binary store cannot accept writes and only an
/// operator can fix that, so retrying just delays the user-visible error).
fn is_permanent_upload_rejection(status: reqwest::StatusCode) -> bool {
    if status == reqwest::StatusCode::INSUFFICIENT_STORAGE {
        return true;
    }
    status.is_client_error()
        && status != reqwest::StatusCode::REQUEST_TIMEOUT
        && status != reqwest::StatusCode::TOO_MANY_REQUESTS
}

/// Classifies a non-2xx upload response: a permanent rejection becomes a
/// terminal `SystemError` because retrying or recompiling cannot succeed;
/// anything else stays a retryable `FileUploadError`.
fn upload_failure_error(status: reqwest::StatusCode, message: String) -> RustCompilationError {
    if is_permanent_upload_rejection(status) {
        RustCompilationError::SystemError(message)
    } else {
        RustCompilationError::FileUploadError(message)
    }
}

/// Uploads the compiled binary to an HTTP endpoint (single attempt) using streaming.
async fn upload_binary_to_endpoint(
    common_config: &CommonConfig,
    endpoint: &str,
    timeout_secs: u64,
    binary_path: &Path,
    metadata: &FileUploadMetadata,
) -> Result<String, RustCompilationError> {
    // Open binary file for streaming
    let file = fs::File::open(binary_path).await.map_err(|e| {
        RustCompilationError::FileUploadError(format!(
            "Failed to open binary file '{}': {}",
            binary_path.display(),
            e
        ))
    })?;

    // Get file size for Content-Length header
    let file_metadata = file.metadata().await.map_err(|e| {
        RustCompilationError::FileUploadError(format!(
            "Failed to get file metadata '{}': {}",
            binary_path.display(),
            e
        ))
    })?;
    let file_size = file_metadata.len();

    let stream = stream::try_unfold(file, |mut file| async move {
        let mut buffer = vec![0u8; MAX_CHUNK_SIZE_FOR_UPLOAD_BINARY];
        match file.read(&mut buffer).await {
            Ok(0) => Ok(None), // EOF
            Ok(n) => {
                buffer.truncate(n);
                Ok(Some((buffer, file)))
            }
            Err(e) => Err(e),
        }
    });

    let body = reqwest::Body::wrap_stream(stream);

    // Build URL with path parameters
    let url = format!(
        "{}/binary/{}/{}/{}/{}",
        endpoint.trim_end_matches('/'),
        metadata.pipeline_id,
        metadata.program_version,
        metadata.source_checksum,
        metadata.integrity_checksum
    );

    // Use the properly configured HTTP client from common_config
    let client = common_config.reqwest_client().await;

    // Send request with timeout
    let response = client
        .post(&url)
        .header("Content-Type", "application/octet-stream")
        .header("Content-Length", file_size.to_string())
        .body(body)
        .timeout(Duration::from_secs(timeout_secs))
        .send()
        .await
        .map_err(|e| {
            RustCompilationError::FileUploadError(format!(
                "Failed to upload binary to '{}': {} ({})",
                url,
                e,
                source_error(&e)
            ))
        })?;

    // Check response status
    if !response.status().is_success() {
        let status = response.status();
        let error_text = response
            .text()
            .await
            .unwrap_or_else(|_| "Unknown error".to_string());
        let message = format!("Binary upload failed with status {status}: {error_text}");
        return Err(upload_failure_error(status, message));
    }

    // Get response body for any location information
    let response_text = response
        .text()
        .await
        .unwrap_or_else(|_| endpoint.to_string());

    debug!(
        pipeline_id = %metadata.pipeline_id,
        pipeline = "N/A",
        "Successfully uploaded binary (program version: {}) to {}",
        metadata.program_version,
        endpoint
    );

    Ok(response_text)
}

/// Uploads program info JSON file to an HTTP endpoint (single attempt) using streaming.
async fn upload_program_info_to_endpoint(
    common_config: &CommonConfig,
    endpoint: &str,
    timeout_secs: u64,
    program_info: &str,
    metadata: &FileUploadMetadata,
) -> Result<String, RustCompilationError> {
    let url = format!(
        "{}/program_info/{}/{}/{}/{}",
        endpoint.trim_end_matches('/'),
        metadata.pipeline_id,
        metadata.program_version,
        metadata.source_checksum,
        metadata.integrity_checksum
    );

    // Use the properly configured HTTP client from common_config
    let client = common_config.reqwest_client().await;

    // Send request with timeout
    let response = client
        .post(&url)
        .header("Content-Type", "application/json")
        .header("Content-Length", program_info.len().to_string())
        .body(program_info.to_string())
        .timeout(Duration::from_secs(timeout_secs))
        .send()
        .await
        .map_err(|e| {
            RustCompilationError::FileUploadError(format!(
                "Failed to upload program info to '{}': {} ({})",
                url,
                e,
                source_error(&e)
            ))
        })?;

    // Check response status
    if !response.status().is_success() {
        let status = response.status();
        let error_text = response
            .text()
            .await
            .unwrap_or_else(|_| "Unknown error".to_string());
        let message = format!("Program info upload failed with status {status}: {error_text}");
        return Err(upload_failure_error(status, message));
    }

    // Get response body for any location information
    let response_text = response
        .text()
        .await
        .unwrap_or_else(|_| endpoint.to_string());

    debug!(
        pipeline_id = %metadata.pipeline_id,
        pipeline = "N/A",
        "Successfully uploaded program info (program version: {}) to {}",
        metadata.program_version,
        endpoint
    );

    Ok(response_text)
}

pub(super) struct RustCompilationResult {
    pub(super) source_checksum: String,
    pub(super) binary_integrity_checksum: String,
    pub(super) binary_size: usize,
    pub(super) program_info_integrity_checksum: String,
    pub(super) profile: CompilationProfile,
    pub(super) duration: Duration,
    pub(super) rustc_result: RustCompilationInfo,
    /// Name of the program's prebuilt binary, set when the configuration has a
    /// prebuilt binaries directory.
    pub(super) prebuilt_binary_key: Option<String>,
}

/// Performs the Rust compilation.
///
/// Returns the program binary URL, source checksum, integrity checksum,
/// duration, and compilation information. For a Gen-2 program, the binary checksums
/// describe its UDF library.
#[allow(clippy::too_many_arguments)]
pub async fn perform_rust_compilation(
    common_config: &CommonConfig,
    config: &CompilerConfig,
    db: Option<Arc<StoragePostgres>>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    pipeline_name: Option<String>,
    platform_version: &str,
    program_version: Version,
    program_config: &serde_json::Value,
    program_info_value: &Option<serde_json::Value>,
    udf_rust: &str,
    udf_toml: &str,
) -> Result<RustCompilationResult, RustCompilationError> {
    let start = Instant::now();

    // These must always be the same, the Rust compiler should never pick up
    // a pipeline program which is not of its current platform version.
    if common_config.platform_version != platform_version {
        return Err(RustCompilationError::SystemError(format!(
            "Platform version {platform_version} is not equal to current {}",
            common_config.platform_version
        )));
    }

    // Checked before the binary cache, which could hold a binary built while UDFs were allowed.
    if !common_config.allow_rust_udfs && has_rust_udfs(udf_rust, udf_toml) {
        return Err(RustCompilationError::RustError(RustCompilationInfo {
            exit_code: 1,
            stderr: RUST_UDFS_NOT_ALLOWED.to_string(),
            ..Default::default()
        }));
    }

    // Program configuration
    let program_config = validate_program_config(program_config, true).map_err(|error| {
        RustCompilationError::SystemError(formatdoc! {"
                The program configuration:
                {program_config:#}

                ... is not valid due to: {error}.

                This indicates a backward-incompatible platform upgrade occurred.
                Update the 'program_config' field of the pipeline to resolve this.
            "})
    })?;
    let runtime_selector = program_config.runtime_version();
    assert!(has_unstable_feature("runtime_version") || runtime_selector.is_platform());
    let pipeline_name_for_log = pipeline_name.clone().unwrap_or_else(|| "N/A".to_string());
    info!(
        pipeline_id = %pipeline_id,
        pipeline = pipeline_name_for_log.as_str(),
        "Rust compilation started (program version: {}{})",
        program_version,
        if !runtime_selector.is_platform() {
            format!(", runtime version: {runtime_selector}")
        } else {
            "".to_string()
        }
    );

    // Program info
    let program_info_value = match program_info_value {
        None => {
            return Err(RustCompilationError::SystemError(
                "Unable to Rust compile pipeline program because its program information is missing".to_string()
            ));
        }
        Some(program_info_value) => program_info_value,
    };
    let program_info = validate_program_info(program_info_value).map_err(|error| {
        RustCompilationError::SystemError(formatdoc! {"
                The program information:
                {program_info_value:#}

                ... is not valid due to: {error}.

                This indicates a backward-incompatible platform upgrade occurred.
                Recompile the pipeline to resolve this.
            "})
    })?;

    // Compilation profile is the one specified by the program configuration,
    // and if it is not, defaults to the one provided in the compiler arguments.
    let profile = program_config
        .profile
        .clone()
        .unwrap_or(config.compilation_profile.clone());

    // The Gen-2 engine runs SQL directly, only the program's UDFs are compiled.
    if runtime_selector.is_gen2() {
        return perform_gen2_udf_compilation(
            common_config,
            config,
            db,
            tenant_id,
            pipeline_id,
            &pipeline_name_for_log,
            program_version,
            program_info,
            &profile,
            udf_rust,
            udf_toml,
        )
        .await;
    }
    let main_rust = program_info.main_rust.clone();
    let udf_stubs = program_info.udf_stubs.clone();

    // Calculate source checksum across fields
    let source_checksum = calculate_source_checksum(
        platform_version,
        &runtime_selector,
        &profile,
        &main_rust,
        &udf_stubs,
        udf_rust,
        udf_toml,
    );
    trace!("Rust compilation: calculated source checksum: {source_checksum}");

    let prebuilt_binary_key = match config.prebuilt_binaries_directory {
        None => None,
        Some(_) => Some(prebuilt_binary_key(
            platform_version,
            &runtime_selector,
            &profile,
            pipeline_id,
            &main_rust,
            &udf_stubs,
            udf_rust,
            udf_toml,
        )?),
    };
    let prebuilt_binary_path = match &prebuilt_binary_key {
        None => None,
        Some(prebuilt_binary_key) => find_prebuilt_binary(config, prebuilt_binary_key).await,
    };
    if let Some(prebuilt_binary_path) = prebuilt_binary_path {
        info!(
            pipeline_id = %pipeline_id,
            pipeline = pipeline_name_for_log.as_str(),
            "Rust compilation skipped: delivering prebuilt binary {}",
            prebuilt_binary_path.display()
        );
        let (binary_integrity_checksum, binary_size, program_info_integrity_checksum) =
            deliver_compilation_output(
                common_config,
                config,
                pipeline_id,
                program_version,
                &source_checksum,
                &prebuilt_binary_path,
                &program_info.into_pipeline_config_program_info(),
            )
            .await?;
        return Ok(RustCompilationResult {
            source_checksum,
            binary_integrity_checksum,
            binary_size,
            program_info_integrity_checksum,
            profile,
            duration: start.elapsed(),
            rustc_result: RustCompilationInfo {
                exit_code: 0,
                stdout: String::new(),
                stderr: format!("Used prebuilt binary {}", prebuilt_binary_path.display()),
                messages: vec![],
            },
            prebuilt_binary_key,
        });
    }

    // Prepare the workspace for the compilation of this specific pipeline
    prepare_workspace(
        config,
        &runtime_selector,
        pipeline_id,
        &main_rust,
        udf_rust,
        udf_toml,
    )
    .await?;

    // Perform the compilation in the workspace
    let (compilation_info, binary_integrity_checksum, binary_size, program_info_integrity_checksum) =
        call_compiler(
            common_config,
            db,
            tenant_id,
            pipeline_id,
            pipeline_name.clone(),
            program_version,
            config,
            &source_checksum,
            &profile,
            &runtime_selector,
            &program_info.into_pipeline_config_program_info(),
        )
        .await?;

    Ok(RustCompilationResult {
        source_checksum,
        binary_integrity_checksum,
        binary_size,
        program_info_integrity_checksum,
        profile,
        duration: start.elapsed(),
        rustc_result: compilation_info,
        prebuilt_binary_key,
    })
}

/// Checkout the requested runtime version.
async fn checkout_runtime_version(
    repo_location: &PathBuf,
    requested_runtime_version: &RuntimeSelector,
    platform_sources: &Path,
) -> Result<(), RustCompilationError> {
    assert!(
        has_unstable_feature("runtime_version"),
        "This code-path is only enabled with the `runtime_version` feature."
    );

    async fn checkout(
        repo_location: &PathBuf,
        requested_runtime_version: &RuntimeSelector,
    ) -> Result<std::process::Output, std::io::Error> {
        Command::new("git")
            .current_dir(repo_location)
            .args([
                "checkout",
                "--progress",
                "--force",
                requested_runtime_version.as_commitish(),
            ])
            .output()
            .await
    }

    async fn fetch(
        repo_location: &PathBuf,
        requested_runtime_version: &RuntimeSelector,
    ) -> Result<std::process::Output, std::io::Error> {
        Command::new("git")
            .current_dir(repo_location)
            .args([
                "-c",
                "protocol.version=2",
                "fetch",
                "--prune",
                "--tags",
                "https://github.com/feldera/feldera.git",
                requested_runtime_version.as_commitish(),
            ])
            .output()
            .await
    }

    async fn clone(repo_location: &Path) -> Result<std::process::Output, std::io::Error> {
        Command::new("git")
            .args([
                "-c",
                "protocol.version=2",
                "clone",
                "https://github.com/feldera/feldera.git",
                &repo_location.to_string_lossy(),
            ])
            .output()
            .await
    }

    async fn is_valid_git_repo(repo_location: &PathBuf) -> bool {
        match Command::new("git")
            .current_dir(repo_location)
            .args(["rev-list", "--max-parents=0", "HEAD"])
            .output()
            .await
        {
            Ok(output) => {
                output.status.success()
                    && String::from_utf8_lossy(&output.stdout).trim()
                        == "de8879fbda0c9e9392e3b94064c683a1b4bae216"
            }
            Err(_e) => false,
        }
    }

    if repo_location.exists() && !is_valid_git_repo(repo_location).await {
        debug!(
            "Removing invalid git repository at {}",
            repo_location.display()
        );
        let _r = tokio::fs::remove_dir_all(&repo_location).await;
    }

    if !repo_location.exists() {
        match clone(repo_location).await {
            Ok(output) => {
                if !output.status.success() {
                    return Err(RustCompilationError::SystemError(format!(
                        "Unable to clone latest runtime version for '{requested_runtime_version}' for compilation.\n`git clone` failed with exit code: {}\nstderr:\n{}\nstdout:\n{}",
                        output.status.code().unwrap_or(-1),
                        String::from_utf8_lossy(&output.stderr),
                        String::from_utf8_lossy(&output.stdout)
                    )));
                }
            }
            Err(e) => {
                return Err(RustCompilationError::SystemError(format!(
                    "Unable to clone repo for runtime version override to '{requested_runtime_version}' for compilation, `git clone` failed: {e}",
                )));
            }
        }
    }

    // Link enterprise platform sources into the feldera-checkout repository.
    //
    // This is necessary because the crates depend on some crates within the runtime source tree,
    // and so they can't use the platform crates for that otherwise cargo complains
    // https://github.com/rust-lang/cargo/issues/8639
    if cfg!(feature = "feldera-enterprise") {
        // Helper function to remove directory if it exists, ignore NotFound errors
        async fn remove_if_exists(path: &std::path::Path) -> Result<(), RustCompilationError> {
            let _r = tokio::fs::remove_dir_all(path).await;
            let _r = tokio::fs::remove_file(path).await;
            Ok(())
        }

        pub async fn symlink_dir(
            original: impl AsRef<Path>,
            link: impl AsRef<Path>,
        ) -> std::io::Result<()> {
            let original = original.as_ref();
            let link = link.as_ref();
            #[cfg(windows)]
            {
                fs::symlink_dir(original, link).await
            }
            #[cfg(unix)]
            {
                fs::symlink(original, link).await
            }
            #[cfg(not(any(windows, unix)))]
            {
                compile_error!("Unsupported platform for symlinks")
            }
        }

        for cr in ["dbsp-enterprise", "sync-checkpoint"] {
            remove_if_exists(&repo_location.join("crates").join(cr)).await?;
            symlink_dir(
                platform_sources.join("crates").join(cr),
                repo_location.join("crates").join(cr),
            ).await.map_err(|e| {
                RustCompilationError::SystemError(format!(
                    "Unable to symlink {cr} crate in runtime version override to '{requested_runtime_version}' for compilation: {e}",
                ))
            })?;
        }
    }

    // Try to checkout the requested runtime version, if it fails, try to sync with git repository and checkout again.
    match checkout(repo_location, requested_runtime_version).await {
        Ok(output) => {
            if output.status.success() {
                Ok(())
            } else {
                debug!(
                    "Failed to checkout requested runtime, trying to sync with latest git repository."
                );
                let fetch_result = fetch(repo_location, requested_runtime_version).await.map_err(|e| {
                    RustCompilationError::SystemError(format!("Unable to switch runtime version to '{requested_runtime_version}' for compilation, `git fetch` failed: {e}"))})?;
                if !fetch_result.status.success() {
                    return Err(RustCompilationError::SystemError(format!(
                        "Unable to fetch latest runtime version for '{requested_runtime_version}' for compilation.\nGit command failed with exit code: {}\nstderr:\n{}\nstdout:\n{}",
                        fetch_result.status.code().unwrap_or(-1),
                        String::from_utf8_lossy(&fetch_result.stderr),
                        String::from_utf8_lossy(&fetch_result.stdout)
                    )));
                }

                let output = checkout(repo_location, requested_runtime_version)
                        .await
                        .map_err(|e| {
                            RustCompilationError::SystemError(format!("Unable to switch runtime version to '{requested_runtime_version}' for compilation, `git checkout` failed after fetch: {e}"))})?;
                if !output.status.success() {
                    return Err(RustCompilationError::SystemError(format!(
                        "Failed to checkout requested runtime version (check that the given SHA or version tag exists in the feldera/feldera repository): '{requested_runtime_version}'.\nGit command failed with exit code: {}\nstderr:\n{}\nstdout:\n{}",
                        output.status.code().unwrap_or(-1),
                        String::from_utf8_lossy(&output.stderr),
                        String::from_utf8_lossy(&output.stdout)
                    )));
                }
                Ok(())
            }
        }
        Err(e) => Err(RustCompilationError::SystemError(format!(
            "Unable to switch runtime version to '{requested_runtime_version}' for compilation, `git checkout` failed: {e}",
        ))),
    }
}

/// We need to pass the actual revision SHA to the binary for verification,
/// so in case we have a version tag, we need to convert it to the sha.
pub async fn resolve_runtime_sha(
    runtime_version: &RuntimeSelector,
    config: &CompilerConfig,
) -> Result<String, RustCompilationError> {
    match runtime_version {
        RuntimeSelector::Sha(sha) => Ok(sha.clone()),
        RuntimeSelector::Platform(platform_sha) => Ok(platform_sha.clone()),
        RuntimeSelector::Gen2(_) => unreachable!(
            "a Gen2 program builds its UDF library against the UDF SDK; no runtime SHA is resolved"
        ),
        RuntimeSelector::Version(version) => {
            let repo_location = runtime_version.runtime_sources(config);
            match Command::new("git")
                .current_dir(&repo_location)
                .args(["-c", "protocol.version=2", "rev-parse", version])
                .output()
                .await
            {
                Ok(output) => {
                    if !output.status.success() {
                        return Err(RustCompilationError::SystemError(format!(
                            "Failed to determine commit SHA for '{runtime_version}'.\nGit command failed with exit code: {}\nstderr:\n{}\nstdout:\n{}",
                            output.status.code().unwrap_or(-1),
                            String::from_utf8_lossy(&output.stderr),
                            String::from_utf8_lossy(&output.stdout)
                        )));
                    }
                    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
                }
                Err(e) => Err(RustCompilationError::SystemError(format!(
                    "Failed to determine commit SHA for '{runtime_version}', `git rev-parse` failed: {e}",
                ))),
            }
        }
    }
}

/// Prepare the workspace for compilation of the specific pipeline.
/// This involves extracting the results of the prior SQL compilation and
/// configuring the workspace itself (e.g., its Cargo.toml and Cargo.lock).
async fn prepare_workspace(
    config: &CompilerConfig,
    requested_runtime_version: &RuntimeSelector,
    pipeline_id: PipelineId,
    main_rust: &str,
    udf_rust: &str,
    udf_toml: &str,
) -> Result<(), RustCompilationError> {
    // Workspace directory
    let workspace_dir = config.working_dir().join("rust-compilation");
    create_dir_if_not_exists(&workspace_dir).await?;

    ////////////////////////////////
    // PHASE 1: EXTRACT AND MODIFY
    //
    // Extract the result from the SQL compilation, and make modifications:
    // (1) Save list of crates generated for later cleanup
    // (2) Set the user-provided UDF code and integrate the UDF dependencies in Cargo.toml
    //
    // The modifications are made such that they are accounted for in the copy logic
    // in the second phase (in particular, checksums which determine whether
    // a copy needs to occur).

    // Extract the Rust generated by the SQL compilation
    let extract_dir = workspace_dir.join(".temp-extract");
    recreate_dir(&extract_dir).await?;
    decode_string_as_dir(main_rust, &extract_dir)?;

    let crates_dir = extract_dir.join("crates");

    // List all crates in extracted
    let mut list_crates = vec![];
    for (path, name, is_file) in DirectoryContent::new(&crates_dir).await?.content {
        if !is_file {
            list_crates.push((path, name));
        } else if name != "Cargo.toml" {
            return Err(RustCompilationError::SystemError(format!(
                "Unexpected directory entry: '{}'",
                path.to_string_lossy()
            )));
        }
    }
    let mut list_crate_names: Vec<String> =
        list_crates.iter().map(|(_, name)| name.clone()).collect();
    list_crate_names.sort();

    // Name of pipeline crates
    let pipeline_main_crate = crate_name_pipeline_main(pipeline_id);
    let pipeline_globals_crate = crate_name_pipeline_globals(pipeline_id);

    // Validate the crates
    if !list_crate_names.contains(&pipeline_main_crate) {
        return Err(RustCompilationError::SystemError(format!(
            "Missing required main crate: '{pipeline_main_crate}'"
        )));
    }
    if !list_crate_names.contains(&pipeline_globals_crate) {
        return Err(RustCompilationError::SystemError(format!(
            "Missing required globals crate: '{pipeline_globals_crate}'"
        )));
    }
    for crate_name in &list_crate_names {
        if !crate_name.starts_with("feldera_pipe_") {
            return Err(RustCompilationError::SystemError(format!(
                "Unknown crate '{}' not starting with 'feldera_pipe_'",
                crate_name
            )));
        }
    }

    // Pipeline main crate: crates.json
    // --------------------------------
    // List all crates used for cleanup later.
    let crates_json_path = crates_dir.join(&pipeline_main_crate).join("crates.json");
    recreate_file_with_content(
        &crates_json_path,
        &serde_json::to_string_pretty(&list_crate_names).map_err(|e| {
            RustCompilationError::SystemError(format!("Unable to serialize crates list: {e}"))
        })?,
    )
    .await?;

    // Pipeline globals crate: src/udf.rs
    // ----------------------------------
    // Copy over the user-defined UDF code, overriding the pre-existing content.
    let udf_rs_path = crates_dir
        .join(&pipeline_globals_crate)
        .join("src")
        .join("udf.rs");
    recreate_file_with_content(&udf_rs_path, udf_rust).await?;

    // Pipeline globals crate: Cargo.toml
    // ----------------------------------
    // Copy over the user-defined UDF TOML dependencies.
    let udf_cargo_toml_path = crates_dir.join(&pipeline_globals_crate).join("Cargo.toml");
    let udf_cargo_toml_content = read_file_content(&udf_cargo_toml_path).await?.replace(
        "[dependencies]",
        &formatdoc! {"
            [dependencies]
            # START: UDF dependencies
            {udf_toml}
            # END: UDF dependencies
        "},
    );
    recreate_file_with_content(&udf_cargo_toml_path, &udf_cargo_toml_content).await?;

    ///////////////////////
    // PHASE 2: WORKSPACE
    //
    // (1) Copy over the modified extracted crates
    // (2) Generate the workspace Cargo.toml which targets the specific pipeline
    // (3) Copy over the Cargo.lock

    // Create the crates directory if it does not exist
    let crates_dir = workspace_dir.join("crates");
    create_dir_if_not_exists(&crates_dir).await?;

    // Copy over the content of the crates from the extracted archive
    for (source_crate_path, crate_name) in list_crates {
        let target_crate_path = crates_dir.join(&crate_name);
        create_dir_if_not_exists(&target_crate_path).await?;
        create_dir_if_not_exists(&target_crate_path.join("src")).await?;

        // Crate base: src/, Cargo.toml, crates.json
        let base_content = if crate_name.ends_with("_main") {
            vec![("src", false), ("Cargo.toml", true), ("crates.json", true)]
        } else {
            vec![("src", false), ("Cargo.toml", true)]
        };
        DirectoryContent::new(&source_crate_path)
            .await?
            .validate(&base_content)?;
        DirectoryContent::new(&target_crate_path)
            .await?
            .keep(
                &base_content,
                &vec![("stdout.log", true), ("stderr.log", true)],
            )
            .await?;

        // Crate base: copy files (src/ is the only directory)
        for (filename, is_file) in base_content {
            assert!(is_file || filename == "src");
            if is_file {
                copy_file_if_checksum_differs(
                    &source_crate_path.join(filename),
                    &target_crate_path.join(filename),
                )
                .await?;
            }
        }

        // Crate src/: main.rs, lib.rs, udf.rs, stubs.rs
        let src_content = if crate_name.ends_with("_main") {
            vec![("main.rs", true)]
        } else if crate_name.ends_with("_globals") {
            vec![("lib.rs", true), ("udf.rs", true), ("stubs.rs", true)]
        } else {
            vec![("lib.rs", true)]
        };
        DirectoryContent::new(&source_crate_path.join("src"))
            .await?
            .validate(&src_content)?;
        DirectoryContent::new(&target_crate_path.join("src"))
            .await?
            .keep(&src_content, &vec![])
            .await?;

        // Crate src/: copy content (should only be files)
        for (filename, is_file) in src_content {
            assert!(is_file);
            copy_file_if_checksum_differs(
                &source_crate_path.join("src").join(filename),
                &target_crate_path.join("src").join(filename),
            )
            .await?;
        }
    }

    // Sources: config.compiler_working_directory
    // ---------------------
    // Make sure the runtime version is checked out.
    let runtime_sources = requested_runtime_version.runtime_sources(config);
    if !requested_runtime_version.is_platform() && !requested_runtime_version.is_gen2() {
        let repo_location = PathBuf::from(&runtime_sources);
        checkout_runtime_version(
            &repo_location,
            requested_runtime_version,
            &PathBuf::from(&config.dbsp_override_path),
        )
        .await?;
    };

    // Workspace: Cargo.toml
    let cargo_toml_source_path = extract_dir.join("Cargo.toml");
    let cargo_toml_target_path = workspace_dir.join("Cargo.toml");
    copy_file(&cargo_toml_source_path, &cargo_toml_target_path).await?;

    // Workspace: Cargo.lock
    // ---------------------
    // Contains all the (indirect and direct) dependencies of the crates besides UDF.
    // The original is copied over each time such that the starting point is the same.
    if requested_runtime_version.is_platform() || requested_runtime_version.is_gen2() {
        let cargo_lock_source_path = Path::new(&config.compilation_cargo_lock_path);
        let cargo_lock_target_path = workspace_dir.join("Cargo.lock");
        copy_file(cargo_lock_source_path, &cargo_lock_target_path).await?;
    } else if has_unstable_feature("runtime_version") && !requested_runtime_version.is_platform() {
        let cargo_lock_source_path = Path::new(&runtime_sources).join("Cargo.lock");
        let cargo_lock_target_path = workspace_dir.join("Cargo.lock");
        copy_file(&cargo_lock_source_path, &cargo_lock_target_path).await?;
    }

    // Remove temporary extraction directory
    fs::remove_dir_all(&extract_dir).await.map_err(|e| {
        UtilError::IoError(format!("removing directory '{}'", extract_dir.display()), e)
    })?;

    Ok(())
}

/// Whether `static-connectors` of the runtime at `runtime_sources` declares the `fips`
/// feature. Cargo fails a build that requests a feature the runtime lacks.
async fn runtime_has_fips_feature(runtime_sources: &Path) -> Result<bool, RustCompilationError> {
    let manifest_path = runtime_sources.join("crates/static-connectors/Cargo.toml");
    let manifest = match tokio::fs::read_to_string(&manifest_path).await {
        Ok(manifest) => manifest,
        // Runtimes from before `static-connectors`.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => {
            return Err(RustCompilationError::SystemError(format!(
                "Unable to read '{}': {e}",
                manifest_path.display()
            )));
        }
    };
    let manifest: toml::Table = manifest.parse().map_err(|e| {
        RustCompilationError::SystemError(format!(
            "Unable to parse '{}': {e}",
            manifest_path.display()
        ))
    })?;
    Ok(manifest
        .get("features")
        .and_then(|features| features.get("fips"))
        .is_some())
}

/// The cargo features that the pipeline build requests from the runtime at `runtime_sources`.
///
/// Enterprise pipelines run their cryptography on the FIPS module when the compiler does.
/// Only the Enterprise images ship the module for pipelines: the OSS images build this
/// binary with `fips`, but their pipelines compile without the module. Runtimes from
/// before the split of `fips` from `feldera-enterprise` either lack the feature or turn it
/// on through `feldera-enterprise`.
async fn pipeline_cargo_features(
    runtime_sources: &Path,
) -> Result<Vec<&'static str>, RustCompilationError> {
    let is_enterprise_fips_build = cfg!(all(feature = "feldera-enterprise", feature = "fips"));
    if is_enterprise_fips_build && runtime_has_fips_feature(runtime_sources).await? {
        return Ok(vec!["static-connectors/fips"]);
    }
    Ok(Vec::new())
}

/// Calls the compiler on the project with the provided source checksum and using the compilation profile.
#[allow(clippy::too_many_arguments)]
async fn call_compiler(
    common_config: &CommonConfig,
    db: Option<Arc<StoragePostgres>>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    pipeline_name: Option<String>,
    program_version: Version,
    config: &CompilerConfig,
    source_checksum: &str,
    profile: &CompilationProfile,
    runtime_selector: &RuntimeSelector,
    program_info: &PipelineConfigProgramInfo,
) -> Result<(RustCompilationInfo, String, usize, String), RustCompilationError> {
    // Workspace directory
    let workspace_dir = config.working_dir().join("rust-compilation");
    if !workspace_dir.is_dir() {
        return Err(RustCompilationError::SystemError(format!(
            "Expected {} to be a directory and exist, but it is or does not",
            workspace_dir.display()
        )));
    }

    // Pipeline main crate directory
    let pipeline_main_crate_dir = workspace_dir
        .join("crates")
        .join(crate_name_pipeline_main(pipeline_id));
    if !pipeline_main_crate_dir.is_dir() {
        return Err(RustCompilationError::SystemError(format!(
            "Expected {} to be a directory and exist, but it is or does not",
            pipeline_main_crate_dir.display()
        )));
    }

    let pipeline_name_for_log = pipeline_name.unwrap_or_else(|| "N/A".to_string());

    // Formulate command
    let mut command = cargo_command_with_minimal_env()?;
    // An explicit build target keeps RUSTFLAGS away from build scripts and
    // proc macros, which instrumentation flags (e.g., sanitizer coverage)
    // would otherwise fail to link.
    if let Some(cargo_build_target) = std::env::var_os("CARGO_BUILD_TARGET") {
        command.env("CARGO_BUILD_TARGET", cargo_build_target);
    }

    command.env("FELDERA_PLATFORM_VERSION", &common_config.platform_version);
    // The platform's own runtime has the platform version; an override is a tag or SHA
    let runtime_version = if runtime_selector.is_platform() {
        common_config.platform_version.clone()
    } else {
        runtime_selector.to_string()
    };
    command.env("FELDERA_RUNTIME_VERSION", runtime_version);
    if !runtime_selector.is_platform() {
        command.env(
            "FELDERA_RUNTIME_OVERRIDE",
            resolve_runtime_sha(runtime_selector, config).await?,
        );
    }
    set_pipeline_rustflags(&mut command);
    command
        .current_dir(&workspace_dir)
        .arg("build")
        .arg("--workspace")
        .arg("--profile")
        .arg(profile.to_string())
        // rustc diagnostics as JSON on stdout; `human` cannot be combined with `json`.
        .arg("--message-format=json");
    for feature in
        pipeline_cargo_features(Path::new(&runtime_selector.runtime_sources(config))).await?
    {
        command.arg("--features").arg(feature);
    }

    let compilation_info = run_cargo_build(
        command,
        &pipeline_main_crate_dir.join("stdout.log"),
        &pipeline_main_crate_dir.join("stderr.log"),
        db,
        tenant_id,
        pipeline_id,
        &pipeline_name_for_log,
        program_version,
    )
    .await?;

    let source_file_path =
        cargo_profile_dir(&workspace_dir, profile).join(crate_name_pipeline_main(pipeline_id));
    if !source_file_path.is_file() {
        return Err(RustCompilationError::SystemError(format!(
            "Rust compilation was successful but no binary was generated at '{}'",
            source_file_path.display()
        )));
    }
    let (binary_integrity_checksum, binary_size, program_info_integrity_checksum) =
        deliver_compilation_output(
            common_config,
            config,
            pipeline_id,
            program_version,
            source_checksum,
            &source_file_path,
            program_info,
        )
        .await?;
    Ok((
        compilation_info,
        binary_integrity_checksum,
        binary_size,
        program_info_integrity_checksum,
    ))
}

/// Stops the libgcc unwinder from looping forever on aarch64 Linux (llvm/llvm-project#250323).
const AARCH64_LINUX_RUSTFLAGS: [&str; 2] = ["-C", "llvm-args=-tail-dup-placement=false"];

/// Sets the rustflags of a pipeline or UDF build: the manager's `RUSTFLAGS`, plus the fix on
/// aarch64 Linux.
pub(super) fn set_pipeline_rustflags(command: &mut Command) {
    set_rustflags(
        command,
        std::env::var_os("RUSTFLAGS"),
        cfg!(all(target_arch = "aarch64", target_os = "linux")),
    );
}

fn set_rustflags(command: &mut Command, rustflags: Option<OsString>, aarch64_linux: bool) {
    match rustflags {
        Some(mut rustflags) => {
            if aarch64_linux {
                if !rustflags.is_empty() {
                    rustflags.push(" ");
                }
                rustflags.push(AARCH64_LINUX_RUSTFLAGS.join(" "));
            }
            command.env("RUSTFLAGS", rustflags);
        }
        // `RUSTFLAGS` would drop all config file rustflags. `--config` keeps the `target.*` ones
        // but not `build.rustflags`.
        None if aarch64_linux => {
            command
                .arg("--config")
                .arg(rustflags_config_arg("aarch64", "linux"));
        }
        None => {}
    }
}

/// A `--config` value that adds the fix to builds for `target_arch` and `target_os`.
fn rustflags_config_arg(target_arch: &str, target_os: &str) -> String {
    format!(
        r#"target.'cfg(all(target_arch = "{target_arch}", target_os = "{target_os}"))'.rustflags = {AARCH64_LINUX_RUSTFLAGS:?}"#
    )
}

/// AWS variables that `cargo` inherits so that sccache can assume the IRSA role of the pod.
///
/// sccache reads the role and the token file only from the environment. None of these
/// variables is a credential, and a build script can already read the same values from
/// the AWS config file. Never add a variable that holds a key or a token.
const SCCACHE_AWS_ENV_VARS: [&str; 5] = [
    "AWS_PROFILE",
    "AWS_ROLE_ARN",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_REGION",
    "AWS_STS_REGIONAL_ENDPOINTS",
];

/// Returns the variables of `env` that `cargo` inherits for sccache.
fn sccache_env_vars(env: impl Iterator<Item = (String, String)>) -> Vec<(String, String)> {
    env.filter(|(name, _)| {
        name.starts_with("SCCACHE") || SCCACHE_AWS_ENV_VARS.contains(&name.as_str())
    })
    .collect()
}

/// A `cargo` command whose environment holds only what a build needs.
///
/// By default, the command inherits all environment variables
/// from the originating process. This is fine when the compiler
/// server is run directly using its executable, but in the case
/// of being run from source using `cargo run`, this will result
/// in all kinds of cargo-related environment variables being set
/// such as `CARGO_PKG_VERSION`. This can cause unnecessary
/// recompilation for some dependency crates if they use
/// for example `cargo::rerun-if-env-changed=CARGO_PKG_VERSION`
/// in their build.rs, even if the actual `CARGO_PKG_VERSION`
/// they read does not change (as it is overwritten by cargo).
///
/// Only a select number of environment variables are inherited
/// explicitly. All other inherited environment variables are cleared.
pub(super) fn cargo_command_with_minimal_env() -> Result<Command, RustCompilationError> {
    let env_path = std::env::var_os("PATH").ok_or(RustCompilationError::SystemError(
        "The PATH environment variable is not set, which is needed to locate `cargo`".to_string(),
    ))?;

    let mut command = Command::new("cargo");

    let inherited_env_vars = sccache_env_vars(std::env::vars());

    command.env_clear();
    command.env("PATH", env_path);

    if let Some(rustc_wrapper) = std::env::var_os("RUSTC_WRAPPER") {
        command.env("RUSTC_WRAPPER", rustc_wrapper);
    }

    // Preserve CARGO_INCREMENTAL if set, to allow sccache to work properly.
    if let Some(cargo_incremental) = std::env::var_os("CARGO_INCREMENTAL") {
        command.env("CARGO_INCREMENTAL", cargo_incremental);
    }

    // The installed AWS-LC FIPS module, which pipelines then link instead of compiling
    // the module from source.
    if let Some(fips_module_dir) = std::env::var_os("AWS_LC_FIPS_SYS_SYSTEM_DIR") {
        command.env("AWS_LC_FIPS_SYS_SYSTEM_DIR", fips_module_dir);
    }

    // Other AWS variables stay out, so that a malicious build script cannot read
    // credentials from the environment.
    for (name, value) in inherited_env_vars {
        command.env(name, value);
    }

    // Set compiler stack size to 20MB (10x the default) to prevent
    // SIGSEGV when the compiler runs out of stack on large programs.
    command.env("RUST_MIN_STACK", "20971520");
    Ok(command)
}

/// Runs a `cargo build` with `--message-format=json` to completion with its stdout and
/// stderr captured in `stdout_file_path` and `stderr_file_path`, which must not exist yet.
/// While it runs, the pipeline is checked regularly, so that the build is canceled once the
/// pipeline no longer exists or its program is updated.
///
/// Returns the captured output when cargo succeeds, and a `RustError` carrying it when not.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_cargo_build(
    mut command: Command,
    stdout_file_path: &Path,
    stderr_file_path: &Path,
    db: Option<Arc<StoragePostgres>>,
    tenant_id: TenantId,
    pipeline_id: PipelineId,
    pipeline_name_for_log: &str,
    program_version: Version,
) -> Result<RustCompilationInfo, RustCompilationError> {
    let stdout_file = create_new_file(stdout_file_path).await?;
    let stderr_file = create_new_file(stderr_file_path).await?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.into_std().await))
        .stderr(Stdio::from(stderr_file.into_std().await))
        // Setting it to zero sets the process group ID to the PID.
        // This is done to be able to kill any subprocesses that are spawned.
        .process_group(0);

    // Start process
    let mut process = command.spawn().map_err(|e| {
        RustCompilationError::SystemError(
            UtilError::IoError("running 'cargo build'".to_string(), e).to_string(),
        )
    })?;

    // Retrieve process group ID and create a terminator
    // which ends the group when going out of scope.
    let Some(process_group) = process.id() else {
        return Err(RustCompilationError::SystemError(
            "unable to retrieve pid".to_string(),
        ));
    };
    let mut terminator = ProcessGroupTerminator::new("Rust compilation", process_group);

    // Wait for process to exit while regularly checking if the pipeline still exists
    // and has not had its program get updated
    let exit_status = loop {
        match process.try_wait() {
            Ok(exit_status) => match exit_status {
                None => {
                    if let Some(db) = db.clone() {
                        match db
                            .get_pipeline_by_id_for_monitoring(tenant_id, pipeline_id)
                            .await
                        {
                            Ok(pipeline) => {
                                if !pipeline.has_program_version(program_version) {
                                    return Err(RustCompilationError::Outdated);
                                }
                            }
                            Err(DBError::UnknownPipeline { .. }) => {
                                return Err(RustCompilationError::NoLongerExists);
                            }
                            Err(e) => {
                                error!(
                                    pipeline_id = %pipeline_id,
                                    pipeline = pipeline_name_for_log,
                                    "Rust compilation outdated check failed due to database error: {}",
                                    e.log_message()
                                )
                                // As preemption check failing is not fatal, compilation will continue
                            }
                        }
                    }
                }
                Some(exit_status) => break exit_status,
            },
            Err(e) => {
                return Err(RustCompilationError::SystemError(
                    UtilError::IoError("waiting for 'cargo build'".to_string(), e).to_string(),
                ));
            }
        }
        sleep(COMPILATION_CHECK_INTERVAL).await;
    };

    // Once the process has exited, it is no longer needed to terminate its process group
    terminator.cancel();

    // Check presence of exit status code
    let Some(exit_code) = exit_status.code() else {
        // No exit status code present because the process was terminated by a signal
        return Err(RustCompilationError::TerminatedBySignal);
    };

    // Parse JSON stdout into `messages`; leave `stdout` empty so FDA/Python do not print NDJSON.
    let stdout_json = read_file_content(stdout_file_path).await?;
    let stderr = read_file_content(stderr_file_path).await?;
    let compilation_info = RustCompilationInfo {
        exit_code,
        stdout: String::new(),
        stderr,
        messages: parse_cargo_json_messages(&stdout_json),
    };

    // Compilation is successful if the return exit code is present and zero
    if exit_status.success() {
        Ok(compilation_info)
    } else {
        Err(RustCompilationError::RustError(compilation_info))
    }
}

/// Directory cargo writes the artifacts of `profile` to. Cargo nests it under
/// the target triple when `CARGO_BUILD_TARGET` selects one explicitly.
pub(crate) fn cargo_profile_dir(workspace_dir: &Path, profile: &CompilationProfile) -> PathBuf {
    let target_dir = workspace_dir.join("target");
    let target_dir = match std::env::var_os("CARGO_BUILD_TARGET") {
        Some(target_triple) => target_dir.join(target_triple),
        None => target_dir,
    };
    target_dir.join(profile.to_target_folder())
}

/// Prebuilt binary named by `prebuilt_binary_key`, if the configuration has a
/// prebuilt binaries directory and it contains one.
async fn find_prebuilt_binary(
    config: &CompilerConfig,
    prebuilt_binary_key: &str,
) -> Option<PathBuf> {
    let prebuilt_binaries_directory = config.prebuilt_binaries_directory.as_ref()?;
    let prebuilt_binary_path = Path::new(prebuilt_binaries_directory).join(prebuilt_binary_key);
    match fs::metadata(&prebuilt_binary_path).await {
        Ok(metadata) if metadata.is_file() => Some(prebuilt_binary_path),
        _ => None,
    }
}

/// Delivers the pipeline binary at `binary_path` and the program info as the
/// compilation output of the program, returning the binary integrity checksum,
/// the binary size and the program info integrity checksum.
async fn deliver_compilation_output(
    common_config: &CommonConfig,
    config: &CompilerConfig,
    pipeline_id: PipelineId,
    program_version: Version,
    source_checksum: &str,
    binary_path: &Path,
    program_info: &PipelineConfigProgramInfo,
) -> Result<(String, usize, String), RustCompilationError> {
    let pipeline_binaries_dir = config
        .working_dir()
        .join("rust-compilation")
        .join("pipeline-binaries");
    create_dir_if_not_exists(&pipeline_binaries_dir).await?;
    let delivery_mode = FileDeliveryMode::from_config(config);

    let (binary_size, binary_integrity_checksum) = checksum_file(binary_path).await?;
    let binary_metadata = FileUploadMetadata {
        pipeline_id,
        program_version,
        source_checksum: source_checksum.to_string(),
        integrity_checksum: binary_integrity_checksum.clone(),
    };
    deliver_binary(
        common_config,
        &delivery_mode,
        binary_path,
        &binary_metadata,
        &pipeline_binaries_dir,
    )
    .await?;

    let program_info_str = serde_json::to_string(program_info).map_err(|e| {
        RustCompilationError::SystemError(format!("failed to serialize program info: {e}"))
    })?;
    let program_info_integrity_checksum = checksum_buffer(program_info_str.as_bytes()).await?;
    let program_info_metadata = FileUploadMetadata {
        pipeline_id,
        program_version,
        source_checksum: source_checksum.to_string(),
        integrity_checksum: program_info_integrity_checksum.clone(),
    };
    deliver_program_info(
        common_config,
        &delivery_mode,
        &program_info_str,
        &program_info_metadata,
        &pipeline_binaries_dir,
    )
    .await?;

    Ok((
        binary_integrity_checksum,
        binary_size,
        program_info_integrity_checksum,
    ))
}
/// Rust compilation cleanup possible error outcomes.
pub(crate) enum RustCompilationCleanupError {
    /// Database error occurred (e.g., lost connectivity).
    Database(DBError),
    /// Utility function problem occurred (e.g., I/O error)
    Utility(UtilError),
    /// The `target` directory was fully removed. If possible, this should result in a restart of
    /// the parent process that runs the Rust compiler such that it extracts any precompilation
    /// again.
    TargetCleared,
}

impl From<DBError> for RustCompilationCleanupError {
    fn from(value: DBError) -> Self {
        RustCompilationCleanupError::Database(value)
    }
}

impl From<UtilError> for RustCompilationCleanupError {
    fn from(value: UtilError) -> Self {
        RustCompilationCleanupError::Utility(value)
    }
}

impl std::fmt::Display for RustCompilationCleanupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RustCompilationCleanupError::Database(e) => write!(f, "database error occurred: {e}"),
            RustCompilationCleanupError::Utility(e) => write!(f, "utility error occurred: {e}"),
            RustCompilationCleanupError::TargetCleared => {
                write!(f, "target directory was cleared")
            }
        }
    }
}

/// Removes `target_dir` if the disk it resides on is used beyond
/// `THRESHOLD_COMPILATION_TARGET_CLEAR`. There is no cleaner way currently to more
/// fine-grained clean up old dependencies. Returns whether it was removed.
pub(super) async fn clear_target_dir_if_disk_full(target_dir: &Path) -> bool {
    if !target_dir.is_dir() {
        return false;
    }
    let Some(disk_space) = DiskSpace::new_from_path(target_dir) else {
        warn!(
            "Unable to determine disk space remaining: unable to find disk corresponding to '{}'",
            target_dir.display()
        );
        return false;
    };
    if disk_space.used_fraction >= THRESHOLD_COMPILATION_TARGET_CLEAR {
        error!(
            "Disk space status: {} / {} used ({:.1}%) exceeds clear threshold of {:.0}%",
            disk_space.used_byte,
            disk_space.total_byte,
            disk_space.used_fraction * 100.0,
            THRESHOLD_COMPILATION_TARGET_CLEAR * 100.0,
        );
        let target_dir_clone = target_dir.to_path_buf();
        let target_size_byte =
            tokio::task::spawn_blocking(move || fs_extra::dir::get_size(&target_dir_clone)).await;
        match target_size_byte {
            Ok(Ok(target_size_byte)) => {
                if target_size_byte < disk_space.total_byte / 20 {
                    error!(
                        "Not clearing `target` directory because its size ({target_size_byte} byte) is less than 5%. Please reduce disk usage in another way."
                    );
                    false
                } else {
                    error!(
                        "Removing `target` directory to make space (should clear up {target_size_byte} byte)..."
                    );
                    if let Err(e) = fs::remove_dir_all(target_dir).await {
                        error!("Unable to remove `target` directory to make space due to: {e}");
                        false
                    } else {
                        let new_disk_space = DiskSpace::new_from_path(target_dir);
                        if let Some(new_disk_space) = new_disk_space {
                            info!(
                                "New disk space status: {} / {} used ({:.1}%)",
                                new_disk_space.used_byte,
                                new_disk_space.total_byte,
                                new_disk_space.used_fraction * 100.0
                            );
                        } else {
                            error!("Unable to determine new disk space status");
                        }
                        true
                    }
                }
            }
            Ok(Err(e)) => {
                error!(
                    "Not clearing `target` directory because its size cannot be determined. Reduce disk usage in another way. Due to error: {e}"
                );
                false
            }
            Err(e) => {
                error!(
                    "Not clearing `target` directory because its size cannot be determined due to a thread join error: {e}"
                );
                false
            }
        }
    } else if disk_space.used_fraction >= THRESHOLD_COMPILATION_TARGET_WARNING {
        warn!(
            "Disk space status: {} / {} used ({:.1}%) exceeds warning threshold of {:.0}%",
            disk_space.used_byte,
            disk_space.total_byte,
            disk_space.used_fraction * 100.0,
            THRESHOLD_COMPILATION_TARGET_WARNING * 100.0,
        );
        false
    } else {
        info!(
            "Disk space status: {} / {} used ({:.1}%)",
            disk_space.used_byte,
            disk_space.total_byte,
            disk_space.used_fraction * 100.0
        );
        false
    }
}

/// Makes the cleanup decision based on the provided name of the file or directory.
fn decide_cleanup(
    name: &str,
    remainder_separator: Option<(bool, char)>,
    deletion: &[String],
) -> CleanupDecision {
    // Ignore anything which does not start with "feldera_pipe_" or "libfeldera_pipe_"
    if !name.starts_with("feldera_pipe_") && !name.starts_with("libfeldera_pipe_") {
        return CleanupDecision::Ignore;
    }

    // The checksum needs to be retrieved from the remainder
    let core_name = match remainder_separator {
        None => name,
        // The remainder split can either be required or optional.
        // If it is required, it will not return the entire remainder as default
        // if it cannot split the remainder by the separator.
        Some((required, separator)) => {
            let remainder_spl: Vec<&str> = name.splitn(2, separator).collect();
            if remainder_spl.len() == 2 {
                remainder_spl[0]
            } else if required {
                // If remainder is required for it to be considered,
                // it will be ignored as it doesn't match the criteria
                return CleanupDecision::Ignore;
            } else {
                name
            }
        }
    };

    // Final decision whether to keep or not is determined whether it is marked for deletion
    if deletion.contains(&core_name.to_string()) {
        CleanupDecision::Remove
    } else {
        CleanupDecision::Keep {
            motivation: core_name.to_string(),
        }
    }
}

/// Decides whether a file in the pipeline-binaries directory is kept,
/// removed, or ignored by the binaries cleanup.
/// The binary filenames cleanup must keep, one per program.
///
/// A program that is not yet `Success` is matched on a checksum-less prefix rather than
/// removed: its artifacts may be mid-delivery, and the checksums in its row describe no
/// artifact yet. Naming a file from an unsettled row would protect the wrong name and
/// collect the right one, so the exact name is used only once the program has settled.
fn valid_pipeline_binary_filenames(programs: &[PipelineProgramArtifacts]) -> Vec<String> {
    programs
        .iter()
        .map(|program| {
            let pipeline_id = &program.pipeline_id;
            let program_version = program.program_version;
            match (
                program.program_status,
                &program.program_binary_source_checksum,
                &program.program_binary_integrity_checksum,
            ) {
                (
                    ProgramStatus::Success,
                    Some(source_checksum),
                    Some(binary_integrity_checksum),
                ) => pipeline_binary_filename(
                    pipeline_id,
                    program_version,
                    source_checksum,
                    binary_integrity_checksum,
                ),
                _ => format!("pipeline_{pipeline_id}_v{program_version}_"),
            }
        })
        .collect()
}

/// The program-info filenames cleanup must keep, one per program.
fn valid_program_info_filenames(programs: &[PipelineProgramArtifacts]) -> Vec<String> {
    programs
        .iter()
        .map(|program| {
            let pipeline_id = &program.pipeline_id;
            let program_version = program.program_version;
            match (
                program.program_status,
                program.is_gen2,
                &program.program_binary_source_checksum,
                &program.program_info_integrity_checksum,
            ) {
                // A Gen-2 program names its program info by the program-info checksum on
                // both halves.
                (ProgramStatus::Success, true, _, Some(program_info_integrity_checksum)) => {
                    program_info_filename(
                        pipeline_id,
                        program_version,
                        program_info_integrity_checksum,
                        program_info_integrity_checksum,
                    )
                }
                (
                    ProgramStatus::Success,
                    false,
                    Some(source_checksum),
                    Some(program_info_integrity_checksum),
                ) => program_info_filename(
                    pipeline_id,
                    program_version,
                    source_checksum,
                    program_info_integrity_checksum,
                ),
                // Still compiling: the artifact may be mid-delivery and the row names no
                // artifact yet, so keep everything for this version.
                _ => format!("program_info_{pipeline_id}_v{program_version}_"),
            }
        })
        .collect()
}

fn decide_pipeline_binary_cleanup(
    filename: &str,
    metadata: Option<std::fs::Metadata>,
    valid_pipeline_binary_filenames: &[String],
    valid_program_info_filenames: &[String],
) -> CleanupDecision {
    // Temp upload files share the binary name prefixes, so they must
    // be decided before the prefix matches below would keep them.
    if filename.contains(".tmp-") {
        let is_stale_orphan = metadata
            .and_then(|metadata| metadata.modified().ok())
            .and_then(|modified_time| modified_time.elapsed().ok())
            .is_some_and(|age| age >= STALE_TEMP_UPLOAD_MAX_AGE);
        return if is_stale_orphan {
            CleanupDecision::Remove
        } else {
            // Keep rather than Ignore: an upload may still be writing this
            // file, and Ignore would warn on every cleanup pass.
            CleanupDecision::Keep {
                motivation: filename.to_string(),
            }
        };
    }
    if filename.starts_with("pipeline_") {
        if valid_pipeline_binary_filenames
            .iter()
            .any(|f| filename.starts_with(f))
        {
            CleanupDecision::Keep {
                motivation: filename.to_string(),
            }
        } else {
            CleanupDecision::Remove
        }
    } else if filename.starts_with("program_info_") {
        if valid_program_info_filenames
            .iter()
            .any(|f| filename.starts_with(f))
        {
            CleanupDecision::Keep {
                motivation: filename.to_string(),
            }
        } else {
            CleanupDecision::Remove
        }
    } else {
        CleanupDecision::Ignore
    }
}

/// Removes pipeline binaries and program info files that no longer correspond
/// to an existing pipeline program; only the latest version of each program is
/// retained. A row still `CompilingRust` has no checksums yet, so its files
/// are matched on a checksum-less prefix and retained.
pub(crate) async fn cleanup_pipeline_binaries(
    config: &CompilerConfig,
    db: Arc<StoragePostgres>,
) -> Result<(), RustCompilationCleanupError> {
    let pipeline_binaries_dir = config
        .working_dir()
        .join("rust-compilation")
        .join("pipeline-binaries");
    if !pipeline_binaries_dir.is_dir() {
        return Ok(());
    }

    // Retrieve existing pipeline programs
    // (pipeline_id, program_version, program_binary_source_checksum, program_binary_integrity_checksum, program_info_integrity_checksum)
    let existing_pipeline_programs = db.list_pipeline_programs_across_all_tenants().await?;

    // Clean up pipeline binaries
    // These are not subject to the retention period.
    let valid_pipeline_binary_filenames =
        valid_pipeline_binary_filenames(&existing_pipeline_programs);
    let valid_program_info_filenames = valid_program_info_filenames(&existing_pipeline_programs);

    cleanup_specific_files(
        "Rust compilation pipeline binaries",
        &pipeline_binaries_dir,
        Arc::new(move |filename: &str, metadata: Option<std::fs::Metadata>| {
            decide_pipeline_binary_cleanup(
                filename,
                metadata,
                &valid_pipeline_binary_filenames,
                &valid_program_info_filenames,
            )
        }),
        true,
        true,
    )
    .await?;

    Ok(())
}

/// Cleans up the Rust compilation working directory by removing binaries and compilation artifacts.
/// If the working directory `target` directory is about to become full (due to old dependencies),
/// it will be fully cleared. Otherwise, it will only clear compilation artifacts of pipeline
/// programs that no longer exist.
async fn cleanup_rust_compilation(
    config: &CompilerConfig,
    db: Arc<StoragePostgres>,
) -> Result<(), RustCompilationCleanupError> {
    trace!("Performing Rust cleanup...");

    // The Gen-2 UDF workspace lies outside the Rust compilation directory, which may not
    // exist yet when it does.
    cleanup_gen2_udf_compilation(config, db.clone()).await?;

    // Rust compilation directory
    let rust_compilation_dir = config.working_dir().join("rust-compilation");
    if !rust_compilation_dir.exists() {
        return Ok(());
    }

    ///////////////////////////////
    // PHASE 1: PIPELINE BINARIES
    cleanup_pipeline_binaries(config, db.clone()).await?;

    ///////////////////////////////////
    // PHASE 2: COMPILATION ARTIFACTS
    // Remove the artifacts used during compilation itself, notably
    // the crates and the corresponding files in the target directories.

    // Retrieve all existing pipeline identifiers
    let existing_pipeline_ids: Vec<PipelineId> = db
        .list_pipeline_ids_across_all_tenants()
        .await?
        .into_iter()
        .map(|(_, pipeline_id)| pipeline_id)
        .collect();

    // Location of the cleanup state file
    let cleanup_state_file_path = rust_compilation_dir.join("target_cleanup.json");

    // Attempt to read cleanup state from file.
    // If it fails, an error is written to log and the cleanup state is wiped.
    // The wipe means that all retention expirations will be reset.
    // The cleanup state includes the artifact names that are planned
    // to be deleted: "<crate>" and "lib<crate>".
    let mut cleanup_state: BTreeMap<String, SystemTime> =
        match read_file_content(&cleanup_state_file_path).await {
            Ok(content) => serde_json::from_str(&content).unwrap_or_else(|e| {
                error!("Unable to deserialize cleanup state due to: {e}");
                BTreeMap::new()
            }),
            Err(e) => {
                if !cleanup_state_file_path.exists() {
                    debug!(
                        "Cleanup state file does not yet exist -- \
                        it will be created at the end of the first cleanup cycle"
                    );
                } else {
                    error!("Unable to read cleanup state file due to: {e}");
                }
                BTreeMap::new()
            }
        };

    // Determine all the crates and their artifact names that are currently in use
    let mut crates_in_use: HashSet<String> = HashSet::new();
    let mut artifacts_in_use: HashSet<String> = HashSet::new();
    let existing_main_crates: Vec<String> = existing_pipeline_ids
        .iter()
        .map(|pipeline_id| crate_name_pipeline_main(*pipeline_id))
        .collect();
    for main_crate_name in existing_main_crates {
        let path_crates_json = rust_compilation_dir
            .join("crates")
            .join(main_crate_name)
            .join("crates.json");
        // Inability to read the `crates.json` occurs if:
        // - The pipeline has not yet been Rust compiled
        // - The Rust compilation preparation was interrupted
        //   before it could be written fully
        //
        // In either case, the crates uniquely belonging to it will not
        // be marked as in-use and thus any of its artifacts will be marked
        // for deletion.
        let content_crates_json = read_file_content(&path_crates_json)
            .await
            .unwrap_or_else(|e| {
                trace!(
                    "Could not read '{}' due to: {e}",
                    path_crates_json.display()
                );
                "[]".to_string()
            });
        let crates_json: Vec<String> =
            serde_json::from_str(&content_crates_json).unwrap_or_else(|e| {
                warn!(
                    "Could not convert '{}' to JSON due to: {e}",
                    content_crates_json
                );
                vec![]
            });
        for crate_name in crates_json {
            crates_in_use.insert(crate_name.clone());
            artifacts_in_use.insert(crate_name.clone());
            artifacts_in_use.insert(format!("lib{crate_name}"));
        }
    }
    debug!(
        "Rust compilation cleanup: there are {} crates listed as in use (thus {} artifacts in use)",
        crates_in_use.len(),
        artifacts_in_use.len()
    );

    // Current timestamp at which the cleanup takes place
    let current_timestamp = SystemTime::now();

    // Remove any artifact which is in use again
    for artifact_name in &artifacts_in_use {
        if cleanup_state.remove(artifact_name).is_some() {
            trace!("Rust compilation cleanup: artifact '{artifact_name}' is in use again")
        }
    }

    // The ones that have been marked longer ago than the retention period will be deleted
    let mut deletion = HashSet::<String>::new();
    for (artifact_name, expiration) in cleanup_state.iter() {
        if current_timestamp
            .duration_since(*expiration)
            .is_ok_and(|duration| duration >= CLEANUP_RETENTION)
        {
            deletion.insert(artifact_name.clone());
            trace!(
                "Rust compilation cleanup: retention for artifact '{}' has expired -- marked for deletion",
                artifact_name
            );
        }
    }
    let deletion: Vec<String> = deletion.into_iter().collect();

    // All found artifacts during the decisions, which is used later to update the cleanup state
    let mut found = Vec::<String>::new();

    // (1) Clean up crates directories
    let crates_dir = rust_compilation_dir.join("crates");
    if crates_dir.is_dir() {
        let deletion_clone = deletion.clone();
        found.append(
            &mut cleanup_specific_directories(
                "Rust compilation crates",
                &crates_dir,
                Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                    decide_cleanup(name, None, &deletion_clone)
                }),
                true,
                false,
            )
            .await?,
        );
    }

    // (2) If the disk that the target directory resides on has reached a certain threshold
    //     the entire target directory will get removed.
    let removed_target_dir = has_unstable_feature("rust_compiler_full_cleanup")
        && clear_target_dir_if_disk_full(&rust_compilation_dir.join("target")).await;

    // (3) For each possible compilation profile, clean up their target artifacts
    for profile in [
        CompilationProfile::Dev,
        CompilationProfile::Unoptimized,
        CompilationProfile::Optimized,
    ] {
        let target_profile_folder = profile.to_target_folder();
        let target_subdir = cargo_profile_dir(&rust_compilation_dir, &profile);
        if target_subdir.is_dir() {
            // target/<folder>: "<artifact name>.<other>" or else "<artifact name>"
            let deletion_clone = deletion.clone();
            found.append(
                &mut cleanup_specific_files(
                    &format!("Rust compilation target/{target_profile_folder}/"),
                    &target_subdir,
                    Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                        decide_cleanup(name, Some((false, '.')), &deletion_clone)
                    }),
                    false,
                    false,
                )
                .await?,
            );

            // target/<folder>/deps: "<artifact name>-<other>"
            let deps_dir = target_subdir.join("deps");
            if deps_dir.is_dir() {
                let deletion_clone = deletion.clone();
                found.append(
                    &mut cleanup_specific_files(
                        &format!("Rust compilation target/{target_profile_folder}/deps"),
                        &deps_dir,
                        Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                            decide_cleanup(name, Some((true, '-')), &deletion_clone)
                        }),
                        false,
                        false,
                    )
                    .await?,
                );
            }

            // target/<folder>/.fingerprint: "<artifact name>-<other>"
            let fingerprint_dir = target_subdir.join(".fingerprint");
            if fingerprint_dir.is_dir() {
                let deletion_clone = deletion.clone();
                found.append(
                    &mut cleanup_specific_directories(
                        &format!("Rust compilation target/{target_profile_folder}/.fingerprint"),
                        &fingerprint_dir,
                        Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                            decide_cleanup(name, Some((true, '-')), &deletion_clone)
                        }),
                        false,
                        false,
                    )
                    .await?,
                );
            }

            // target/<folder>/incremental: "<artifact name>-<other>"
            let incremental_dir = target_subdir.join("incremental");
            if incremental_dir.is_dir() {
                let deletion_clone = deletion.clone();
                found.append(
                    &mut cleanup_specific_directories(
                        &format!("Rust compilation target/{target_profile_folder}/incremental"),
                        &incremental_dir,
                        Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                            decide_cleanup(name, Some((true, '-')), &deletion_clone)
                        }),
                        false,
                        false,
                    )
                    .await?,
                );
            }

            // target/<folder>/build: "<artifact name>" since Cargo 1.100, which keeps all
            // intermediate artifacts of a package there. Earlier versions keep only the
            // build script output there, as "<artifact name>-<other>".
            let build_dir = target_subdir.join("build");
            if build_dir.is_dir() {
                let deletion_clone = deletion.clone();
                found.append(
                    &mut cleanup_specific_directories(
                        &format!("Rust compilation target/{target_profile_folder}/build"),
                        &build_dir,
                        Arc::new(move |name: &str, _metadata: Option<std::fs::Metadata>| {
                            decide_cleanup(name, Some((false, '-')), &deletion_clone)
                        }),
                        false,
                        false,
                    )
                    .await?,
                );
            }
        }
    }

    // Any artifact name that was found which:
    // (1) is not an artifact in use
    // (2) AND is not already in the cleanup state
    // ... will be added to the cleanup state.
    let found = HashSet::<String>::from_iter(found);
    for artifact_name in found.iter() {
        if !artifacts_in_use.contains(artifact_name) && !cleanup_state.contains_key(artifact_name) {
            let expiration = Timestamp::try_from(current_timestamp + CLEANUP_RETENTION)
                .expect("the clock is before the year 9999");
            trace!(
                "Rust compilation cleanup: artifact '{}' will be deleted some time after retention expires (currently: {})",
                artifact_name,
                DateTime::from(expiration).format("%Y-%m-%d %H:%M:%S")
            );
            cleanup_state.insert(artifact_name.clone(), current_timestamp);
        }
    }

    // Remove any artifact in the cleanup state which is no longer found
    let mut artifacts_removed: u64 = 0;
    for artifact_name in cleanup_state.clone().keys() {
        if !found.contains(artifact_name) {
            artifacts_removed += 1;
            cleanup_state.remove(artifact_name);
        }
    }
    if artifacts_removed > 0 {
        info!(
            "Rust compilation cleanup: removed {artifacts_removed} artifacts; {} artifacts remain",
            found.len()
        );
    }

    // Attempt to write cleanup state to file.
    // If it fails, an error is written to log and the cleanup state changes will be lost.
    // The changes being lost means that new retention expirations are not set, and old ones remain.
    match serde_json::to_string_pretty(&cleanup_state) {
        Ok(s) => match recreate_file_with_content(&cleanup_state_file_path, &s).await {
            Ok(()) => {}
            Err(e) => error!("Unable to write cleanup state to file due to: {e}"),
        },
        Err(e) => error!("Unable to serialize cleanup state due to: {e}"),
    }

    // Result on what to do next
    if removed_target_dir {
        Err(RustCompilationCleanupError::TargetCleared)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use crate::auth::TenantRecord;
    use crate::compiler::rust_compiler::prepare_workspace;
    use crate::compiler::rust_compiler::{
        AARCH64_LINUX_RUSTFLAGS, rustflags_config_arg, set_rustflags,
    };
    use crate::compiler::rust_compiler::{RustCompilationError, perform_rust_compilation};
    use crate::compiler::rust_compiler::{
        STALE_TEMP_UPLOAD_MAX_AGE, calculate_source_checksum, decide_cleanup,
        decide_pipeline_binary_cleanup, is_permanent_upload_rejection, pipeline_binary_filename,
        pipeline_cargo_features, program_info_filename, runtime_has_fips_feature, sccache_env_vars,
        sccache_message, valid_pipeline_binary_filenames, valid_program_info_filenames,
    };
    use crate::compiler::test::{CompilerTest, list_content_as_sorted_names};
    use crate::compiler::util::{
        CleanupDecision, crate_name_pipeline_globals, crate_name_pipeline_main, read_file_content,
    };
    use crate::db::types::pipeline::PipelineId;
    use crate::db::types::program::{
        CompilationProfile, PipelineProgramArtifacts, ProgramStatus, RUST_UDFS_NOT_ALLOWED,
        RuntimeSelector, RustCompilationInfo,
    };
    use crate::db::types::utils::validate_program_info;
    use crate::db::types::version::Version;
    use std::collections::HashSet;
    use std::path::Path;

    /// Only a runtime whose `static-connectors` declares `fips` gets the feature requested.
    #[tokio::test]
    async fn runtime_fips_feature_follows_static_connectors_manifest() {
        let runtime = tempfile::tempdir().unwrap();
        assert!(!runtime_has_fips_feature(runtime.path()).await.unwrap());

        let manifest_dir = runtime.path().join("crates/static-connectors");
        tokio::fs::create_dir_all(&manifest_dir).await.unwrap();
        let manifest = manifest_dir.join("Cargo.toml");
        tokio::fs::write(&manifest, "[features]\nfeldera-enterprise = []\n")
            .await
            .unwrap();
        assert!(!runtime_has_fips_feature(runtime.path()).await.unwrap());

        tokio::fs::write(&manifest, "[features]\nfips = [\"dbsp_connectors/fips\"]\n")
            .await
            .unwrap();
        assert!(runtime_has_fips_feature(runtime.path()).await.unwrap());
    }

    /// The platform runtime builds pipelines on the FIPS module.
    #[tokio::test]
    async fn platform_runtime_has_fips_feature() {
        let repository_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        assert!(runtime_has_fips_feature(&repository_root).await.unwrap());
    }

    /// Only an Enterprise build with `fips` requests the FIPS module for pipelines; an OSS
    /// build with `fips` does not.
    #[tokio::test]
    async fn pipeline_fips_module_needs_enterprise_and_fips() {
        let repository_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let features = pipeline_cargo_features(&repository_root).await.unwrap();
        let is_enterprise_fips_build = cfg!(all(feature = "feldera-enterprise", feature = "fips"));
        assert_eq!(
            features == ["static-connectors/fips"],
            is_enterprise_fips_build,
            "{features:?}"
        );
    }

    /// A pipeline with Rust UDFs fails to compile when the instance does not allow them.
    #[tokio::test]
    async fn rust_udfs_refused_when_not_allowed() {
        let mut test = CompilerTest::new().await;
        test.common_config.allow_rust_udfs = false;
        let result = perform_rust_compilation(
            &test.common_config,
            &test.compiler_config,
            None,
            TenantRecord::default().id,
            PipelineId(uuid::Uuid::now_v7()),
            None,
            &test.common_config.platform_version,
            Version(1),
            &serde_json::json!({}),
            &None,
            "pub fn f() {}",
            "",
        )
        .await;
        let Err(RustCompilationError::RustError(info)) = result else {
            panic!("expected a Rust compilation error");
        };
        assert_eq!(info.stderr, RUST_UDFS_NOT_ALLOWED);
    }

    /// Tests that cargo inherits the variables that sccache needs for IRSA, and no
    /// AWS credentials.
    #[test]
    fn cargo_inherits_irsa_variables_but_no_credentials() {
        let env = [
            ("HOME", "/home/ubuntu"),
            ("SCCACHE_IDLE_TIMEOUT", "0"),
            ("AWS_PROFILE", "sccache"),
            ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/compiler"),
            ("AWS_WEB_IDENTITY_TOKEN_FILE", "/var/run/secrets/token"),
            ("AWS_REGION", "us-east-1"),
            ("AWS_STS_REGIONAL_ENDPOINTS", "regional"),
            ("AWS_ACCESS_KEY_ID", "key-id"),
            ("AWS_SECRET_ACCESS_KEY", "key"),
            ("AWS_SESSION_TOKEN", "token"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()));
        let inherited_names: Vec<String> = sccache_env_vars(env.into_iter())
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(
            inherited_names,
            [
                "SCCACHE_IDLE_TIMEOUT",
                "AWS_PROFILE",
                "AWS_ROLE_ARN",
                "AWS_WEB_IDENTITY_TOKEN_FILE",
                "AWS_REGION",
                "AWS_STS_REGIONAL_ENDPOINTS",
            ]
        );
    }

    /// The rustflags a build gets: (`RUSTFLAGS`, cargo arguments).
    fn rustflags_of(rustflags: Option<&str>, aarch64_linux: bool) -> (Option<String>, Vec<String>) {
        let mut command = tokio::process::Command::new("cargo");
        set_rustflags(&mut command, rustflags.map(Into::into), aarch64_linux);
        let command = command.as_std();
        let env = command
            .get_envs()
            .find(|(name, _)| *name == "RUSTFLAGS")
            .and_then(|(_, value)| value)
            .map(|value| value.to_string_lossy().into_owned());
        let args = command
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        (env, args)
    }

    /// Only aarch64 Linux builds get the unwind fix. It extends `RUSTFLAGS` when the manager
    /// has it, and otherwise comes through `--config`, which keeps cargo config file rustflags.
    #[test]
    fn rustflags_add_the_unwind_fix_on_aarch64_linux() {
        let mold = "-C link-arg=-fuse-ld=mold";
        let fix = "-C llvm-args=-tail-dup-placement=false";
        assert_eq!(
            rustflags_of(Some(mold), true),
            (Some(format!("{mold} {fix}")), vec![])
        );
        assert_eq!(
            rustflags_of(None, true),
            (
                None,
                vec![
                    "--config".to_string(),
                    r#"target.'cfg(all(target_arch = "aarch64", target_os = "linux"))'.rustflags = ["-C", "llvm-args=-tail-dup-placement=false"]"#
                        .to_string()
                ]
            )
        );
        assert_eq!(
            rustflags_of(Some(mold), false),
            (Some(mold.to_string()), vec![])
        );
        assert_eq!(rustflags_of(None, false), (None, vec![]));
    }

    /// The `--config` argument, with the host in its `cfg`, makes cargo pass the fix to rustc.
    #[test]
    fn config_arg_passes_the_fix_to_rustc() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("Cargo.toml"),
            "[package]\nname = \"t\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
        )
        .unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/lib.rs"), "").unwrap();
        let output = std::process::Command::new("cargo")
            .arg("--config")
            .arg(rustflags_config_arg(
                std::env::consts::ARCH,
                std::env::consts::OS,
            ))
            .args(["check", "--offline", "-v"])
            .current_dir(dir.path())
            .env("CARGO_TARGET_DIR", dir.path().join("target"))
            .env_remove("RUSTFLAGS")
            .env_remove("CARGO_ENCODED_RUSTFLAGS")
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{stderr}");
        assert!(stderr.contains("-tail-dup-placement=false"), "{stderr}");
    }

    /// Fails when the toolchain no longer knows the flag, which would break every aarch64 build.
    #[test]
    fn rustc_accepts_the_aarch64_linux_rustflags() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("lib.rs");
        std::fs::write(&source, "pub fn f() {}").unwrap();
        let output = std::process::Command::new("rustc")
            .args(AARCH64_LINUX_RUSTFLAGS)
            .args(["--crate-type=lib", "--emit=obj", "--out-dir"])
            .arg(dir.path())
            .arg(&source)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    /// Tests that sccache's report is picked out of real `cargo build` output, that the
    /// diagnostics quoting the user's program are left out of it, and that a compilation
    /// failing for the user's own reasons yields nothing.
    #[test]
    fn extract_sccache_message() {
        // Captured from `cargo build` with RUSTC_WRAPPER=sccache and a config sccache
        // rejects. Cargo echoes the failing subprocess stderr below `--- stderr`.
        let bad_config = RustCompilationInfo::from_process_output_streams(
            101,
            "".to_string(),
            indoc::indoc! {r#"
                error: process didn't exit successfully: `sccache /rustc -vV` (exit status: 2)
                --- stderr
                sccache: error: Failed to load config file
                sccache: caused by: TOML parse error at line 4, column 1
                  |
                4 | server_side_encryption_bogus = true
                  | ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                unknown field `server_side_encryption_bogus`
            "#}
            .to_string(),
        );
        assert_eq!(
            sccache_message(&bad_config).as_deref(),
            Some(indoc::indoc! {r#"
                sccache: error: Failed to load config file
                sccache: caused by: TOML parse error at line 4, column 1
                  |
                4 | server_side_encryption_bogus = true
                  | ^^^^^^^^^^^^^^^^^^^^^^^^^^^^
                unknown field `server_side_encryption_bogus`"#})
        );

        // Same, with an unreachable S3 endpoint: sccache checks the bucket at startup, so
        // its message continues past a blank line into a context block.
        let unreachable_bucket = RustCompilationInfo::from_process_output_streams(
            101,
            "".to_string(),
            indoc::indoc! {r#"
                error: process didn't exit successfully: `sccache /rustc -vV` (exit status: 2)
                --- stderr
                sccache: error: Server startup failed: cache storage failed to read

                Context:
                   url: http://minio:9000/sccache-bucket/sccache/.sccache_check
                   service: s3
            "#}
            .to_string(),
        );
        assert_eq!(
            sccache_message(&unreachable_bucket).as_deref(),
            Some(indoc::indoc! {r#"
                sccache: error: Server startup failed: cache storage failed to read

                Context:
                   url: http://minio:9000/sccache-bucket/sccache/.sccache_check
                   service: s3"#})
        );

        // The user's program must stay out of the compiler server log: cargo diagnostics
        // quote its source, and they start where sccache's message ends.
        let sccache_and_user_error = RustCompilationInfo::from_process_output_streams(
            101,
            "".to_string(),
            indoc::indoc! {r#"
                sccache: warning: failed to read from cache
                error[E0433]: failed to resolve: use of undeclared crate or module `chrnoo`
                 --> src/udf.rs:3:5
                  |
                3 |     chrnoo::Utc::now();
            "#}
            .to_string(),
        );
        assert_eq!(
            sccache_message(&sccache_and_user_error).as_deref(),
            Some("sccache: warning: failed to read from cache")
        );

        // Under IRSA, sccache reports the STS request it could not sign, and the query string
        // of that request holds the web identity token.
        let irsa_failure = RustCompilationInfo::from_process_output_streams(
            101,
            "".to_string(),
            indoc::indoc! {"
                error: process didn't exit successfully: `sccache /rustc -vV` (exit status: 2)
                --- stderr
                sccache: error: Server startup failed: cache storage failed to read: \
                Unexpected (temporary) at read => loading credential to sign http request

                Context:
                   called: reqsign::LoadCredential
                   service: s3
                   path: .sccache_check
                   range: 0-

                Source:
                   error sending request for url (https://sts.amazonaws.com/\
                   ?Action=AssumeRoleWithWebIdentity\
                   &RoleArn=arn:aws:iam::574503590302:role/compiler\
                   &WebIdentityToken=TOKENLEAKCANARY123456\
                   &Version=2011-06-15&RoleSessionName=reqsign\
                   ): client error (Connect)
            "}
            .to_string(),
        );
        let message = sccache_message(&irsa_failure).expect("sccache message");
        assert!(!message.contains("TOKENLEAKCANARY123456"), "{message}");
        // The cause an operator needs survives the redaction.
        assert!(message.contains("url (https://sts.amazonaws.com/?<redacted>): client error"));
        assert!(message.contains(
            "cache storage failed to read: Unexpected (temporary) at read => \
             loading credential to sign http request"
        ));

        let user_error = RustCompilationInfo::from_process_output_streams(
            101,
            "".to_string(),
            indoc::indoc! {r#"
                error[E0433]: failed to resolve: use of undeclared crate or module `chrnoo`
                 --> src/udf.rs:3:5
            "#}
            .to_string(),
        );
        assert_eq!(sccache_message(&user_error), None);
    }

    /// Tests the calculation of the source checksum based on the input.
    #[tokio::test]
    async fn source_checksum_calculation() {
        // Different input, different source checksum
        let mut seen = HashSet::<String>::new();
        let platform_versions = ["", "v1", "v2"];
        let profiles = [
            CompilationProfile::Dev,
            CompilationProfile::Optimized,
            CompilationProfile::Unoptimized,
        ];
        let content = ["", "a", "aa", "b", "c", "d", "e"];
        for (platform_version, profile, main_rust, udf_stubs, udf_rust, udf_toml) in itertools::iproduct!(
            platform_versions,
            profiles,
            content,
            content,
            content,
            content
        ) {
            let source_checksum = calculate_source_checksum(
                platform_version,
                &RuntimeSelector::default(),
                &profile,
                main_rust,
                udf_stubs,
                udf_rust,
                udf_toml,
            );
            assert!(
                !seen.contains(&source_checksum),
                "checksum {source_checksum} has a duplicate"
            );
            seen.insert(source_checksum);
        }

        // Same input, same source checksum
        let checksum1 = calculate_source_checksum(
            "v0",
            &RuntimeSelector::default(),
            &CompilationProfile::Optimized,
            "main_rust",
            "udf_stubs",
            "udf_rust",
            "udf_toml",
        );
        let checksum2 = calculate_source_checksum(
            "v0",
            &RuntimeSelector::default(),
            &CompilationProfile::Optimized,
            "main_rust",
            "udf_stubs",
            "udf_rust",
            "udf_toml",
        );
        assert_eq!(checksum1, checksum2);
    }

    /// Tests the workspace preparation helper function.
    #[tokio::test]
    async fn workspace_preparation() {
        let test = CompilerTest::new().await;
        let tenant_id = TenantRecord::default().id;

        // Create a pipeline and SQL compile it
        let sql = "CREATE TABLE t1 (v1 INT);";
        let udf_rust = "abc";
        let udf_toml = "def";
        let pipeline_id = test
            .create_pipeline_with_udf(tenant_id, "p1", "v0", sql, udf_rust, udf_toml)
            .await;
        test.sql_compiler_tick().await;
        let pipeline_descr = test.get_pipeline(tenant_id, pipeline_id).await;
        assert_eq!(pipeline_descr.program_status, ProgramStatus::SqlCompiled);
        assert_eq!(pipeline_descr.program_code, sql);
        assert_eq!(pipeline_descr.udf_rust, udf_rust);
        assert_eq!(pipeline_descr.udf_toml, udf_toml);
        let program_info = validate_program_info(&pipeline_descr.program_info.unwrap()).unwrap();

        // Before, the rust-compilation directory will not exist
        assert!(!test.rust_workdir.exists());

        // Prepare the workspace directory using it
        prepare_workspace(
            &test.compiler_config,
            &RuntimeSelector::default(),
            pipeline_id,
            &program_info.main_rust,
            &pipeline_descr.udf_rust,
            &pipeline_descr.udf_toml,
        )
        .await
        .unwrap();

        // Afterward, check for the presence of files/directories and their content

        // Main crate
        let main_crate_name = crate_name_pipeline_main(pipeline_id);
        let main_crate_path = test.rust_workdir.join("crates").join(&main_crate_name);
        assert!(main_crate_path.is_dir());
        assert_eq!(
            list_content_as_sorted_names(&main_crate_path).await,
            vec!["Cargo.toml", "crates.json", "src"]
        );
        assert_eq!(
            list_content_as_sorted_names(&main_crate_path.join("src")).await,
            vec!["main.rs"]
        );
        assert!(
            read_file_content(&main_crate_path.join("src").join("main.rs"))
                .await
                .unwrap()
                .contains("fn main")
        );

        // Globals crate
        let globals_crate_path = test
            .rust_workdir
            .join("crates")
            .join(crate_name_pipeline_globals(pipeline_id));
        assert!(globals_crate_path.is_dir());
        assert_eq!(
            list_content_as_sorted_names(&globals_crate_path).await,
            vec!["Cargo.toml", "src"]
        );
        assert_eq!(
            list_content_as_sorted_names(&globals_crate_path.join("src")).await,
            vec!["lib.rs", "stubs.rs", "udf.rs"]
        );
        assert_eq!(
            read_file_content(&globals_crate_path.join("src").join("stubs.rs"))
                .await
                .unwrap(),
            program_info.udf_stubs
        );
        assert_eq!(
            read_file_content(&globals_crate_path.join("src").join("udf.rs"))
                .await
                .unwrap(),
            pipeline_descr.udf_rust
        );
        assert!(
            read_file_content(&globals_crate_path.join("Cargo.toml"))
                .await
                .unwrap()
                .contains(&pipeline_descr.udf_toml)
        );

        // Workspace-wide Cargo.toml
        let workspace_toml_file = test.rust_workdir.join("Cargo.toml");
        assert!(workspace_toml_file.is_file());
        assert!(
            read_file_content(&workspace_toml_file)
                .await
                .unwrap()
                .contains(&format!("members = [\n  \"crates/{main_crate_name}\"\n]"))
        );
    }

    /// A program has the same prebuilt binary key in every pipeline and every compilation,
    /// and a different program has a different key.
    #[test]
    fn prebuilt_binary_key_depends_only_on_program() {
        use crate::compiler::rust_compiler::prebuilt_binary_key;
        use crate::compiler::util::{crate_name_pipeline_base, encode_dir_as_string};
        use crate::db::types::program::{CompilationProfile, RuntimeSelector};
        use std::time::{Duration, SystemTime};

        // Generated code as the SQL compiler writes it for `pipeline_id`
        let generate = |pipeline_id: PipelineId, extra_code: &str, modified: SystemTime| {
            let crate_base = crate_name_pipeline_base(pipeline_id);
            let dir = tempfile::tempdir().unwrap();
            let crate_dir = dir.path().join(format!("feldera_pipe_{crate_base}_main"));
            std::fs::create_dir(&crate_dir).unwrap();
            let main_rs = crate_dir.join("main.rs");
            std::fs::write(
                &main_rs,
                format!("use feldera_pipe_{crate_base}_globals::*;{extra_code}"),
            )
            .unwrap();
            std::fs::write(
                crate_dir.join("Cargo.toml"),
                format!("[package]\nname = \"feldera_pipe_{crate_base}_main\"\n[dependencies]\nfeldera_pipe_{crate_base}_globals = {{ path = \"../feldera_pipe_{crate_base}_globals\" }}\n"),
            )
            .unwrap();
            std::fs::File::options()
                .write(true)
                .open(&main_rs)
                .unwrap()
                .set_modified(modified)
                .unwrap();
            encode_dir_as_string(dir.path()).unwrap()
        };
        let key = |pipeline_id: PipelineId, main_rust: &str| {
            prebuilt_binary_key(
                "1.0.0",
                &RuntimeSelector::Platform("abc".to_string()),
                &CompilationProfile::Optimized,
                pipeline_id,
                main_rust,
                "",
                "",
                "",
            )
            .unwrap()
        };

        let first_compilation = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let later_compilation = first_compilation + Duration::from_secs(3600);
        let nil_pipeline_id = PipelineId(uuid::Uuid::nil());
        let nil_key = key(
            nil_pipeline_id,
            &generate(nil_pipeline_id, "", first_compilation),
        );
        for pipeline_id in [
            PipelineId(uuid::Uuid::now_v7()),
            PipelineId(uuid::Uuid::now_v7()),
        ] {
            assert_eq!(
                key(pipeline_id, &generate(pipeline_id, "", later_compilation)),
                nil_key
            );
        }
        let pipeline_id = PipelineId(uuid::Uuid::now_v7());
        // A SQL literal equal to its own pipeline namespace must not collide
        // with a different literal in the nil pipeline's prebuilt program.
        let literal = format!(
            "const S: &str = \"{}\";",
            crate_name_pipeline_base(pipeline_id)
        );
        let nil_literal = format!(
            "const S: &str = \"{}\";",
            crate_name_pipeline_base(nil_pipeline_id)
        );
        assert_eq!(
            key(
                pipeline_id,
                &generate(pipeline_id, &literal, first_compilation)
            ),
            key(
                nil_pipeline_id,
                &generate(nil_pipeline_id, &literal, later_compilation)
            ),
        );
        assert_ne!(
            key(
                pipeline_id,
                &generate(pipeline_id, &literal, first_compilation)
            ),
            key(
                nil_pipeline_id,
                &generate(nil_pipeline_id, &nil_literal, first_compilation)
            ),
        );
        assert_ne!(
            key(
                pipeline_id,
                &generate(pipeline_id, "fn f() {}", first_compilation)
            ),
            nil_key
        );
    }

    /// Only a regular file named by the key in the configured directory is a hit.
    #[tokio::test]
    async fn find_prebuilt_binary_by_key() {
        use crate::compiler::rust_compiler::find_prebuilt_binary;
        use crate::config::CompilerConfig;
        use crate::db::types::program::CompilationProfile;

        let prebuilt_dir = tempfile::tempdir().unwrap();
        std::fs::write(prebuilt_dir.path().join("abc123"), b"binary").unwrap();
        std::fs::create_dir(prebuilt_dir.path().join("def456")).unwrap();
        let config = CompilerConfig {
            compiler_working_directory: "/tmp".to_string(),
            compilation_profile: CompilationProfile::Optimized,
            sql_compiler_path: "test.jar".to_string(),
            sql_compiler_cache_url: "http://test.com".to_string(),
            compilation_cargo_lock_path: "Cargo.lock".to_string(),
            dbsp_override_path: ".".to_string(),
            binary_upload_endpoint: None,
            binary_upload_timeout_secs: 300,
            binary_upload_max_retries: 3,
            binary_upload_retry_delay_ms: 1000,
            gen2_udf_sdk_path: None,
            gen2_udf_sdk_version: None,
            precompile: false,
            prebuilt_binaries_directory: Some(prebuilt_dir.path().to_string_lossy().to_string()),
            prebuild_sql_program: vec![],
        };

        assert_eq!(
            find_prebuilt_binary(&config, "abc123").await,
            Some(prebuilt_dir.path().join("abc123"))
        );
        assert_eq!(find_prebuilt_binary(&config, "def456").await, None);
        assert_eq!(find_prebuilt_binary(&config, "missing").await, None);
        let config = CompilerConfig {
            prebuilt_binaries_directory: None,
            ..config
        };
        assert_eq!(find_prebuilt_binary(&config, "abc123").await, None);
    }

    /// Tests the binary delivery mode configuration.
    #[tokio::test]
    async fn binary_delivery_mode_from_config() {
        use crate::compiler::rust_compiler::FileDeliveryMode;
        use crate::config::CompilerConfig;
        use crate::db::types::program::CompilationProfile;

        // Test local copy mode (default)
        let config = CompilerConfig {
            compiler_working_directory: "/tmp".to_string(),
            compilation_profile: CompilationProfile::Dev,
            sql_compiler_path: "test.jar".to_string(),
            sql_compiler_cache_url: "http://test.com".to_string(),
            compilation_cargo_lock_path: "Cargo.lock".to_string(),
            dbsp_override_path: ".".to_string(),
            binary_upload_endpoint: None,
            binary_upload_timeout_secs: 300,
            binary_upload_max_retries: 3,
            binary_upload_retry_delay_ms: 1000,
            gen2_udf_sdk_path: None,
            gen2_udf_sdk_version: None,
            precompile: false,
            prebuilt_binaries_directory: None,
            prebuild_sql_program: vec![],
        };

        let delivery_mode = FileDeliveryMode::from_config(&config);
        assert!(matches!(delivery_mode, FileDeliveryMode::LocalCopy));

        // Test HTTP upload mode
        let config = CompilerConfig {
            binary_upload_endpoint: Some("https://example.com".to_string()),
            binary_upload_timeout_secs: 600,
            binary_upload_max_retries: 5,
            binary_upload_retry_delay_ms: 2000,
            ..config
        };

        let delivery_mode = FileDeliveryMode::from_config(&config);
        match delivery_mode {
            FileDeliveryMode::HttpUpload {
                endpoint,
                timeout_secs,
                max_retries,
                retry_delay_ms,
            } => {
                assert_eq!(endpoint, "https://example.com");
                assert_eq!(timeout_secs, 600);
                assert_eq!(max_retries, 5);
                assert_eq!(retry_delay_ms, 2000);
            }
            _ => panic!("Expected HttpUpload mode"),
        }
    }

    /// The cleanup removes the build outputs of a crate whose retention ended and keeps
    /// those of a crate in use, in the target layout of Cargo before 1.100 and since.
    #[tokio::test]
    async fn cleanup_sweeps_both_target_layouts() {
        use crate::compiler::rust_compiler::{
            CLEANUP_RETENTION, cargo_profile_dir, cleanup_rust_compilation,
        };
        use std::collections::BTreeMap;
        use std::path::PathBuf;
        use std::time::SystemTime;

        let test = CompilerTest::new().await;
        let tenant_id = TenantRecord::default().id;
        let existing_id = test.create_pipeline(tenant_id, "p1", "v0", "").await;
        let rust_compilation_dir = test.compiler_config.working_dir().join("rust-compilation");
        let in_use = crate_name_pipeline_main(existing_id);
        let expired = crate_name_pipeline_main(PipelineId(uuid::Uuid::now_v7()));

        // The crate of the existing pipeline lists itself as in use.
        let crate_dir = rust_compilation_dir.join("crates").join(&in_use);
        std::fs::create_dir_all(&crate_dir).unwrap();
        std::fs::write(
            crate_dir.join("crates.json"),
            serde_json::to_string(&[&in_use]).unwrap(),
        )
        .unwrap();
        // The retention of both crates ended; only the one in use must survive that.
        let long_ago = SystemTime::now() - 2 * CLEANUP_RETENTION;
        let cleanup_state = BTreeMap::from([
            (expired.clone(), long_ago),
            (in_use.clone(), long_ago),
            (format!("lib{in_use}"), long_ago),
        ]);
        std::fs::write(
            rust_compilation_dir.join("target_cleanup.json"),
            serde_json::to_string(&cleanup_state).unwrap(),
        )
        .unwrap();

        // (entry, is_directory) for what builds of the crate leave behind.
        let profile_dir = cargo_profile_dir(&rust_compilation_dir, &CompilationProfile::Optimized);
        let entries_of = |crate_name: &str| -> Vec<(PathBuf, bool)> {
            let hashed = format!("{crate_name}-0123456789abcdef");
            vec![
                (profile_dir.join(format!("{crate_name}.d")), false),
                // Cargo before 1.100.
                (profile_dir.join("deps").join(format!("{hashed}.d")), false),
                (profile_dir.join(".fingerprint").join(&hashed), true),
                (profile_dir.join("incremental").join(&hashed), true),
                // Cargo 1.100 and later.
                (
                    profile_dir
                        .join("build")
                        .join(crate_name)
                        .join("0123456789abcdef")
                        .join("out")
                        .join(format!("lib{hashed}.rmeta")),
                    false,
                ),
            ]
        };
        let shared = (
            profile_dir.join("build").join("arrow-array").join("0a1b"),
            true,
        );
        let kept = entries_of(&in_use);
        let removed = entries_of(&expired);
        for (path, is_directory) in kept.iter().chain(&removed).chain([&shared]) {
            if *is_directory {
                std::fs::create_dir_all(path).unwrap();
            } else {
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, "").unwrap();
            }
        }

        if let Err(error) = cleanup_rust_compilation(&test.compiler_config, test.db.clone()).await {
            panic!("cleanup failed: {error}");
        }
        for (path, _) in kept.iter().chain([&shared]) {
            assert!(path.exists(), "{} is kept", path.display());
        }
        for (path, _) in &removed {
            assert!(!path.exists(), "{} is removed", path.display());
        }
        // The crate in use is no longer due for removal, and nothing of the other one is left.
        let cleanup_state: BTreeMap<String, SystemTime> = serde_json::from_str(
            &std::fs::read_to_string(rust_compilation_dir.join("target_cleanup.json")).unwrap(),
        )
        .unwrap();
        assert!(cleanup_state.is_empty(), "{cleanup_state:?}");
    }

    /// Tests the cleanup decision helper function.
    #[tokio::test]
    #[rustfmt::skip]
    async fn cleanup_decision_helper() {
        for (i, (name, remainder_separator, deletion, expected)) in [
            // No remainder separator
            ("example", None, vec![], CleanupDecision::Ignore),
            ("feldera_pipe_a", None, vec![], CleanupDecision::Keep { motivation: "feldera_pipe_a".to_string() }),
            ("feldera_pipe_a-b", None, vec![], CleanupDecision::Keep { motivation: "feldera_pipe_a-b".to_string() }),
            ("feldera_pipe_a", None, vec!["feldera_pipe_a".to_string()], CleanupDecision::Remove),
            ("feldera_pipe_a-b", None, vec!["feldera_pipe_a".to_string()], CleanupDecision::Keep { motivation: "feldera_pipe_a-b".to_string() }),
            // Optional remainder separator
            ("example", Some((false, '-')), vec![], CleanupDecision::Ignore),
            ("feldera_pipe_a", Some((false, '-')), vec![], CleanupDecision::Keep { motivation: "feldera_pipe_a".to_string() }),
            ("feldera_pipe_a-b", Some((false, '-')), vec![], CleanupDecision::Keep { motivation: "feldera_pipe_a".to_string() }),
            ("feldera_pipe_a", Some((false, '-')), vec!["feldera_pipe_a".to_string()], CleanupDecision::Remove),
            ("feldera_pipe_a-b", Some((false, '-')), vec!["feldera_pipe_a".to_string()], CleanupDecision::Remove),
            // Mandatory remainder separator
            ("example", Some((true, '-')), vec![], CleanupDecision::Ignore),
            ("feldera_pipe_a", Some((true, '-')), vec![], CleanupDecision::Ignore),
            ("feldera_pipe_a-b", Some((true, '-')), vec![], CleanupDecision::Keep { motivation: "feldera_pipe_a".to_string() }),
            ("feldera_pipe_a", Some((true, '-')), vec!["feldera_pipe_a".to_string()], CleanupDecision::Ignore),
            ("feldera_pipe_a-b", Some((true, '-')), vec!["feldera_pipe_a".to_string()], CleanupDecision::Remove),
        ].iter().enumerate() {
            assert_eq!(
                decide_cleanup(name, *remainder_separator, deletion),
                *expected,
                "test case {i} (zero-based index) fails"
            );
        }
    }

    /// 4xx (except 408 and 429) and 507 fail an upload permanently; transient
    /// statuses stay retryable.
    #[test]
    fn permanent_upload_rejection_classification() {
        use reqwest::StatusCode;
        assert!(is_permanent_upload_rejection(StatusCode::BAD_REQUEST));
        assert!(is_permanent_upload_rejection(StatusCode::NOT_FOUND));
        assert!(is_permanent_upload_rejection(StatusCode::PAYLOAD_TOO_LARGE));
        assert!(is_permanent_upload_rejection(
            StatusCode::INSUFFICIENT_STORAGE
        ));
        assert!(!is_permanent_upload_rejection(StatusCode::REQUEST_TIMEOUT));
        assert!(!is_permanent_upload_rejection(
            StatusCode::TOO_MANY_REQUESTS
        ));
        assert!(!is_permanent_upload_rejection(
            StatusCode::INTERNAL_SERVER_ERROR
        ));
        assert!(!is_permanent_upload_rejection(StatusCode::BAD_GATEWAY));
    }

    /// A Gen-2 program's program info is retained by its exact name, not by the
    /// checksum-less prefix that exists for the transient `CompilingRust` upload window.
    ///
    /// A Gen-2 program has no binary source checksum, so it used to fall into that prefix
    /// and its only artifact survived by accident: scoping the fallback more tightly would
    /// have deleted the program info of a running Gen-2 pipeline. This pins the exact name,
    /// so the two are no longer coupled.
    #[test]
    fn gen2_program_info_is_retained_by_its_exact_name() {
        let pipeline_id = PipelineId(uuid::Uuid::nil());
        let checksum = "c0ffee";
        // What `deliver_gen2_program_info` writes: the program-info checksum on both halves.
        let filename = program_info_filename(&pipeline_id, Version(3), checksum, checksum);

        let gen2 = PipelineProgramArtifacts {
            pipeline_id,
            program_version: Version(3),
            program_status: ProgramStatus::Success,
            program_binary_source_checksum: None,
            program_binary_integrity_checksum: None,
            program_info_integrity_checksum: Some(checksum.to_string()),
            is_gen2: true,
        };
        let valid = valid_program_info_filenames(std::slice::from_ref(&gen2));
        assert_eq!(
            valid,
            vec![filename.clone()],
            "a Gen-2 program is named exactly, not by a prefix"
        );
        assert!(
            !valid[0].ends_with('_'),
            "an exact name, so tightening the checksum-less fallback cannot reach it"
        );
        assert_eq!(
            decide_pipeline_binary_cleanup(&filename, None, &[], &valid),
            CleanupDecision::Keep {
                motivation: filename.clone()
            }
        );
        // Another version of the same pipeline is still collected.
        let other_version = program_info_filename(&pipeline_id, Version(2), checksum, checksum);
        assert_eq!(
            decide_pipeline_binary_cleanup(&other_version, None, &[], &valid),
            CleanupDecision::Remove
        );

        // A program still compiling Rust has no checksums at all and keeps the relaxed
        // prefix, which is what that fallback is for.
        let compiling = PipelineProgramArtifacts {
            is_gen2: false,
            program_status: ProgramStatus::CompilingRust,
            program_info_integrity_checksum: None,
            ..gen2.clone()
        };
        assert_eq!(
            valid_program_info_filenames(std::slice::from_ref(&compiling)),
            vec![format!("program_info_{pipeline_id}_v3_")]
        );
    }

    /// A Gen-2 program with Rust UDFs keeps its UDF library and its program info.
    #[test]
    fn gen2_program_with_a_udf_library_keeps_its_artifacts() {
        let pipeline_id = PipelineId(uuid::Uuid::nil());
        let checksum = "c0ffee";
        let program_info = program_info_filename(&pipeline_id, Version(3), checksum, checksum);
        let udf_library = pipeline_binary_filename(&pipeline_id, Version(3), "50a1ce", "ab0d1e");
        let with_library = PipelineProgramArtifacts {
            pipeline_id,
            program_version: Version(3),
            program_status: ProgramStatus::Success,
            program_binary_source_checksum: Some("50a1ce".to_string()),
            program_binary_integrity_checksum: Some("ab0d1e".to_string()),
            program_info_integrity_checksum: Some(checksum.to_string()),
            is_gen2: true,
        };
        let programs = std::slice::from_ref(&with_library);
        let valid_binaries = valid_pipeline_binary_filenames(programs);
        let valid_program_infos = valid_program_info_filenames(programs);
        assert_eq!(valid_program_infos, vec![program_info.clone()]);
        for kept in [&program_info, &udf_library] {
            assert_eq!(
                decide_pipeline_binary_cleanup(kept, None, &valid_binaries, &valid_program_infos),
                CleanupDecision::Keep {
                    motivation: kept.clone()
                }
            );
        }
        let previous_library =
            pipeline_binary_filename(&pipeline_id, Version(2), "50a1ce", "ab0d1e");
        assert_eq!(
            decide_pipeline_binary_cleanup(
                &previous_library,
                None,
                &valid_binaries,
                &valid_program_infos
            ),
            CleanupDecision::Remove
        );
    }

    /// A Gen-2 program delivers its program info while its row is still `CompilingSql`, so
    /// the checksum naming the file is not in the row yet. The relaxed prefix must cover that
    /// window, or the janitor deletes the artifact of a program that is about to be `Success`
    /// and nothing recompiles it.
    #[test]
    fn a_gen2_program_info_delivered_before_success_is_retained() {
        let pipeline_id = PipelineId(uuid::Uuid::nil());
        let checksum = "c0ffee";
        // The name `deliver_gen2_program_info` writes, before the row learns the checksum.
        let delivered = program_info_filename(&pipeline_id, Version(3), checksum, checksum);

        let compiling_sql = PipelineProgramArtifacts {
            pipeline_id,
            program_version: Version(3),
            program_status: ProgramStatus::CompilingSql,
            program_binary_source_checksum: None,
            program_binary_integrity_checksum: None,
            // Not recorded until the row moves to Success.
            program_info_integrity_checksum: None,
            is_gen2: true,
        };
        let valid = valid_program_info_filenames(std::slice::from_ref(&compiling_sql));
        assert_eq!(
            valid,
            vec![format!("program_info_{pipeline_id}_v3_")],
            "with no checksum to name the file, the window is covered by the prefix"
        );
        assert_eq!(
            decide_pipeline_binary_cleanup(&delivered, None, &[], &valid),
            CleanupDecision::Keep {
                motivation: delivered.clone()
            },
            "the delivered artifact survives a janitor pass inside the window"
        );

        // A different version of the same pipeline is still collected: the prefix is relaxed
        // about the checksum, not about the version.
        let other_version = program_info_filename(&pipeline_id, Version(2), checksum, checksum);
        assert_eq!(
            decide_pipeline_binary_cleanup(&other_version, None, &[], &valid),
            CleanupDecision::Remove
        );
    }

    /// A checksum on a row that has not settled names no artifact, so cleanup must not name a
    /// file from it. A program edit bumps the version and returns the program to `Pending`;
    /// were a checksum from the previous version left behind, using it here would compute a
    /// filename that does not exist, protect that, and collect the artifact actually being
    /// delivered for the new version. Status, not the presence of a checksum, decides.
    #[test]
    fn a_checksum_on_an_unsettled_row_names_no_file() {
        let pipeline_id = PipelineId(uuid::Uuid::nil());
        let stale = "0ldc0de";
        for status in [
            ProgramStatus::Pending,
            ProgramStatus::CompilingSql,
            ProgramStatus::SqlCompiled,
            ProgramStatus::CompilingRust,
        ] {
            let unsettled = PipelineProgramArtifacts {
                pipeline_id,
                program_version: Version(2),
                program_status: status,
                program_binary_source_checksum: Some(stale.to_string()),
                program_binary_integrity_checksum: Some(stale.to_string()),
                program_info_integrity_checksum: Some(stale.to_string()),
                is_gen2: true,
            };
            let one = std::slice::from_ref(&unsettled);
            assert_eq!(
                valid_program_info_filenames(one),
                vec![format!("program_info_{pipeline_id}_v2_")],
                "{status:?}: the whole version is kept, rather than one name off a stale checksum"
            );
            assert_eq!(
                valid_pipeline_binary_filenames(one),
                vec![format!("pipeline_{pipeline_id}_v2_")],
                "{status:?}: same for the binary"
            );
        }
    }

    /// Stale `.tmp-` uploads are removed, fresh or unstat-able ones are kept,
    /// and prefix matching decides the rest.
    #[test]
    fn pipeline_binary_cleanup_decision() {
        let valid_binaries = vec!["pipeline_a_v1_".to_string()];
        let valid_program_infos = vec!["program_info_a_v1_".to_string()];
        let decide = |filename: &str, metadata: Option<std::fs::Metadata>| {
            decide_pipeline_binary_cleanup(
                filename,
                metadata,
                &valid_binaries,
                &valid_program_infos,
            )
        };

        // Metadata with an mtime older than the staleness threshold
        let temp_dir = tempfile::tempdir().unwrap();
        let stale_file_path = temp_dir.path().join("stale");
        let stale_file = std::fs::File::create(&stale_file_path).unwrap();
        let stale_mtime = std::time::SystemTime::now()
            - (STALE_TEMP_UPLOAD_MAX_AGE + std::time::Duration::from_secs(60));
        stale_file
            .set_times(std::fs::FileTimes::new().set_modified(stale_mtime))
            .unwrap();
        let stale_metadata = std::fs::metadata(&stale_file_path).unwrap();

        // Metadata with a current mtime
        let fresh_file_path = temp_dir.path().join("fresh");
        std::fs::File::create(&fresh_file_path).unwrap();
        let fresh_metadata = std::fs::metadata(&fresh_file_path).unwrap();

        // Stale temp upload is removed
        assert_eq!(
            decide("pipeline_a_v1_x.tmp-123", Some(stale_metadata)),
            CleanupDecision::Remove
        );
        // Fresh temp upload is kept (upload may still be in flight)
        assert_eq!(
            decide("pipeline_a_v1_x.tmp-123", Some(fresh_metadata)),
            CleanupDecision::Keep {
                motivation: "pipeline_a_v1_x.tmp-123".to_string()
            }
        );
        // Missing metadata never removes a temp upload
        assert_eq!(
            decide("pipeline_a_v1_x.tmp-123", None),
            CleanupDecision::Keep {
                motivation: "pipeline_a_v1_x.tmp-123".to_string()
            }
        );
        // Binary with a valid prefix is kept, unknown is removed
        assert_eq!(
            decide("pipeline_a_v1_abc", None),
            CleanupDecision::Keep {
                motivation: "pipeline_a_v1_abc".to_string()
            }
        );
        assert_eq!(decide("pipeline_b_v1_abc", None), CleanupDecision::Remove);
        // Program info with a valid prefix is kept, unknown is removed
        assert_eq!(
            decide("program_info_a_v1_abc", None),
            CleanupDecision::Keep {
                motivation: "program_info_a_v1_abc".to_string()
            }
        );
        assert_eq!(
            decide("program_info_b_v1_abc", None),
            CleanupDecision::Remove
        );
        // Unrelated file is ignored
        assert_eq!(decide("unrelated.txt", None), CleanupDecision::Ignore);
    }
}
