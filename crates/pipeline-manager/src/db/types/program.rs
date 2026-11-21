use crate::config::CompilerConfig;
use crate::db::error::DBError;
use crate::db::types::pipeline::PipelineId;
use crate::db::types::utils::validate_connector_name;
use crate::db::types::version::Version;
use crate::has_unstable_feature;
use clap::Parser;
use feldera_ir::Dataflow;
use feldera_types::config::{
    ConnectorConfig, InputEndpointConfig, MultihostConfig, OutputEndpointConfig, PipelineConfig,
    PipelineConfigProgramInfo, ProgramIr, RuntimeConfig, TransportConfig,
};
use feldera_types::display_url::REDACTED;
use feldera_types::program_schema::{
    ProgramSchemaPropertiesOnly, PropertyValue, SourcePosition, SqlIdentifier,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::{Display, Formatter};
use std::path::PathBuf;
use std::str::FromStr;
use std::string::ParseError;
use thiserror::Error as ThisError;
use tracing::warn;
use utoipa::ToSchema;

/// Enumeration of possible compilation profiles that can be passed to the Rust compiler
/// as an argument via `cargo build --profile <>`. A compilation profile affects among
/// other things the compilation speed (how long till the program is ready to be run)
/// and runtime speed (the performance while running).
#[derive(Parser, Eq, PartialEq, Serialize, Deserialize, Debug, Clone, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CompilationProfile {
    /// Used primarily for development. Adds source information to binaries.
    ///
    /// This corresponds to cargo's out-of-the-box "debug" mode
    Dev,
    /// Prioritizes compilation speed over runtime speed
    Unoptimized,
    /// Prioritizes runtime speed over compilation speed
    Optimized,
    /// Optimized compilation profile with minimal debug information.
    OptimizedSymbols,
}

impl CompilationProfile {
    pub fn to_target_folder(&self) -> &'static str {
        match self {
            CompilationProfile::Dev => "debug",
            CompilationProfile::Unoptimized => "unoptimized",
            CompilationProfile::Optimized => "optimized",
            CompilationProfile::OptimizedSymbols => "optimized_symbols",
        }
    }
}

impl FromStr for CompilationProfile {
    type Err = ParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "dev" => Ok(CompilationProfile::Dev),
            "unoptimized" => Ok(CompilationProfile::Unoptimized),
            "optimized" => Ok(CompilationProfile::Optimized),
            "optimized_symbols" => Ok(CompilationProfile::OptimizedSymbols),
            e => unimplemented!(
                "Unsupported option {e}. Available choices are 'dev', 'unoptimized' and 'optimized', 'optimized_symbols'."
            ),
        }
    }
}

impl Display for CompilationProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self {
            CompilationProfile::Dev => write!(f, "dev"),
            CompilationProfile::Unoptimized => write!(f, "unoptimized"),
            CompilationProfile::Optimized => write!(f, "optimized"),
            CompilationProfile::OptimizedSymbols => write!(f, "optimized_symbols"),
        }
    }
}

/// A SQL compiler error.
///
/// The SQL compiler returns a list of errors in the following JSON format if
/// it's invoked with the `-je` option.
///
/// ```ignore
///  [ {
/// "start_line_number" : 2,
/// "start_column" : 4,
/// "end_line_number" : 2,
/// "end_column" : 8,
/// "warning" : false,
/// "error_type" : "PRIMARY KEY cannot be nullable",
/// "message" : "PRIMARY KEY column 'C' has type INTEGER, which is nullable",
/// "snippet" : "    2|   c INT PRIMARY KEY\n         ^^^^^\n    3|);\n"
/// } ]
/// ```
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub struct SqlCompilerMessage {
    start_line_number: usize,
    start_column: usize,
    end_line_number: usize,
    end_column: usize,
    warning: bool,
    pub(crate) error_type: String,
    message: String,
    snippet: Option<String>,
}

impl Display for SqlCompilerMessage {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{error_type}: {message} (line {start_line_number}, column {start_column})",
            error_type = self.error_type,
            message = self.message,
            start_line_number = self.start_line_number,
            start_column = self.start_column
        )
    }
}

impl SqlCompilerMessage {
    pub(crate) fn new_from_connector_generation_error(error: ConnectorGenerationError) -> Self {
        let position = match error {
            ConnectorGenerationError::PropertyDoesNotExist { position, .. } => position,
            // ConnectorGenerationError::PropertyMissing { position, .. } => position,
            ConnectorGenerationError::InvalidPropertyValue { position, .. } => position,
            ConnectorGenerationError::ExpectedInputConnector { position, .. } => position,
            ConnectorGenerationError::ExpectedOutputConnector { position, .. } => position,
            ConnectorGenerationError::RelationConnectorNameCollision { position, .. } => position,
            ConnectorGenerationError::InvalidProgramSchema { .. } => SourcePosition {
                start_line_number: 0,
                start_column: 0,
                end_line_number: 0,
                end_column: 0,
            },
        };
        SqlCompilerMessage {
            start_line_number: position.start_line_number,
            start_column: position.start_column,
            end_line_number: position.end_line_number,
            end_column: position.end_column,
            warning: false,
            error_type: "ConnectorGenerationError".to_string(),
            message: error.to_string(),
            snippet: None,
        }
    }
}

/// Program compilation status.
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone, Copy)]
#[cfg_attr(test, derive(proptest_derive::Arbitrary))]
pub enum ProgramStatus {
    /// Awaiting to be picked up for SQL compilation.
    Pending,
    /// Compilation of SQL is ongoing.
    CompilingSql,
    /// Compilation of SQL has been completed; awaiting to be picked up for Rust compilation.
    SqlCompiled,
    /// Compilation of Rust is ongoing.
    CompilingRust,
    /// Compilation (both SQL and Rust) succeeded.
    #[cfg_attr(test, proptest(weight = 2))]
    Success,
    /// SQL compiler returned one or more errors.
    SqlError,
    /// Rust compiler returned an error.
    RustError,
    /// System/OS returned an error when trying to invoke commands.
    SystemError,
}

impl TryFrom<String> for ProgramStatus {
    type Error = DBError;
    fn try_from(value: String) -> Result<Self, DBError> {
        match value.as_str() {
            "pending" => Ok(Self::Pending),
            "compiling_sql" => Ok(Self::CompilingSql),
            "sql_compiled" => Ok(Self::SqlCompiled),
            "compiling_rust" => Ok(Self::CompilingRust),
            "success" => Ok(Self::Success),
            "sql_error" => Ok(Self::SqlError),
            "rust_error" => Ok(Self::RustError),
            "system_error" => Ok(Self::SystemError),
            _ => Err(DBError::invalid_program_status(value)),
        }
    }
}

impl From<ProgramStatus> for &'static str {
    fn from(val: ProgramStatus) -> Self {
        match val {
            ProgramStatus::Pending => "pending",
            ProgramStatus::CompilingSql => "compiling_sql",
            ProgramStatus::SqlCompiled => "sql_compiled",
            ProgramStatus::CompilingRust => "compiling_rust",
            ProgramStatus::Success => "success",
            ProgramStatus::SqlError => "sql_error",
            ProgramStatus::RustError => "rust_error",
            ProgramStatus::SystemError => "system_error",
        }
    }
}

impl Display for ProgramStatus {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let status: &'static str = (*self).into();
        write!(f, "{status}")
    }
}

/// SQL compilation information.
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone)]
pub struct SqlCompilationInfo {
    /// Exit code of the SQL compiler.
    pub exit_code: i32,
    /// Messages (warnings and errors) generated by the SQL compiler.
    pub messages: Vec<SqlCompilerMessage>,
}

impl SqlCompilationInfo {
    #[cfg(test)]
    pub(crate) fn success() -> Self {
        Self {
            exit_code: 0,
            messages: vec![],
        }
    }
}

/// One rustc diagnostic (error or warning).
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone)]
pub struct RustCompilerMessage {
    pub(crate) file: Option<String>,
    pub(crate) start_line_number: usize,
    pub(crate) start_column: usize,
    pub(crate) end_line_number: usize,
    pub(crate) end_column: usize,
    pub(crate) warning: bool,
    pub(crate) error_type: String,
    pub(crate) message: String,
    pub(crate) rendered: Option<String>,
}

impl Display for RustCompilerMessage {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{error_type}: {message} (line {start_line_number}, column {start_column})",
            error_type = self.error_type,
            message = self.message,
            start_line_number = self.start_line_number,
            start_column = self.start_column
        )
    }
}

/// Why a pipeline with Rust UDFs is refused when the instance does not allow them.
pub const RUST_UDFS_NOT_ALLOWED: &str = "Rust UDFs are not allowed on this Feldera instance. \
    Remove udf_rust and udf_toml from the pipeline, or ask an operator to allow Rust UDFs \
    with `pipeline.allowRustUdfs: true` in the Helm chart.";

/// Whether a pipeline has Rust UDF code or UDF dependencies; either compiles to native code.
pub fn has_rust_udfs(udf_rust: &str, udf_toml: &str) -> bool {
    !udf_rust.trim().is_empty() || !udf_toml.trim().is_empty()
}

/// Rust compilation information.
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone, Default)]
pub struct RustCompilationInfo {
    /// Exit code of the `cargo` compilation command.
    pub exit_code: i32,
    /// Output printed to stdout by the `cargo` compilation command.
    pub stdout: String,
    /// Output printed to stderr by the `cargo` compilation command.
    pub stderr: String,
    /// Parsed rustc diagnostics. Older stored JSON omits this field.
    #[serde(default)]
    pub messages: Vec<RustCompilerMessage>,
}

impl RustCompilationInfo {
    #[cfg(test)]
    pub(crate) fn from_process_output_streams(
        exit_code: i32,
        stdout: String,
        stderr: String,
    ) -> Self {
        Self {
            exit_code,
            stdout,
            stderr,
            ..Self::default()
        }
    }
}

impl Display for RustCompilationInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Rust compilation process exited with code {}\n\nstdout:\n{}\n\nstderr:\n\n{}",
            self.exit_code, self.stdout, self.stderr
        )
    }
}

/// Log, warning and error information about the program compilation.
#[derive(Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema, Clone)]
pub struct ProgramError {
    /// Information about the SQL compilation.
    /// - Set `Some(...)` upon transition to `SqlCompiled` or `SqlError`
    /// - Set `None` upon transition to `Pending`
    pub sql_compilation: Option<SqlCompilationInfo>,

    /// Information about the Rust compilation.
    /// - Set `Some(...)` upon transition to `Success` or `RustError`
    /// - Set `None` upon transition to `Pending` or `SqlCompiled`
    pub rust_compilation: Option<RustCompilationInfo>,

    /// System error that occurred.
    /// - Set `Some(...)` upon transition to `SystemError`
    /// - Set `None` upon transition to `Pending`
    pub system_error: Option<String>,
}

/// Validates the program status transition from current status to a new one.
pub fn validate_program_status_transition(
    current_status: ProgramStatus,
    new_status: ProgramStatus,
) -> Result<(), DBError> {
    if matches!(
        (current_status, new_status),
        (ProgramStatus::Pending, ProgramStatus::CompilingSql)
            | (ProgramStatus::Pending, ProgramStatus::SystemError)
            | (ProgramStatus::CompilingSql, ProgramStatus::Pending)
            | (ProgramStatus::CompilingSql, ProgramStatus::SqlCompiled)
            // The Gen-2 engine needs no Rust compilation, so the SQL compiler completes it
            // directly instead of routing it through the Rust compiler queue.
            | (ProgramStatus::CompilingSql, ProgramStatus::Success)
            | (ProgramStatus::CompilingSql, ProgramStatus::SqlError)
            | (ProgramStatus::CompilingSql, ProgramStatus::SystemError)
            | (ProgramStatus::SqlCompiled, ProgramStatus::Pending)
            | (ProgramStatus::SqlCompiled, ProgramStatus::CompilingRust)
            | (ProgramStatus::CompilingRust, ProgramStatus::Pending)
            | (ProgramStatus::CompilingRust, ProgramStatus::SqlCompiled)
            | (ProgramStatus::CompilingRust, ProgramStatus::Success)
            | (ProgramStatus::CompilingRust, ProgramStatus::RustError)
            | (ProgramStatus::CompilingRust, ProgramStatus::SystemError)
            | (ProgramStatus::Success, ProgramStatus::Pending)
            | (ProgramStatus::SqlError, ProgramStatus::Pending)
            | (ProgramStatus::RustError, ProgramStatus::Pending)
            | (ProgramStatus::SystemError, ProgramStatus::Pending)
    ) {
        Ok(())
    } else {
        Err(DBError::InvalidProgramStatusTransition {
            current_status,
            new_status,
        })
    }
}

/// One compiled (or compiling) pipeline program, as artifact cleanup sees it.
///
/// Cleanup keeps the files these checksums name and removes the rest, so a field that is
/// `None` widens what is kept: a program still `CompilingRust` has no checksums yet and is
/// matched on a checksum-less prefix instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineProgramArtifacts {
    pub pipeline_id: PipelineId,
    pub program_version: Version,
    /// Compilation status. The checksums below describe the artifacts on disk only once this
    /// is [`ProgramStatus::Success`]; while a program is still compiling they belong to no
    /// artifact yet, or to a previous version, so cleanup must not name a file from them.
    pub program_status: ProgramStatus,
    /// Checksum of the sources the binary was built from. `None` while `CompilingRust`, and
    /// for a Gen-2 program without Rust UDFs, which builds nothing. For a Gen-2 program with
    /// Rust UDFs, it describes the UDF library.
    pub program_binary_source_checksum: Option<String>,
    /// Checksum of the binary itself. `None` while `CompilingRust`, and for a Gen-2 program
    /// without Rust UDFs.
    pub program_binary_integrity_checksum: Option<String>,
    /// Checksum of the delivered program info.
    pub program_info_integrity_checksum: Option<String>,
    /// Whether the Gen-2 engine runs this program. A Gen-2 program's program info is named by
    /// the program-info checksum on both halves; the flag is what lets cleanup rebuild that
    /// name rather than fall back to a prefix.
    pub is_gen2: bool,
}

/// A selector for the runtime to use.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "String", into = "Option<String>")]
pub enum RuntimeSelector {
    /// A SHA of the runtime.
    ///
    /// The string is guaranteed to be a valid git SHA hash.
    Sha(String),
    /// A tagged version of the runtime.
    ///
    /// The string is guaranteed to be in the form of a git version tag `vX.Y.Z`.
    Version(String),
    /// The platform's default runtime version.
    ///
    /// The string corresponds to the git SHA of feldera/feldera at the time of the build.
    Platform(String),
    /// The Gen-2 engine runs the pipeline. The SQL compiler captures the JIT
    /// circuit IR into the program info, and the Rust half compiles only the
    /// Rust UDFs, into a shared library, so no runtime commit is selected.
    ///
    /// The optional git SHA (`gen2:<sha>`) selects the engine build of that commit.
    Gen2(Option<String>),
}

impl From<RuntimeSelector> for Option<String> {
    fn from(value: RuntimeSelector) -> Self {
        match value {
            RuntimeSelector::Sha(sha) => Some(sha),
            RuntimeSelector::Version(version) => Some(version),
            RuntimeSelector::Platform(_platform_sha) => None,
            RuntimeSelector::Gen2(None) => Some("gen2".to_string()),
            RuntimeSelector::Gen2(Some(sha)) => Some(format!("gen2:{sha}")),
        }
    }
}

impl RuntimeSelector {
    /// Returns a path to sources of the runtime which the compilation should be using.
    pub fn runtime_sources(&self, config: &CompilerConfig) -> String {
        if self.is_platform() || self.is_gen2() {
            config.dbsp_override_path.clone()
        } else {
            assert!(has_unstable_feature("runtime_version"));
            let repo_location =
                PathBuf::from(&config.compiler_working_directory).join("feldera-checkout");
            repo_location.to_string_lossy().to_string()
        }
    }

    /// Is this the platform's default runtime version?
    pub fn is_platform(&self) -> bool {
        matches!(self, RuntimeSelector::Platform(_))
    }

    /// Is the Gen-2 engine selected?
    pub fn is_gen2(&self) -> bool {
        matches!(self, RuntimeSelector::Gen2(_))
    }

    /// The git SHA of the Gen2 engine build that `gen2:<sha>` selects.
    pub fn gen2_engine_sha(&self) -> Option<&str> {
        match self {
            RuntimeSelector::Gen2(sha) => sha.as_deref(),
            _ => None,
        }
    }

    /// Bytes representation of the runtime selector (for hashing).
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            RuntimeSelector::Sha(sha) => sha.as_bytes(),
            RuntimeSelector::Version(version) => version.as_bytes(),
            RuntimeSelector::Platform(platform_sha) => platform_sha.as_bytes(),
            // Compilation does not depend on the engine build.
            RuntimeSelector::Gen2(_) => b"gen2",
        }
    }

    /// Commitish representation of the runtime selector (for git operations).
    pub fn as_commitish(&self) -> &str {
        match self {
            RuntimeSelector::Sha(sha) => sha,
            RuntimeSelector::Version(version) => version,
            RuntimeSelector::Platform(platform_sha) => platform_sha,
            RuntimeSelector::Gen2(_) => {
                unreachable!("the Gen-2 engine selects no runtime commit; no git operation applies")
            }
        }
    }
}

impl Display for RuntimeSelector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RuntimeSelector::Sha(sha) => write!(f, "{sha}"),
            RuntimeSelector::Version(version) => write!(f, "{version}"),
            RuntimeSelector::Platform(platform_sha) => write!(f, "{platform_sha}"),
            RuntimeSelector::Gen2(None) => write!(f, "gen2"),
            RuntimeSelector::Gen2(Some(sha)) => write!(f, "gen2:{sha}"),
        }
    }
}

impl Default for RuntimeSelector {
    fn default() -> Self {
        RuntimeSelector::Platform(env!("VERGEN_GIT_SHA").to_string())
    }
}

impl TryFrom<String> for RuntimeSelector {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        fn is_valid_git_sha(s: &str) -> bool {
            let sha_regex = Regex::new(r"^[0-9a-f]{40}$").unwrap();
            sha_regex.is_match(s)
        }

        fn is_version_tag(s: &str) -> bool {
            let version_regex = Regex::new(r"^v\d+\.\d+\.\d+$").unwrap();
            version_regex.is_match(s)
        }

        if value == "gen2" {
            Ok(RuntimeSelector::Gen2(None))
        } else if let Some(sha) = value.strip_prefix("gen2:") {
            if is_valid_git_sha(sha) {
                Ok(RuntimeSelector::Gen2(Some(sha.to_string())))
            } else {
                Err(format!(
                    "The requested runtime version '{value}' does not name a valid git hash after 'gen2:'.",
                ))
            }
        } else if is_valid_git_sha(&value) {
            Ok(RuntimeSelector::Sha(value))
        } else if is_version_tag(&value) {
            Ok(RuntimeSelector::Version(value))
        } else {
            Err(format!(
                "The requested runtime version '{value}' is neither a valid version (vX.Y.Z) nor a valid git hash.",
            ))
        }
    }
}

/// SQL compiler family. This release supports `java`. To select it explicitly,
/// enable the experimental `compiler_selection` feature.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, ToSchema, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum CompilerFamily {
    #[default]
    Java,
}

impl<'de> Deserialize<'de> for CompilerFamily {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match String::deserialize(deserializer).as_deref() {
            Ok("java") => Ok(Self::Java),
            _ => Err(serde::de::Error::custom(
                "Invalid SQL compiler family. Only `java` is supported in this release. Set `compiler` to `java` or omit it.",
            )),
        }
    }
}

/// Program configuration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(default)]
pub struct ProgramConfig {
    /// Experimental. To select `java` explicitly, enable the `compiler_selection`
    /// unstable feature. Omit this field to use the default Java compiler.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compiler: Option<CompilerFamily>,

    /// Compilation profile.
    /// If none is specified, the compiler default compilation profile is used.
    pub profile: Option<CompilationProfile>,

    /// If `true` (default), when a prior compilation with the same checksum
    /// already exists, the output of that (i.e., binary) is used.
    /// Set `false` to always trigger a new compilation, which might take longer
    /// and as well can result in overriding an existing binary.
    pub cache: bool,

    /// Override runtime version of the pipeline being executed.
    ///
    /// Warning: This setting is experimental and may change in the future.
    /// Requires the platform to run with the unstable feature `runtime_version`
    /// enabled. Should only be used for testing purposes, and requires
    /// network access.
    ///
    /// A runtime version can be specified in the form of a version
    /// or SHA taken from the `feldera/feldera` repository main branch.
    ///
    /// Examples: `v0.96.0` or `f4dcac0989ca0fda7d2eb93602a49d007cb3b0ae`
    ///
    /// The value `gen2` names an engine rather than a runtime commit: the SQL
    /// compiler captures the circuit IR and the runner launches the Gen-2
    /// engine, so no pipeline binary is compiled. `gen2:<sha>` selects the
    /// engine build of that commit, where the runner supports it.
    ///
    /// A platform of version `0.x.y` may be capable of running future and past
    /// runtimes with versions `>=0.x.y` and `<=0.x.y` until breaking API changes happen,
    /// the exact bounds for each platform version are unspecified until we reach a
    /// stable version. Compatibility is only guaranteed if platform and runtime version
    /// are exact matches.
    ///
    /// Note that any enterprise features are currently considered to be part of
    /// the platform.
    ///
    /// If not set (null), the runtime version will be the same as the platform version.
    #[schema(value_type = Option<String>)]
    pub runtime_version: Option<RuntimeSelector>,

    /// Use the platform SQL compiler when a non-platform `runtime_version` is specified.
    ///
    /// Warning: This setting is experimental and may change in the future.
    /// Requires the platform to run with the unstable feature `runtime_version` enabled.
    ///
    /// When `false` (default), the SQL compiler matching the `runtime_version` is
    /// downloaded and used. When `true`, the platform's SQL compiler is used instead.
    ///
    /// Setting this to `true` avoids downloading the runtime-version-specific SQL
    /// compiler JAR (e.g., when network access is unavailable or slow), at the cost
    /// of potentially using a mismatched SQL compiler. The Rust runtime sources are
    /// still checked out and compiled from the requested `runtime_version`.
    ///
    /// Has no effect when `runtime_version` is not set or the platform does not have
    /// the unstable feature `runtime_version` enabled.
    pub use_platform_compiler: bool,
}

impl ProgramConfig {
    pub(crate) fn runtime_version(&self) -> RuntimeSelector {
        let rt = self.runtime_version.clone().unwrap_or_default();
        if has_unstable_feature("runtime_version") {
            rt
        } else if !has_unstable_feature("runtime_version") && !rt.is_platform() {
            warn!(
                "Runtime version {rt} specified but argument is ignored because the platform does not have the unstable feature `runtime_version` enabled."
            );
            RuntimeSelector::default()
        } else {
            RuntimeSelector::default()
        }
    }
}

impl Default for ProgramConfig {
    fn default() -> Self {
        Self {
            compiler: None,
            profile: None,
            cache: true,
            runtime_version: None,
            use_platform_compiler: false,
        }
    }
}

#[derive(ThisError, Serialize, Deserialize, PartialEq, Debug, ToSchema)]
pub enum ConnectorGenerationError {
    #[error("relation '{relation}': property '{key}' does not exist")]
    PropertyDoesNotExist {
        position: SourcePosition,
        relation: String,
        key: String,
    },
    // #[error("relation '{relation}': required property '{key}' is missing")]
    // PropertyMissing { position: SourcePosition, relation: String, key: String },
    #[error(
        "relation '{relation}': property '{key}' has value '{value}' which is invalid: {reason}"
    )]
    InvalidPropertyValue {
        position: SourcePosition,
        relation: String,
        key: String,
        /// `[REDACTED]` for the `connectors` property, which can hold inline
        /// credentials.
        value: String,
        reason: Box<String>, // Put into a Box because else the error type becomes too large according to clippy
    },
    #[error(
        "relation '{relation}': expected an input variant but got an output variant for connector '{connector_name}'"
    )]
    ExpectedInputConnector {
        position: SourcePosition,
        relation: String,
        connector_name: String,
    },
    #[error(
        "relation '{relation}': expected an output variant but got an input variant for connector '{connector_name}'"
    )]
    ExpectedOutputConnector {
        position: SourcePosition,
        relation: String,
        connector_name: String,
    },
    #[error(
        "relation '{relation}': encountered collision when using {{relation}}.{{connector_name}} as unique name: '{relation}.{connector_name}' is not unique"
    )]
    RelationConnectorNameCollision {
        position: SourcePosition,
        relation: String,
        connector_name: String,
    },
    #[error("error parsing program schema: {error}")]
    InvalidProgramSchema { error: String },
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize, ToSchema)]
struct NamedConnector {
    pub name: Option<String>,

    #[serde(flatten)]
    pub config: ConnectorConfig,
}

/// Parses the properties to create a vector of connectors with optional name and configuration.
/// It also returns the originating property value it parsed, which is used for error reporting
/// later on.
fn parse_named_connectors(
    relation: SqlIdentifier,
    properties: &BTreeMap<String, PropertyValue>,
) -> Result<(Vec<NamedConnector>, Option<PropertyValue>), ConnectorGenerationError> {
    match properties.get("connectors") {
        Some(value) => {
            let connectors =
                serde_json::from_str::<Vec<NamedConnector>>(&value.value).map_err(|e| {
                    ConnectorGenerationError::InvalidPropertyValue {
                        position: value.value_position,
                        relation: relation.sql_name(),
                        key: "connectors".to_string(),
                        // Both the value and serde's rejected token can hold credentials.
                        value: REDACTED.to_string(),
                        reason: Box::new(format!(
                            "{} at line {}, column {} within the connectors property",
                            feldera_types::config_diagnostics::deserialization_error(&e),
                            e.line(),
                            e.column(),
                        )),
                    }
                })?;
            for connector in &connectors {
                if let Some(name) = &connector.name {
                    validate_connector_name(name).map_err(|e| {
                        ConnectorGenerationError::InvalidPropertyValue {
                            position: value.value_position,
                            relation: relation.sql_name(),
                            key: "connectors".to_string(),
                            // The value can hold inline credentials.
                            value: REDACTED.to_string(),
                            reason: Box::new(format!("connector name '{name}' is not valid: {e}")),
                        }
                    })?;
                }
                connector.config.validate_queue_limits().map_err(|e| {
                    ConnectorGenerationError::InvalidPropertyValue {
                        position: value.value_position,
                        relation: relation.sql_name(),
                        key: "connectors".to_string(),
                        value: value.value.clone(),
                        reason: Box::new(e),
                    }
                })?;
            }
            Ok((connectors, Some(value.clone())))
        }
        None => Ok((vec![], None)),
    }
}

/// Receives a list of all connectors with for each:
/// - The name of the stream it belongs to
/// - (Optionally) given connector name scoped to stream
/// - Connector configuration
/// - Property value it was parsed from (for error reporting)
///
/// The stream and connector name are used to form the endpoint name as `{stream}.{connector}`.
/// If no connector name was given, it will be given the connector name `unnamed-{index}`, with the
/// index scoped to the stream. An error is returned if an endpoint name collides with another.
///
/// Returns the stream name, endpoint name, and connector configuration for each connector.
fn determine_connector_endpoint_names(
    connectors: Vec<(String, Option<String>, ConnectorConfig, PropertyValue)>,
) -> Result<Vec<(String, String, ConnectorConfig)>, ConnectorGenerationError> {
    let mut result = vec![];
    let mut existing_endpoints = vec![];
    let mut stream_counter: BTreeMap<String, u64> = BTreeMap::new();
    for (stream, given_connector_name, connector_config, origin_value) in connectors.into_iter() {
        // Given name is used if it exists, else it will default to `unnamed-{index}`
        let mut counter = stream_counter.get(&stream).copied().unwrap_or(0);
        let connector_name = given_connector_name.unwrap_or(format!("unnamed-{counter}"));
        counter += 1;
        stream_counter.insert(stream.clone(), counter);

        // The endpoint name is a combination of: `{stream}.{connector}`
        let endpoint_name = format!("{}.{connector_name}", SqlIdentifier::from(&stream).name());

        // The endpoint name can collide if:
        // - Two or more connectors are given the same name in the stream
        // - A connector is given the name `unnamed-0` and collides with the name generated for an
        //   unnamed connector at the first position
        if existing_endpoints.contains(&endpoint_name) {
            return Err(ConnectorGenerationError::RelationConnectorNameCollision {
                position: origin_value.value_position,
                relation: stream,
                connector_name,
            });
        }
        existing_endpoints.push(endpoint_name.clone());

        // Result has the stream, endpoint name, and connector configuration
        result.push((stream, endpoint_name, connector_config))
    }
    Ok(result)
}

/// Program information is the output of the SQL compiler.
///
/// It includes information needed for Rust compilation (e.g., generated Rust code)
/// as well as only for runtime (e.g., schema, input/output connectors).
#[derive(Deserialize, Serialize, Eq, PartialEq, Debug, Clone, ToSchema)]
pub struct ProgramInfo {
    /// Schema of the compiled SQL.
    pub schema: serde_json::Value,

    /// Generated main program Rust code: main.rs
    #[serde(default)] // TODO: when a breaking migration can happen, remove this default
    pub main_rust: String,

    /// Generated user defined function (UDF) stubs Rust code: stubs.rs
    #[serde(default)] // TODO: when a breaking migration can happen, remove this default
    pub udf_stubs: String,

    /// Dataflow graph of the program.
    #[serde(default)]
    pub dataflow: Option<Dataflow>,

    /// JIT circuit IR (`allOperators`) captured by the SQL compiler for Gen-2
    /// programs; the Gen-2 engine reads it to build the circuit.
    ///
    /// Not returned by the API. It runs to several MiB and reaches the pipeline
    /// through the program info artifact, so a pipeline read never carries it.
    #[serde(default)]
    pub circuit_ir: Option<serde_json::Value>,

    /// Input connectors derived from the schema.
    pub input_connectors: BTreeMap<Cow<'static, str>, InputEndpointConfig>,

    /// Output connectors derived from the schema.
    pub output_connectors: BTreeMap<Cow<'static, str>, OutputEndpointConfig>,
}

impl ProgramInfo {
    /// Extract fields from `ProgramInfo` to create a `PipelineConfigProgramInfo` instance.
    pub fn to_pipeline_config_program_info(&self) -> PipelineConfigProgramInfo {
        // Either payload is enough to build the `ProgramIr`. Keying it on `dataflow` alone
        // would make the circuit IR a passenger of an unrelated optional field: dropping
        // `--dataflow` for the Gen-2 engine (the dataflow graph is large and the engine
        // ignores it) would then start pipelines with no circuit and nothing to point at.
        let program_ir =
            (self.dataflow.is_some() || self.circuit_ir.is_some()).then(|| ProgramIr {
                mir: self
                    .dataflow
                    .as_ref()
                    .map(|d| d.mir.clone())
                    .unwrap_or_default(),
                program_schema: self.schema.clone(),
                circuit_ir: self.circuit_ir.clone(),
                udf_library: None,
            });

        PipelineConfigProgramInfo {
            inputs: self.input_connectors.clone(),
            outputs: self.output_connectors.clone(),
            program_ir,
        }
    }
}

/// Generates the program info using the program schema.
/// The info includes the schema and the input/output connectors derived from it.
pub fn generate_program_info(
    program_schema: serde_json::Value,
    main_rust: String,
    udf_stubs: String,
    dataflow: Option<Dataflow>,
    circuit_ir: Option<serde_json::Value>,
) -> Result<ProgramInfo, ConnectorGenerationError> {
    let program_schema_properties_only = ProgramSchemaPropertiesOnly::deserialize(&program_schema)
        .map_err(|e| ConnectorGenerationError::InvalidProgramSchema {
            error: e.to_string(),
        })?;

    // Input connectors
    let mut input_connectors = vec![];
    for input_relation in program_schema_properties_only.inputs {
        let (connectors, origin_value) =
            parse_named_connectors(input_relation.name.clone(), &input_relation.properties)?;
        for connector in connectors {
            let origin_value = origin_value
                .clone()
                .expect("Origin value cannot be None if connectors is non-empty");
            match connector.config.transport {
                TransportConfig::FileInput(_)
                | TransportConfig::NatsInput(_)
                | TransportConfig::KafkaInput(_)
                | TransportConfig::PubSubInput(_)
                | TransportConfig::UrlInput(_)
                | TransportConfig::S3Input(_)
                | TransportConfig::DeltaTableInput(_)
                | TransportConfig::PostgresInput(_)
                | TransportConfig::PostgresCdcInput(_)
                | TransportConfig::IcebergInput(_)
                | TransportConfig::S2Input(_)
                | TransportConfig::Datagen(_)
                | TransportConfig::Nexmark(_)
                | TransportConfig::EmptyInput => {}
                _ => {
                    return Err(ConnectorGenerationError::ExpectedInputConnector {
                        position: origin_value.value_position,
                        relation: input_relation.name.sql_name(),
                        connector_name: connector.name.unwrap_or("<unnamed>".to_string()),
                    });
                }
            }
            input_connectors.push((
                input_relation.name.sql_name(),
                connector.name,
                connector.config,
                origin_value,
            ));
        }
    }

    // Convert input connectors to ones with unique names which are turned into endpoints
    let mut inputs: BTreeMap<Cow<'static, str>, InputEndpointConfig> = BTreeMap::new();
    for (stream, endpoint_name, connector_config) in
        determine_connector_endpoint_names(input_connectors.clone())?
    {
        inputs.insert(
            Cow::from(endpoint_name),
            InputEndpointConfig {
                stream: Cow::from(stream),
                connector_config,
            },
        );
    }
    assert_eq!(inputs.len(), input_connectors.len());

    // Output connectors
    let mut output_connectors = vec![];
    for output_relation in &program_schema_properties_only.outputs {
        let (connectors, origin_value) =
            parse_named_connectors(output_relation.name.clone(), &output_relation.properties)?;
        for connector in connectors {
            let origin_value = origin_value
                .clone()
                .expect("Origin value cannot be None if connectors is non-empty");
            match connector.config.transport {
                TransportConfig::FileOutput(_)
                | TransportConfig::PostgresOutput(_)
                | TransportConfig::KafkaOutput(_)
                | TransportConfig::DeltaTableOutput(_)
                | TransportConfig::IcebergOutput(_)
                | TransportConfig::DynamoDBOutput(_)
                | TransportConfig::NatsOutput(_)
                | TransportConfig::RedisOutput(_)
                | TransportConfig::S2Output(_)
                | TransportConfig::NullOutput => {}
                _ => {
                    return Err(ConnectorGenerationError::ExpectedOutputConnector {
                        position: origin_value.value_position,
                        relation: output_relation.name.sql_name(),
                        connector_name: connector.name.unwrap_or("<unnamed>".to_string()),
                    });
                }
            }
            output_connectors.push((
                output_relation.name.sql_name(),
                connector.name,
                connector.config,
                origin_value,
            ));
        }
    }

    // Convert output connectors to ones with unique names which are turned into endpoints
    let mut outputs: BTreeMap<Cow<'static, str>, OutputEndpointConfig> = BTreeMap::new();
    for (stream, endpoint_name, connector_config) in
        determine_connector_endpoint_names(output_connectors.clone())?
    {
        outputs.insert(
            Cow::from(endpoint_name),
            OutputEndpointConfig {
                stream: Cow::from(stream),
                connector_config,
            },
        );
    }
    assert_eq!(outputs.len(), output_connectors.len());

    Ok(ProgramInfo {
        schema: program_schema,
        udf_stubs,
        main_rust,
        dataflow,
        circuit_ir,
        input_connectors: inputs,
        output_connectors: outputs,
    })
}

/// Generates the pipeline configuration derived from the runtime configuration.
///
/// The returned pipeline config leaves three fields empty (they will be populated later from
/// `ProgramInfo`): `inputs`, `outputs`, `program_ir`.
///
/// These fields are populated when starting the pipeline: the local runner pulls program
/// info from the compiler server and generates a config file itself. The k8s runner
/// only distributes the subset of the pipeline config generated here via ConfigMap;
/// the pipeline pulls the rest from the compiler server and merges the two in the startup
/// shell script.
pub fn generate_pipeline_config(
    pipeline_id: PipelineId,
    pipeline_name: &str,
    runtime_config: &RuntimeConfig,
) -> PipelineConfig {
    PipelineConfig {
        name: Some(format!("pipeline-{pipeline_id}")),
        given_name: Some(pipeline_name.to_string()),
        global: runtime_config.clone(),
        storage_config: None, // Set by the runner based on global field
        secrets_dir: None,
        multihost: if runtime_config.hosts > 1 {
            Some(MultihostConfig {
                hosts: runtime_config.hosts,
            })
        } else {
            None
        },
        inputs: BTreeMap::new(),
        outputs: BTreeMap::new(),
        program_ir: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CompilerFamily, ProgramConfig, RuntimeSelector, determine_connector_endpoint_names,
        generate_program_info, has_rust_udfs,
    };
    use crate::db::types::program::ConnectorGenerationError::RelationConnectorNameCollision;
    use feldera_types::config::{ConnectorConfig, TransportConfig};
    use feldera_types::program_schema::{
        ProgramSchema, PropertyValue, Relation, SourcePosition, SqlIdentifier,
    };
    use feldera_types::transport::datagen::DatagenInputConfig;
    use std::collections::BTreeMap;

    #[test]
    fn compiler_selection_preserves_explicit_java_and_rejects_unknown_families() {
        let default: ProgramConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(default.compiler.unwrap_or_default(), CompilerFamily::Java);
        assert!(
            serde_json::to_value(default)
                .unwrap()
                .get("compiler")
                .is_none()
        );

        let explicit: ProgramConfig = serde_json::from_str(r#"{"compiler":"java"}"#).unwrap();
        assert_eq!(explicit.compiler, Some(CompilerFamily::Java));
        assert_eq!(serde_json::to_value(explicit).unwrap()["compiler"], "java");
        for choice in serde_json::json!(["rust", "hybrid", "native", "Java", "", 1, {"java": null}])
            .as_array()
            .unwrap()
        {
            let config = serde_json::json!({"compiler": choice});
            let error = serde_json::from_value::<ProgramConfig>(config).unwrap_err();
            assert!(error.to_string().contains("Only `java` is supported"));
        }
    }

    #[test]
    fn test_runtime_version_validation() {
        assert!(RuntimeSelector::try_from("invalid".to_string()).is_err());
        assert!(RuntimeSelector::try_from("/bin/bash".to_string()).is_err());
        assert!(RuntimeSelector::try_from("v2".to_string()).is_err());
        assert!(RuntimeSelector::try_from("v0.3".to_string()).is_err());
        assert!(RuntimeSelector::try_from("v4.3".to_string()).is_err());
        assert!(RuntimeSelector::try_from("v0.0".to_string()).is_err());
        assert!(RuntimeSelector::try_from("0.0.0".to_string()).is_err());
        assert!(RuntimeSelector::try_from("v1.2.34".to_string()).is_ok());
        assert!(
            RuntimeSelector::try_from("d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b".to_string())
                .is_ok()
        );
        assert!(
            RuntimeSelector::try_from("d0b45d8f87056c9d2c89c6f63b2531b0c5905f9".to_string())
                .is_err()
        );
        assert!(
            RuntimeSelector::try_from("d0b45d8f87056c9d2c-9c6f63b2531b0c5905f9b".to_string())
                .is_err()
        );
    }

    /// `gen2` and `gen2:<sha>` both select the Gen2 engine, and both round-trip as strings.
    #[test]
    fn gen2_runtime_version_selects_an_engine_build() {
        let sha = "d0b45d8f87056c9d2c89c6f63b2531b0c5905f9b";
        for (value, engine_sha) in [
            ("gen2".to_string(), None),
            (format!("gen2:{sha}"), Some(sha)),
        ] {
            let selector = RuntimeSelector::try_from(value.clone()).unwrap();
            assert!(selector.is_gen2());
            assert_eq!(selector.gen2_engine_sha(), engine_sha);
            assert_eq!(selector.to_string(), value);
            assert_eq!(Option::<String>::from(selector), Some(value));
        }
        for invalid in ["gen2:", "gen2:main", "gen2:d0b45d8", "gen2:v0.1.0"] {
            assert!(
                RuntimeSelector::try_from(invalid.to_string()).is_err(),
                "{invalid}"
            );
        }
        assert_eq!(
            RuntimeSelector::try_from(sha.to_string())
                .unwrap()
                .gen2_engine_sha(),
            None
        );
    }

    #[test]
    fn gen2_sql_stage_reaches_success_directly() {
        use super::{ProgramStatus, validate_program_status_transition};
        // A Gen-2 program without Rust UDFs skips Rust compilation: the SQL compiler moves
        // the program from CompilingSql straight to Success.
        assert!(
            validate_program_status_transition(ProgramStatus::CompilingSql, ProgramStatus::Success)
                .is_ok()
        );
        // A Rust pipeline still reaches Success only through CompilingRust; the
        // SqlCompiled stage cannot jump straight to Success.
        assert!(
            validate_program_status_transition(ProgramStatus::SqlCompiled, ProgramStatus::Success)
                .is_err()
        );
    }

    #[test]
    #[rustfmt::skip]
    fn test_connector_endpoint_name_determination() {
        // Reuse the configuration as it is not used in the function
        let config = ConnectorConfig {
            send_snapshot: false,
            soft_delete: false,
            transport: TransportConfig::Datagen(DatagenInputConfig::default()),
            format: None,
            preprocessor: None,
            postprocessor: None,
            index: None,
            output_buffer_config: Default::default(),
            max_batch_size: Some(0),
            max_worker_batch_size: None,
            max_queued_records: 0,
            max_queued_size: None,
            paused: false,
            labels: vec![],
            start_after: None,
            distributed: false,
        };

        // Reuse property value as it is only used in the errors
        let property_value = PropertyValue {
            value: "".to_string(),
            key_position: SourcePosition {
                start_line_number: 1,
                start_column: 2,
                end_line_number: 3,
                end_column: 4,
            },
            value_position: SourcePosition {
                start_line_number: 5,
                start_column: 6,
                end_line_number: 7,
                end_column: 8,
            },
        };

        // Success: empty
        assert_eq!(determine_connector_endpoint_names(vec![]).unwrap(), vec![]);

        // Success: several combinations
        assert_eq!(
            determine_connector_endpoint_names(
                vec![
                    ("s1".to_string(), None, config.clone(), property_value.clone()),
                    ("s2".to_string(), Some("c1".to_string()), config.clone(), property_value.clone()),
                    ("s3".to_string(), None, config.clone(), property_value.clone()),
                    ("s3".to_string(), Some("c1".to_string()), config.clone(), property_value.clone()),
                    ("s4".to_string(), None, config.clone(), property_value.clone()),
                    ("s4".to_string(), Some("c2".to_string()), config.clone(), property_value.clone()),
                    ("s4".to_string(), None, config.clone(), property_value.clone()),
                    ("s4".to_string(), Some("c1".to_string()), config.clone(), property_value.clone()),
                ]
            ).unwrap(),
            vec![
                ("s1".to_string(), "s1.unnamed-0".to_string(), config.clone()),
                ("s2".to_string(), "s2.c1".to_string(), config.clone()),
                ("s3".to_string(), "s3.unnamed-0".to_string(), config.clone(),),
                ("s3".to_string(), "s3.c1".to_string(), config.clone()),
                ("s4".to_string(), "s4.unnamed-0".to_string(), config.clone()),
                ("s4".to_string(), "s4.c2".to_string(), config.clone()),
                ("s4".to_string(), "s4.unnamed-2".to_string(), config.clone()),
                ("s4".to_string(), "s4.c1".to_string(), config.clone()),
            ]
        );

        // Collision: unnamed-0
        assert_eq!(
            determine_connector_endpoint_names(
                vec![
                    ("s1".to_string(), None, config.clone(), property_value.clone()),
                    ("s1".to_string(), Some("unnamed-0".to_string()), config.clone(), property_value.clone()),
                ]
            ).unwrap_err(),
            RelationConnectorNameCollision {
                position: property_value.value_position,
                relation: "s1".to_string(),
                connector_name: "unnamed-0".to_string(),
            }
        );

        // Collision: given
        assert_eq!(
            determine_connector_endpoint_names(
                vec![
                    ("t1".to_string(), Some("example".to_string()), config.clone(), property_value.clone()),
                    ("t1".to_string(), Some("example".to_string()), config.clone(), property_value.clone()),
                ]
            ).unwrap_err(),
            RelationConnectorNameCollision {
                position: property_value.value_position,
                relation: "t1".to_string(),
                connector_name: "example".to_string(),
            }
        );
    }

    #[test]
    fn test_generate_program_info_accepts_s2_input() {
        let connectors = serde_json::json!([{
            "transport": {
                "name": "s2_input",
                "config": {
                    "basin": "my-basin",
                    "stream": "my-stream",
                    "auth_token": "token",
                    "start_from": "Beginning"
                }
            },
            "format": {
                "name": "json",
                "config": {
                    "update_format": "raw"
                }
            }
        }])
        .to_string();

        let property_value = PropertyValue {
            value: connectors,
            key_position: SourcePosition {
                start_line_number: 1,
                start_column: 1,
                end_line_number: 1,
                end_column: 10,
            },
            value_position: SourcePosition {
                start_line_number: 1,
                start_column: 11,
                end_line_number: 1,
                end_column: 100,
            },
        };

        let mut properties = BTreeMap::new();
        properties.insert("connectors".to_string(), property_value);

        let schema = ProgramSchema {
            inputs: vec![Relation::new(
                SqlIdentifier::from("events"),
                vec![],
                false,
                properties,
            )],
            outputs: vec![],
        };

        let program_info = generate_program_info(
            serde_json::to_value(schema).unwrap(),
            String::new(),
            String::new(),
            None,
            None,
        )
        .unwrap();
        assert!(
            program_info
                .input_connectors
                .contains_key("events.unnamed-0")
        );
    }

    /// A connector with a backpressure threshold of 0 never runs, so
    /// program info generation rejects it.
    #[test]
    fn zero_max_queued_records_is_rejected() {
        let program_info = |connector: serde_json::Value, input: bool| {
            let property_value = PropertyValue {
                value: serde_json::json!([connector]).to_string(),
                key_position: SourcePosition {
                    start_line_number: 1,
                    start_column: 1,
                    end_line_number: 1,
                    end_column: 10,
                },
                value_position: SourcePosition {
                    start_line_number: 1,
                    start_column: 11,
                    end_line_number: 1,
                    end_column: 100,
                },
            };
            let mut properties = BTreeMap::new();
            properties.insert("connectors".to_string(), property_value);
            let relation = Relation::new(SqlIdentifier::from("t"), vec![], false, properties);
            let schema = if input {
                ProgramSchema {
                    inputs: vec![relation],
                    outputs: vec![],
                }
            } else {
                ProgramSchema {
                    inputs: vec![],
                    outputs: vec![relation],
                }
            };
            generate_program_info(
                serde_json::to_value(schema).unwrap(),
                String::new(),
                String::new(),
                None,
                None,
            )
        };

        let input = serde_json::json!({
            "transport": {"name": "datagen", "config": {}},
            "max_queued_records": 0
        });
        let err = program_info(input, true).unwrap_err().to_string();
        assert!(
            err.contains("'max_queued_records' must be greater than 0"),
            "{err}"
        );

        let output = serde_json::json!({
            "transport": {"name": "null_output"},
            "max_queued_records": 0
        });
        let err = program_info(output, false).unwrap_err().to_string();
        assert!(
            err.contains("'max_queued_records' must be greater than 0"),
            "{err}"
        );

        let input = serde_json::json!({
            "transport": {"name": "datagen", "config": {}},
            "max_queued_records": 1
        });
        program_info(input, true).unwrap();
    }

    /// Rust code or dependencies count as Rust UDFs; whitespace does not.
    #[test]
    fn rust_udfs_detection() {
        assert!(!has_rust_udfs("", ""));
        assert!(!has_rust_udfs(" \n", "\t"));
        assert!(has_rust_udfs("pub fn f() {}", ""));
        assert!(has_rust_udfs("", "openssl-sys = \"0.9\""));
    }

    /// A malformed `connectors` property is reported without its value,
    /// which can hold inline credentials.
    #[test]
    fn malformed_connectors_property_error_omits_the_value() {
        use feldera_types::program_schema::{PropertyValue, SourcePosition, SqlIdentifier};
        let value = r#"[{"transport": {"name": "kafka_input", "config": {"kafka_options": {"sasl.password": "hunter2"}}}"#;
        let properties = std::collections::BTreeMap::from([(
            "connectors".to_string(),
            PropertyValue {
                value: value.to_string(),
                key_position: SourcePosition::default(),
                value_position: SourcePosition::default(),
            },
        )]);
        let error = super::parse_named_connectors(SqlIdentifier::new("t", false), &properties)
            .expect_err("the JSON is malformed");
        let text = error.to_string();
        assert!(!text.contains("hunter2"), "value in error: {text}");
        assert!(text.contains("connectors"), "property missing: {text}");
    }

    #[test]
    fn connectors_type_error_omits_rejected_scalar() {
        let properties = BTreeMap::from([(
            "connectors".to_string(),
            PropertyValue {
                value: "\"hunter2\"".to_string(),
                key_position: SourcePosition::default(),
                value_position: SourcePosition::default(),
            },
        )]);
        let error = super::parse_named_connectors(SqlIdentifier::new("t", false), &properties)
            .expect_err("a string is not a connector list");
        for text in [error.to_string(), serde_json::to_string(&error).unwrap()] {
            assert!(!text.contains("hunter2"), "{text}");
            assert!(text.contains("wrong type"), "{text}");
            assert!(text.contains("line 1"), "{text}");
        }
    }
}
