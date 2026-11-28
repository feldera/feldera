use crate::db::types::oidc_trust::claim_matches;
use crate::db::types::program::CompilationProfile;
use crate::db::types::role::Role;
use crate::db::types::version::Version;
use crate::db::{error::DBError, types::pipeline::PipelineId};
use crate::has_unstable_feature;
use crate::oidc::destination::TenantIssuerPolicy;
use actix_web::dev::ServiceRequest;
use actix_web::http::header;
use anyhow::{Context, Error as AnyError, Result as AnyResult};
use clap::Parser;
use feldera_types::config::ResourceConfig;
use feldera_types::size::ConfigSize;
use reqwest::Certificate;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{ResolvesClientCert, WebPkiServerVerifier};
use rustls::pki_types::PrivateKeyDer;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::server::danger::ClientCertVerifier;
use rustls::sign::CertifiedKey;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, Ipv4Addr};
use std::str::FromStr;
use std::sync::Arc;
use std::{
    env,
    fs::{canonicalize, create_dir_all, write},
    path::{Path, PathBuf},
    sync::Once,
    thread,
};
use time::{Duration, OffsetDateTime};
use tokio_postgres_rustls::MakeRustlsConnect;
use tracing::warn;

/// The default `platform_version` is formed using three compilation environment variables:
/// - `CARGO_PKG_VERSION` set by Cargo
/// - `FELDERA_PLATFORM_VERSION_SUFFIX` set by the custom `build.rs` script,
///   which is determined using the similarly named environment variable
///
/// ... and whether the `feldera-enterprise` or `feldera-enterprise-dev` feature is enabled.
fn default_platform_version() -> String {
    let suffix = env!("FELDERA_PLATFORM_VERSION_SUFFIX").to_string();
    let version = env!("CARGO_PKG_VERSION").to_string();
    let enterprise_build = if cfg!(feature = "feldera-enterprise-dev") {
        Some("enterprise-dev")
    } else if cfg!(feature = "feldera-enterprise") {
        Some("enterprise")
    } else {
        None
    };
    if let Some(enterprise_build) = enterprise_build {
        if suffix.is_empty() {
            format!("{version}+{enterprise_build}")
        } else {
            format!("{version}+{enterprise_build}.{suffix}")
        }
    } else if suffix.is_empty() {
        version
    } else {
        format!("{version}+{suffix}")
    }
}

/// Default working directory: ~/.feldera
fn default_working_directory() -> PathBuf {
    dirs::home_dir()
        .expect("Cannot infer a home directory. Please use CLI arguments to explicitly set working directories.")
        .join(".feldera")
}

/// Default embedded postgres working directory: ~/.feldera/data
fn default_pg_embed_working_directory() -> String {
    default_working_directory()
        .join("data")
        .into_os_string()
        .into_string()
        .unwrap()
}

fn default_pg_embed_port() -> u16 {
    8082
}

/// Default compiler working directory: ~/.feldera/compiler
fn default_compiler_working_directory() -> String {
    default_working_directory()
        .join("compiler")
        .into_os_string()
        .into_string()
        .unwrap()
}

/// Default local runner working directory: ~/.feldera/local-runner
fn default_local_runner_working_directory() -> String {
    default_working_directory()
        .join("local-runner")
        .into_os_string()
        .into_string()
        .unwrap()
}

#[cfg(feature = "postgresql_embedded")]
fn default_db_connection_string() -> String {
    "postgres-embed".to_string()
}

#[cfg(not(feature = "postgresql_embedded"))]
fn default_db_connection_string() -> String {
    "".to_string()
}

/// Default demos directory used by the API server.
fn default_demos_dir() -> Vec<String> {
    vec!["crates/pipeline-manager/demos/sql".to_string()]
}

/// Default value for individual_tenant flag.
fn default_individual_tenant() -> bool {
    true
}

/// Default value for provision_on_login flag.
fn default_provision_on_login() -> bool {
    true
}

/// Default audience claim value for OIDC authentication.
fn default_auth_audience() -> String {
    "feldera-api".to_string()
}

/// Default of [`ApiServerConfig::max_json_body_bytes`]: 64 MiB, large enough for big generated
/// SQL programs.
fn default_max_json_body_bytes() -> usize {
    64 * 1024 * 1024
}

/// Default role for an authenticated user with no explicit tenant membership.
fn default_default_role() -> Role {
    Role::Read
}

/// Parse the configured default role, restricting it to `read` or `write`
/// (a tenant `admin`/`owner` is never granted implicitly).
fn parse_default_role(s: &str) -> Result<Role, String> {
    match Role::from_str(s) {
        Ok(role @ (Role::Read | Role::Write)) => Ok(role),
        Ok(other) => Err(format!(
            "default role must be 'read' or 'write', not '{other}'"
        )),
        Err(e) => Err(e.to_string()),
    }
}

/// Default role granted to the login that first creates a tenant.
fn default_first_user_role() -> Role {
    Role::Admin
}

/// Parse the configured first-user role, restricting it to `read`, `write`, or
/// `admin` (`owner` is platform-wide, never a tenant membership).
fn parse_first_user_role(s: &str) -> Result<Role, String> {
    match Role::from_str(s) {
        Ok(role @ (Role::Read | Role::Write | Role::Admin)) => Ok(role),
        Ok(other) => Err(format!(
            "first user role must be 'read', 'write', or 'admin', not '{other}'"
        )),
        Err(e) => Err(e.to_string()),
    }
}

/// Default number of monitor events that are retained for each pipeline.
fn default_pipeline_monitor_events_retention() -> u32 {
    720
}

/// Determines the default amount of worker threads to spawn.
fn default_http_workers() -> usize {
    thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
}

/// Default timeout (in seconds) that the API server waits for the compiler to
/// validate or compile a program when serving the `/validate_program` and
/// `/diff` endpoints.
fn default_sql_compilation_timeout_secs() -> u64 {
    300
}

/// Override to inform the compiler where to locate the DBSP crates
/// it needs for Rust compilation.
fn default_dbsp_override_path() -> String {
    ".".to_string()
}

fn default_shadow_sql_compiler_timeout_secs() -> u64 {
    30
}

/// Location of the SQL compiler which the compiler needs to know to
/// perform SQL compilation.
fn default_sql_compiler_path() -> String {
    "sql-to-dbsp-compiler/SQL-compiler/target/sql2dbsp-jar-with-dependencies.jar".to_string()
}

/// The `feldera-udf` release that Gen2 UDFs build against by default.
const DEFAULT_GEN2_UDF_SDK_VERSION: &str = "0.0.1";

/// Default location of the Rust compilation `Cargo.lock`.
fn default_compilation_cargo_lock_path() -> String {
    "Cargo.lock".to_string()
}

fn default_sql_compiler_cache_url() -> String {
    "https://feldera-sql2dbsp.s3.us-west-1.amazonaws.com/".to_string()
}

/// The default Rust compilation profile.
fn default_compilation_profile() -> CompilationProfile {
    CompilationProfile::Optimized
}

/// Creates the directory.
fn help_create_dir(dir: &str) -> AnyResult<()> {
    create_dir_all(dir).map_err(|e| {
        AnyError::msg(format!(
            "unable to create or open working directory '{}': {e}",
            dir
        ))
    })?;
    Ok(())
}

/// Converts the directory or file path to an absolute path.
fn help_canonicalize_path(path: &str) -> AnyResult<String> {
    Ok(canonicalize(path)
        .map_err(|e| AnyError::msg(format!("error canonicalizing path '{}': {e}", path)))?
        .to_string_lossy()
        .into_owned())
}

/// This parses a CPU quantity string, which can be either in millicores
/// (e.g., "500m") or in cores (e.g., "0.5", "1", "2.25") and converts
/// it to an integer that defines the number of threads to spawn for the
/// given CPU quantity.
///
/// The input is expected to be in the Kubernetes CPU quantity format
/// described here.
fn cpu_quantity_to_workers(s: &str) -> Result<usize, String> {
    let quantity = if let Some(stripped) = s.strip_suffix('m') {
        let millicores: f64 = stripped.parse::<f64>().map_err(|e| {
            format!("Invalid worker count specified, valid examples: `2`, `0.5`, `500m`: {e}")
        })?;
        millicores / 1000.0
    } else {
        s.parse::<f64>().map_err(|e| {
            format!("Invalid worker count specified, valid values include: `2`, `0.5`, `500m`: {e}")
        })?
    };

    Ok(quantity.ceil().max(1.0) as usize)
}

/// Configuration common to API server, compiler and runner.
#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct CommonConfig {
    /// Platform version which is used to determine if an upgrade occurred.
    /// Default is determined at compile time.
    #[arg(long, default_value_t = default_platform_version())]
    pub platform_version: String,

    /// IP address on which the HTTP server of the API server, compiler, runner and pipelines bind themselves.
    /// This should be set to either `127.0.0.1` (default) or `0.0.0.0`.
    #[arg(long, default_value = "127.0.0.1")]
    pub bind_address: String,

    /// Host (hostname or IP address) at which the API HTTP server can be reached by the others.
    #[arg(long, default_value = "127.0.0.1")]
    pub api_host: String,

    /// Port used by the API server to both bind its HTTP server, and on which it can be reached.
    #[arg(long, default_value_t = 8080)]
    pub api_port: u16,

    /// Host (hostname or IP address) at which the compiler HTTP server can be reached by the others (e.g., pipelines).
    #[arg(long, default_value = "127.0.0.1")]
    pub compiler_host: String,

    /// Port used by the compiler to both bind its HTTP server, and on which it can be reached.
    #[arg(long, long, default_value_t = 8085)]
    pub compiler_port: u16,

    /// Maximum time in seconds the API server waits for the compiler to validate
    /// or compile a program when serving the `/validate_program` and `/diff`
    /// endpoints, before returning a timeout error. Prevents these requests from
    /// hanging indefinitely when the compiler is slow or unresponsive; large
    /// programs may require a higher value.
    #[arg(
        long,
        default_value_t = default_sql_compilation_timeout_secs(),
        env = "FELDERA_SQL_COMPILATION_TIMEOUT_SECS"
    )]
    pub sql_compilation_timeout_secs: u64,

    /// Host (hostname or IP address) at which the runner HTTP server can be reached by the others (e.g., API server).
    #[arg(long, default_value = "127.0.0.1")]
    pub runner_host: String,

    /// Port used by the runner to both bind its HTTP server, and on which it can be reached.
    #[arg(long, default_value_t = 8089)]
    pub runner_port: u16,

    /// How many HTTP worker threads to spawn for the HTTP runtime system.
    ///
    /// If not specified, it will default to using the number of available CPUs
    /// in the system.
    ///
    /// The input is expected to be in the Kubernetes CPU quantity format
    /// <https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#resource-units-in-kubernetes>
    ///
    /// EXAMPLES:
    ///
    /// - `0` -> 1 threads
    /// - `2` -> 2 threads
    /// - `0.5` -> 1 thread
    /// - `500m` -> 1 thread
    /// - `1500m` -> 1 thread
    #[arg(verbatim_doc_comment, long, default_value_t = default_http_workers(), env = "FELDERA_HTTP_WORKERS", value_parser = cpu_quantity_to_workers)]
    pub http_workers: usize,

    /// Enable experimental platform features.
    ///
    /// These features are not yet stable and may change or be removed in the future.
    ///
    /// Currently supported features:
    /// - `compiler_selection` allows a caller to set `program_config.compiler`.
    /// - `sql_shadow_compiler` permits `--shadow-sql-compiler` on the compiler server.
    /// - `runtime_version`: Allows to override the runtime version of a pipeline on the platform.
    /// - `testing`
    /// - `rust_compiler_full_cleanup`: the Rust compiler fully cleans up the target directory if the
    ///   disk space usage is approaching its limit, and the one of the Gen-2 UDF workspace too.
    #[arg(verbatim_doc_comment, long, env = "FELDERA_UNSTABLE_FEATURES")]
    pub unstable_features: Option<String>,

    /// Whether to enable TLS on the HTTP servers (API server, compiler, runner, pipelines).
    /// Iff true, is it allowed and required to set `https_tls_cert_path` and `https_tls_key_path`.
    #[arg(long, default_value_t = false, env = "FELDERA_ENABLE_HTTPS")]
    pub enable_https: bool,

    /// Path to the TLS x509 certificate PEM file (e.g., `/path/to/tls.crt`)
    /// that the pipeline manager should use.  The pipeline manager will connect
    /// to servers whose keys are signed by CAs along this chain.
    ///
    /// If the certificate is not self-signed, this PEM file should contain the complete bundle of
    /// the entire chain up until the root certificate authority (i.e., it should contain multiple
    /// `-----BEGIN CERTIFICATE----- (...) -----END CERTIFICATE-----` sections, starting with the
    /// leaf certificate and ending with the root certificate).
    #[arg(long, env = "FELDERA_HTTPS_TLS_CERT_PATH")]
    pub https_tls_cert_path: Option<String>,

    /// Path to the TLS key PEM file corresponding to the x509 certificate (e.g.,
    /// `/path/to/tls.key`) that the pipeline manager should use.
    ///
    /// Even if the certificate is not self-signed and the entire chain is provided in
    /// `https_tls_cert_path`, this PEM file should only contain the single private key of the leaf
    /// certificate.
    #[arg(long, env = "FELDERA_HTTPS_TLS_KEY_PATH")]
    pub https_tls_key_path: Option<String>,

    /// Path to an additional TLS x509 certificate PEM file (e.g.,
    /// `/path/to/tls.crt`).  The pipeline will connect to servers whose keys
    /// are signed by CAs along this chain.
    ///
    /// The pipeline manager supports two separate CAs:
    ///
    /// * `--https-tls-cert-path` is the CA that signs the wildcard certificate
    ///   that the pipeline manager itself, the compiler, and the runner use in
    ///   common.  This could be a private CA or part of the public web's PKI.
    ///   In deployments that lack a private CA, pipeline deployments also use
    ///   the same wildcard certificate.
    ///
    /// * `--private-ca-cert-path` is, optionally, a private CA that is not part
    ///   of the public web PKI and distinct from the former CA.  When it is
    ///   present, it signs the certificates for pipeline deployments.
    ///   Multihost pipeline deployments require a private CA to be provided
    ///   because their DNS names are in a subdomain of the main Feldera domain,
    ///   so the wildcard certificate that covers the pipeline manager (etc.)
    ///   cannot cover the pipeline deployments since wildcards are for a single
    ///   level only.
    ///
    /// If the certificate is not self-signed, this PEM file should contain the complete bundle of
    /// the entire chain up until the root certificate authority (i.e., it should contain multiple
    /// `-----BEGIN CERTIFICATE----- (...) -----END CERTIFICATE-----` sections, starting with the
    /// leaf certificate and ending with the root certificate).
    #[arg(long, env = "FELDERA_CA_CERT_PATH")]
    pub private_ca_cert_path: Option<String>,

    /// Path to the TLS x509 client certificate PEM file that the HTTPS clients present for
    /// mutual TLS (mTLS) to servers that request one: the compiler and runner servers with
    /// `--require-client-certificates`, and pipelines. Requires `--enable-https`.
    ///
    /// The clients read the file again at most once per minute, so a renewed certificate
    /// takes effect without a restart.
    #[arg(
        long,
        env = "FELDERA_HTTPS_CLIENT_CERT_PATH",
        requires = "https_client_key_path"
    )]
    pub https_client_cert_path: Option<String>,

    /// Path to the TLS key PEM file of `--https-client-cert-path`.
    #[arg(
        long,
        env = "FELDERA_HTTPS_CLIENT_KEY_PATH",
        requires = "https_client_cert_path"
    )]
    pub https_client_key_path: Option<String>,

    /// Whether the control plane services, except the API server, require callers to present
    /// a client certificate that the private CA (the first certificate of
    /// `--private-ca-cert-path`) signed, and admit each caller only to its own routes.
    #[arg(
        long,
        default_value_t = false,
        env = feldera_mtls::REQUIRE_CLIENT_CERTIFICATES_ENV
    )]
    pub require_client_certificates: bool,

    /// Number of monitor events that are retained for each pipeline.
    #[arg(long, default_value_t = default_pipeline_monitor_events_retention(), env = "FELDERA_PIPELINE_MONITOR_EVENTS_RETENTION")]
    pub pipeline_monitor_events_retention: u32,

    /// Whether to disable cluster monitoring of its own (Kubernetes) resources.
    #[arg(
        long,
        default_value_t = false,
        env = "FELDERA_DISABLE_CLUSTER_MONITOR_RESOURCES"
    )]
    pub disable_cluster_monitor_resources: bool,

    /// Whether pipelines may have Rust UDFs (`udf_rust` and `udf_toml`).
    /// Rust UDFs and their dependencies compile to native code, allow them
    /// only when pipeline authors are trusted.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true, env = "FELDERA_ALLOW_RUST_UDFS")]
    pub allow_rust_udfs: bool,
}

impl CommonConfig {
    fn ensure_testing_https_cert_key(&mut self) -> AnyResult<()> {
        if !self.enable_https || !has_unstable_feature("testing") {
            return Ok(());
        }

        if self.https_tls_cert_path.is_some() || self.https_tls_key_path.is_some() {
            return Ok(());
        }

        let mut params = rcgen::CertificateParams::default();
        params.distinguished_name = {
            let mut name = rcgen::DistinguishedName::new();
            name.push(rcgen::DnType::CommonName, "localhost");
            name
        };
        params.subject_alt_names = vec![
            rcgen::SanType::DnsName("localhost".try_into()?),
            rcgen::SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        ];
        params.not_before = OffsetDateTime::now_utc();
        params.not_after = params.not_before + Duration::days(30);

        let key_pair = rcgen::KeyPair::generate()?;
        let certificate = params.self_signed(&key_pair)?;

        let cert_pem = certificate.pem().into_bytes();
        let key_pem = key_pair.serialize_pem().into_bytes();

        let dir = env::temp_dir().join("feldera-testing-https");
        create_dir_all(&dir)?;
        let cert_path = dir.join(format!("tls-{}.crt", std::process::id()));
        let key_path = dir.join(format!("tls-{}.key", std::process::id()));
        write(&cert_path, cert_pem)?;
        write(&key_path, key_pem)?;

        self.https_tls_cert_path = Some(cert_path.to_string_lossy().into_owned());
        self.https_tls_key_path = Some(key_path.to_string_lossy().into_owned());

        // Avoid rustls SNI warnings in testing mode by preferring
        // DNS names over IP literals for intra-manager HTTPS requests.
        if self.api_host == "127.0.0.1" {
            self.api_host = "localhost".to_string();
        }
        if self.compiler_host == "127.0.0.1" {
            self.compiler_host = "localhost".to_string();
        }
        if self.runner_host == "127.0.0.1" {
            self.runner_host = "localhost".to_string();
        }

        Ok(())
    }

    /// Converts all paths in the `self` to absolute paths.
    pub fn canonicalize(mut self) -> AnyResult<Self> {
        self.ensure_testing_https_cert_key()?;
        let _ = self.https_config();
        if let Some(https_tls_cert_path) = self.https_tls_cert_path {
            self.https_tls_cert_path = Some(help_canonicalize_path(&https_tls_cert_path)?);
        }
        if let Some(https_tls_key_path) = self.https_tls_key_path {
            self.https_tls_key_path = Some(help_canonicalize_path(&https_tls_key_path)?);
        }
        if let Some(private_ca_cert_path) = self.private_ca_cert_path {
            self.private_ca_cert_path = Some(help_canonicalize_path(&private_ca_cert_path)?);
        }
        if self.https_client_cert_path.is_some() && !self.enable_https {
            return Err(AnyError::msg(
                "--https-client-cert-path requires --enable-https: client certificates are sent only over HTTPS",
            ));
        }
        if self.require_client_certificates && !self.enable_https {
            return Err(AnyError::msg(
                "--require-client-certificates requires --enable-https: client certificates are sent only over HTTPS",
            ));
        }
        if self.require_client_certificates && self.private_ca_cert_path.is_none() {
            return Err(AnyError::msg(
                "--require-client-certificates requires --private-ca-cert-path, the CA that signs the client certificates",
            ));
        }
        if let Some(https_client_cert_path) = self.https_client_cert_path {
            self.https_client_cert_path = Some(help_canonicalize_path(&https_client_cert_path)?);
        }
        if let Some(https_client_key_path) = self.https_client_key_path {
            self.https_client_key_path = Some(help_canonicalize_path(&https_client_key_path)?);
        }
        if let (Some(cert_path), Some(key_path)) =
            (&self.https_client_cert_path, &self.https_client_key_path)
        {
            read_certified_key(cert_path, key_path)
                .context("--https-client-cert-path and --https-client-key-path")?;
        }
        Ok(self)
    }

    /// Parses the HTTPS configuration arguments.
    /// If HTTPS is enabled, returns a pair of strings `Some((certificate path, key path))`.
    /// Otherwise, if HTTPS is not enabled, returns `None`.
    pub fn https_config(&self) -> Option<(String, String)> {
        if self.enable_https
            || self.https_tls_cert_path.is_some()
            || self.https_tls_key_path.is_some()
        {
            assert!(
                self.enable_https,
                "--enable-https is required to pass --https-tls-cert-path or --https-tls-key-path"
            );
            let https_tls_cert_path = self
                .https_tls_cert_path
                .as_ref()
                .expect("CLI argument --https-tls-cert-path is required");
            let https_tls_key_path = self
                .https_tls_key_path
                .as_ref()
                .expect("CLI argument --https-tls-key-path is required");
            Some((https_tls_cert_path.clone(), https_tls_key_path.clone()))
        } else {
            None
        }
    }

    /// Returns the URL scheme for HTTP requests to the other services:
    /// `https` if HTTPS is enabled, otherwise `http`.
    pub fn http_scheme(&self) -> &'static str {
        if self.enable_https { "https" } else { "http" }
    }

    /// Returns the URL scheme for websocket connections:
    /// `wss` if HTTPS is enabled, otherwise `ws`.
    pub fn ws_scheme(&self) -> &'static str {
        if self.enable_https { "wss" } else { "ws" }
    }

    /// Returns the URL of `path` on the server at `host:port`. An empty `path` gives the origin only.
    fn service_url(&self, host: &str, port: u16, path: &str) -> String {
        let scheme = self.http_scheme();
        if path.is_empty() {
            format!("{scheme}://{host}:{port}")
        } else {
            format!("{scheme}://{host}:{port}/{path}")
        }
    }

    /// Returns the URL of `path` on the API server.
    pub fn api_url(&self, path: &str) -> String {
        self.service_url(&self.api_host, self.api_port, path)
    }

    /// Returns the base URL of the API server and web console at `host`: the origin plus
    /// the HTTP base path. `base_path` is empty or starts with `/`.
    pub fn api_base_url(&self, host: &str, base_path: &str) -> String {
        self.service_url(host, self.api_port, base_path.trim_start_matches('/'))
    }

    /// Returns the URL of `path` on the compiler server.
    pub fn compiler_url(&self, path: &str) -> String {
        self.service_url(&self.compiler_host, self.compiler_port, path)
    }

    /// Returns the compiler URL that serves the pipeline binary or UDF library with these checksums.
    pub fn compiler_binary_url(
        &self,
        pipeline_id: PipelineId,
        program_version: Version,
        source_checksum: &str,
        integrity_checksum: &str,
    ) -> String {
        self.compiler_url(&format!(
            "binary/{pipeline_id}/{program_version}/{source_checksum}/{integrity_checksum}"
        ))
    }

    /// Returns the compiler URL that serves the program info with these checksums.
    pub fn compiler_program_info_url(
        &self,
        pipeline_id: PipelineId,
        program_version: Version,
        source_checksum: &str,
        integrity_checksum: &str,
    ) -> String {
        self.compiler_url(&format!(
            "program_info/{pipeline_id}/{program_version}/{source_checksum}/{integrity_checksum}"
        ))
    }

    /// Returns the compiler URL that checks if the compilation artifacts with these checksums exist.
    pub fn compiler_artifacts_url(
        &self,
        pipeline_id: PipelineId,
        program_version: Version,
        source_checksum: &str,
        binary_integrity_checksum: &str,
        program_info_integrity_checksum: &str,
    ) -> String {
        self.compiler_url(&format!(
            "artifacts/{pipeline_id}/{program_version}/{source_checksum}/{binary_integrity_checksum}/{program_info_integrity_checksum}"
        ))
    }

    /// Returns the URL of `path` on the runner server.
    pub fn runner_url(&self, path: &str) -> String {
        self.service_url(&self.runner_host, self.runner_port, path)
    }

    /// Returns the runner URL of the logs of the pipeline. An empty `query_string` adds no `?`.
    pub fn runner_logs_url(&self, pipeline_id: PipelineId, query_string: &str) -> String {
        if query_string.is_empty() {
            self.runner_url(&format!("logs/{pipeline_id}"))
        } else {
            self.runner_url(&format!("logs/{pipeline_id}?{query_string}"))
        }
    }

    /// Returns the HTTP URL of `endpoint` on the pipeline at `location`.
    pub fn pipeline_url(&self, location: &str, endpoint: &str, query_string: &str) -> String {
        format!(
            "{}://{location}/{endpoint}?{query_string}",
            self.http_scheme()
        )
    }

    /// Returns the websocket URL of `endpoint` on the pipeline at `location`.
    pub fn pipeline_ws_url(&self, location: &str, endpoint: &str, query_string: &str) -> String {
        format!(
            "{}://{location}/{endpoint}?{query_string}",
            self.ws_scheme()
        )
    }

    /// Creates the `ServerConfig` for the HTTP servers of the API server, compiler and runner if
    /// HTTPS is enabled. Otherwise, returns `None`.
    pub fn https_server_config(&self) -> Option<rustls::ServerConfig> {
        self.https_server_config_with_client_verifier(WebPkiClientVerifier::no_client_auth())
    }

    /// Creates the `ServerConfig` of the compiler and runner servers: like
    /// [`Self::https_server_config`], and with `--require-client-certificates` it also
    /// verifies client certificates against the private CA.
    pub(crate) fn internal_https_server_config(&self) -> Option<rustls::ServerConfig> {
        if !self.require_client_certificates {
            return self.https_server_config();
        }
        assert!(
            self.enable_https,
            "--require-client-certificates requires --enable-https"
        );
        let ca_path = self.private_ca_cert_path.as_ref().expect(
            "--require-client-certificates requires --private-ca-cert-path, the CA that signs client certificates",
        );
        let ca_chain = read_certificate_chain(ca_path)
            .unwrap_or_else(|e| panic!("private CA certificate: {e:#}"));
        let verifier = feldera_mtls::client_certificate_verifier(&ca_chain)
            .unwrap_or_else(|e| panic!("private CA certificate '{ca_path}': {e}"));
        self.https_server_config_with_client_verifier(verifier)
    }

    /// Like [`Self::https_server_config`], with `client_verifier` deciding which client
    /// certificates the server requests and accepts.
    fn https_server_config_with_client_verifier(
        &self,
        client_verifier: Arc<dyn ClientCertVerifier>,
    ) -> Option<rustls::ServerConfig> {
        let (https_tls_cert_path, https_tls_key_path) = self.https_config()?;

        // Load in certificate (public)
        let cert_chain = CertificateDer::pem_file_iter(https_tls_cert_path)
            .expect("HTTPS TLS certificate should be read")
            .flatten()
            .collect();

        // Load in key (private)
        let key_der =
            PrivateKeyDer::from_pem_file(https_tls_key_path).expect("HTTPS TLS key should be read");

        // Server configuration
        let server_config = rustls::ServerConfig::builder()
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(cert_chain, key_der)
            .expect("server configuration should be built using the certificate and private key");
        feldera_observability::fips::log_rustls_fips_status(
            "HTTPS server config",
            server_config.fips(),
        );

        Some(server_config)
    }

    fn ca_cert_paths(&self) -> Vec<&String> {
        let mut paths = Vec::with_capacity(2);
        if let Some(https_tls_cert_path) = &self.https_tls_cert_path {
            paths.push(https_tls_cert_path);
        }
        if let Some(private_ca_cert_path) = &self.private_ca_cert_path {
            paths.push(private_ca_cert_path);
        }
        paths
    }

    /// The roots this deployment configured, for a client that must keep
    /// trusting the public web PKI as well.
    ///
    /// [`Self::reqwest_client`] replaces the root store outright, which suits a
    /// call that only ever reaches this deployment. An OIDC fetch is different:
    /// it may reach a public provider or one sitting behind these certificates,
    /// so it adds them to the platform's roots rather than replacing them.
    pub async fn configured_root_certificates(&self) -> AnyResult<Vec<Certificate>> {
        let mut roots = Vec::new();
        for path in self.ca_cert_paths() {
            let pem = tokio::fs::read(path)
                .await
                .with_context(|| format!("reading CA certificate '{path}'"))?;
            roots.extend(
                Certificate::from_pem_bundle(&pem)
                    .with_context(|| format!("parsing CA certificate '{path}'"))?,
            );
        }
        Ok(roots)
    }

    /// The TLS configuration of [`Self::awc_client`] and [`Self::reqwest_client`]. It trusts
    /// only the root (last) certificate of each configured CA bundle, and presents the
    /// `--https-client-cert-path` certificate to servers that request a client certificate.
    pub(crate) fn https_client_tls_config(&self) -> ClientConfig {
        let mut root_cert_store = RootCertStore::empty();
        for path in self.ca_cert_paths() {
            let cert_chain: Vec<_> = CertificateDer::pem_file_iter(path)
                .expect("HTTPS TLS certificate should be read")
                .flatten()
                .collect();
            let root_cert = cert_chain
                .last()
                .expect("At least one HTTPS TLS certificate should be present")
                .clone();
            root_cert_store
                .add(root_cert)
                .expect("Root HTTPS TLS certificate should be parsed");
        }
        let builder = ClientConfig::builder().with_root_certificates(root_cert_store);
        let config = match (&self.https_client_cert_path, &self.https_client_key_path) {
            // `canonicalize` loaded the files at startup, so only their first load can fail.
            (Some(cert_path), Some(key_path)) => builder.with_client_cert_resolver(
                ClientCertificateFiles::shared(cert_path, key_path)
                    .unwrap_or_else(|error| panic!("HTTPS client certificate: {error:#}")),
            ),
            _ => builder.with_no_client_auth(),
        };
        feldera_observability::fips::log_rustls_fips_status("HTTPS client config", config.fips());
        config
    }

    /// Creates `awc` client.
    ///
    /// - If HTTPS is enabled for Feldera HTTP servers, the client will only have our root HTTPS
    ///   certificate as the only valid one. As such, it will be only able to connect to servers
    ///   that have a certificate signed by the root certificate.
    ///   Unfortunately, it is not possible to configure `awc` to refuse to connect over HTTP at all.
    ///
    /// - If HTTPS is not enabled for Feldera HTTP servers, it will return the default client which can
    ///   connect to both HTTP and HTTPS (for any valid system certificates).
    ///
    /// # Why both [awc] and [reqwest]?
    ///
    /// The pipeline manager uses both [awc] and [reqwest]:
    ///
    /// - `awc` supports websockets but `reqwest` did not at the time we added
    ///   `awc`.  (Now there is the `reqwest_websocket` crate, which can't be
    ///   much worse than `awc` since `awc` can send mangled frames to the
    ///   client sometimes.)
    ///
    /// - `awc` is conveniently coupled with `actix-web` typewise.
    ///
    /// but:
    ///
    /// - `reqwest` is `Send + Sync`.
    ///
    /// - `reqwest` has an HTTPS-only mode.
    pub fn awc_client(&self) -> awc::Client {
        if self.https_config().is_some() {
            // In the `awc` implementation, the connection is kept open for endpoints that return a
            // streaming response (e.g., `/logs`) when they are half closed. As a workaround,
            // increase the max connections limit to 25'000. This is also the default maximum number
            // of connections for an actix server.
            awc::Client::builder()
                .connector(
                    awc::Connector::new()
                        .rustls_0_23(Arc::new(self.https_client_tls_config()))
                        .limit(25000),
                )
                .finish()
        } else {
            awc::Client::builder()
                .connector(awc::Connector::new().limit(25000))
                .finish()
        }
    }

    /// Creates `reqwest` client.
    ///
    /// - If HTTPS is enabled for Feldera HTTP servers, the client will only have our root
    ///   HTTPS certificate as the only valid one. As such, it will be only able to connect to
    ///   servers that have a certificate signed by the root certificate.
    ///   It will refuse to connect over HTTP at all.
    ///
    /// - If HTTPS is not enabled for Feldera HTTP servers, it will return the default client which can
    ///   connect to both HTTP and HTTPS (for any valid system certificates).
    ///
    /// # Why both [awc] and [reqwest]?
    ///
    /// See [Self::awc_client].
    pub async fn reqwest_client(&self) -> reqwest::Client {
        if self.https_config().is_some() {
            reqwest::ClientBuilder::new()
                .https_only(true) // Only connect to HTTPS
                .use_preconfigured_tls(self.https_client_tls_config())
                .build()
                .expect("HTTPS client should be built")
        } else {
            reqwest::Client::new()
        }
    }

    #[cfg(test)]
    pub(crate) fn test_config() -> Self {
        Self {
            bind_address: "127.0.0.1".to_string(),
            api_host: "127.0.0.1".to_string(),
            api_port: 8080,
            compiler_host: "127.0.0.1".to_string(),
            compiler_port: 8085,
            sql_compilation_timeout_secs: 120,
            runner_host: "127.0.0.1".to_string(),
            runner_port: 8089,
            platform_version: "v0".to_string(),
            http_workers: 1,
            unstable_features: None,
            enable_https: false,
            https_tls_cert_path: None,
            https_tls_key_path: None,
            private_ca_cert_path: None,
            https_client_cert_path: None,
            https_client_key_path: None,
            require_client_certificates: false,
            pipeline_monitor_events_retention: 720,
            disable_cluster_monitor_resources: false,
            allow_rust_udfs: true,
        }
    }
}

/// How long a TLS client presents a client certificate before it reads the files again.
const CLIENT_CERTIFICATE_RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// A client certificate and key that a TLS client presents. The files are read again
/// after [`CLIENT_CERTIFICATE_RELOAD_INTERVAL`], so a certificate that cert-manager renews in
/// a mounted secret takes effect without a restart.
#[derive(Debug)]
struct ClientCertificateFiles {
    cert_path: String,
    key_path: String,
    loaded: std::sync::Mutex<(std::time::Instant, Arc<CertifiedKey>)>,
}

/// The client certificate files of each (certificate, key) path pair. Every HTTPS client of
/// the process shares them, so a client built per request keeps the last certificate that
/// loaded instead of reading the files again.
static SHARED_CLIENT_CERTIFICATE_FILES: std::sync::LazyLock<
    std::sync::Mutex<ClientCertificateFilesByPaths>,
> = std::sync::LazyLock::new(Default::default);

type ClientCertificateFilesByPaths =
    std::collections::HashMap<(String, String), Arc<ClientCertificateFiles>>;

impl ClientCertificateFiles {
    /// The shared files for these paths, loaded on first use.
    fn shared(cert_path: &str, key_path: &str) -> AnyResult<Arc<Self>> {
        let mut shared = SHARED_CLIENT_CERTIFICATE_FILES.lock().unwrap();
        let paths = (cert_path.to_string(), key_path.to_string());
        if let Some(files) = shared.get(&paths) {
            return Ok(files.clone());
        }
        let files = Arc::new(Self::load(cert_path, key_path)?);
        shared.insert(paths, files.clone());
        Ok(files)
    }

    fn load(cert_path: &str, key_path: &str) -> AnyResult<Self> {
        let certified_key = read_certified_key(cert_path, key_path)?;
        Ok(Self {
            cert_path: cert_path.to_string(),
            key_path: key_path.to_string(),
            loaded: std::sync::Mutex::new((std::time::Instant::now(), certified_key)),
        })
    }
}

impl ResolvesClientCert for ClientCertificateFiles {
    fn resolve(
        &self,
        _root_hint_subjects: &[&[u8]],
        _sigschemes: &[SignatureScheme],
    ) -> Option<Arc<CertifiedKey>> {
        let mut loaded = self.loaded.lock().unwrap();
        if loaded.0.elapsed() >= CLIENT_CERTIFICATE_RELOAD_INTERVAL {
            loaded.0 = std::time::Instant::now();
            match read_certified_key(&self.cert_path, &self.key_path) {
                Ok(certified_key) => loaded.1 = certified_key,
                Err(error) => warn!("Keeping the previous HTTPS client certificate: {error:#}"),
            }
        }
        Some(loaded.1.clone())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// Reads the certificates of a PEM file, of which there must be at least one.
fn read_certificate_chain(path: &str) -> AnyResult<Vec<CertificateDer<'static>>> {
    let cert_chain = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("reading certificate '{path}'"))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parsing certificate '{path}'"))?;
    if cert_chain.is_empty() {
        return Err(AnyError::msg(format!(
            "certificate file '{path}' holds no certificate"
        )));
    }
    Ok(cert_chain)
}

/// Reads a certificate chain and its private key from PEM files, and checks that they match.
fn read_certified_key(cert_path: &str, key_path: &str) -> AnyResult<Arc<CertifiedKey>> {
    let cert_chain = read_certificate_chain(cert_path)?;
    let key_der = PrivateKeyDer::from_pem_file(key_path)
        .with_context(|| format!("reading private key '{key_path}'"))?;
    let certified_key =
        CertifiedKey::from_der(cert_chain, key_der, &feldera_mtls::crypto_provider())
            .with_context(|| format!("loading certificate '{cert_path}' with key '{key_path}'"))?;
    Ok(Arc::new(certified_key))
}

/// Embedded Postgres configuration.
#[derive(Parser, Deserialize, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct PgEmbedConfig {
    /// Directory where the embedded Postgres instance stores its data.
    #[serde(default = "default_pg_embed_working_directory")]
    #[arg(long, default_value_t = default_pg_embed_working_directory())]
    pub pg_embed_working_directory: String,

    /// Port the embedded Postgres instance listens on.
    #[serde(default = "default_pg_embed_port")]
    #[arg(long, default_value_t = default_pg_embed_port(), env = "FELDERA_PG_EMBED_PORT")]
    pub pg_embed_port: u16,
}

impl PgEmbedConfig {
    /// Converts all directory paths in the `self` to absolute paths.
    pub fn canonicalize(mut self) -> AnyResult<Self> {
        help_create_dir(&self.pg_embed_working_directory)?;
        self.pg_embed_working_directory = help_canonicalize_path(&self.pg_embed_working_directory)?;
        Ok(self)
    }

    #[cfg(feature = "postgresql_embedded")]
    pub(crate) fn pg_embed_data_dir(&self) -> PathBuf {
        Path::new(&self.pg_embed_working_directory).to_path_buf()
    }
}

/// Database configuration.
#[derive(Parser, Deserialize, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct DatabaseConfig {
    /// Point to a relational database to use for state management. Accepted
    /// values are `postgres://<host>:<port>` or `postgres-embed`. For
    /// postgres-embed we create a DB in the current working directory. For
    /// postgres, we use the connection string as provided.
    #[serde(default = "default_db_connection_string")]
    #[arg(long, default_value_t = default_db_connection_string())]
    pub db_connection_string: String,

    /// Create a TLS connector by loading a certificate from the path specified argument.
    ///
    /// If the argument is not set, the connector still negotiates TLS when the
    /// server offers it and verifies the server against the system trust roots.
    #[arg(long, env = "FELDERA_DB_TLS_CERT_PATH")]
    pub db_tls_certificate_path: Option<String>,

    /// Disables TLS certificate verification.
    #[serde(default)]
    #[arg(long, env = "FELDERA_DB_TLS_DISABLE_VERIFY")]
    pub disable_tls_verify: bool,

    /// Disables TLS hostname verification.
    #[serde(default)]
    #[arg(long, env = "FELDERA_DB_TLS_DISABLE_HOSTNAME_VERIFY")]
    pub disable_tls_hostname_verify: bool,
}

impl DatabaseConfig {
    pub fn new(db_connection_string: String, db_tls_certificate_path: Option<String>) -> Self {
        Self {
            db_connection_string,
            db_tls_certificate_path,
            disable_tls_verify: false,
            disable_tls_hostname_verify: false,
        }
    }

    pub(crate) fn tokio_postgres_config(
        &self,
    ) -> Result<tokio_postgres::Config, tokio_postgres::Error> {
        #[cfg(test)]
        {
            if self.uses_pg_client_config() {
                return Ok(pg_client_config::load_config(None).unwrap());
            }
        }
        let connection_str = self.database_connection_string();
        connection_str.parse::<tokio_postgres::Config>()
    }

    #[cfg(feature = "postgresql_embedded")]
    pub(crate) fn uses_postgres_embed(&self) -> bool {
        self.db_connection_string.starts_with("postgres-embed")
    }

    #[cfg(test)]
    pub(crate) fn uses_pg_client_config(&self) -> bool {
        self.db_connection_string
            .starts_with("postgres-pg-client-embed")
    }

    /// Database connection string.
    fn database_connection_string(&self) -> String {
        if self.db_connection_string.starts_with("postgres") {
            // this starts_with works for `postgres://`, `postgres-embed` and `postgres-pg-client-embed`
            self.db_connection_string.clone()
        } else {
            panic!("Invalid connection string {}", self.db_connection_string)
        }
    }

    pub(crate) fn tls_connector(&self) -> Result<MakeRustlsConnect, DBError> {
        let mut roots = RootCertStore::empty();
        if let Some(ca_path) = &self.db_tls_certificate_path {
            let pem = std::fs::read(ca_path).map_err(|e| DBError::TlsConnection {
                hint: format!("Unable to read TLS certificate at {ca_path:?}"),
                error: Some(e.to_string()),
            })?;
            let certs: Result<Vec<_>, _> = rustls_pemfile::certs(&mut pem.as_slice()).collect();
            let certs = certs.map_err(|e| DBError::TlsConnection {
                hint: format!("Unable to parse TLS certificate at {ca_path:?}"),
                error: Some(e.to_string()),
            })?;
            for cert in certs {
                roots.add(cert).map_err(|e| DBError::TlsConnection {
                    hint: format!("Unable to trust TLS certificate at {ca_path:?}"),
                    error: Some(e.to_string()),
                })?;
            }
        } else {
            // use the system trust store.
            let native =
                rustls_native_certs::load_native_certs().map_err(|e| DBError::TlsConnection {
                    hint: "Unable to load the system TLS trust store".to_string(),
                    error: Some(e.to_string()),
                })?;
            for cert in native {
                let _ = roots.add(cert);
            }
        }

        let builder = ClientConfig::builder();
        let config = if self.disable_tls_verify {
            static ONCE: Once = Once::new();
            ONCE.call_once(|| {
                warn!("PostgreSQL TLS verification is disabled -- not recommended for production environments.");
            });
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoCertificateVerification))
                .with_no_client_auth()
        } else if self.disable_tls_hostname_verify {
            warn!(
                "PostgreSQL TLS hostname verification is disabled. The PostgreSQL server's hostname may not match the one specified in the SSL certificate."
            );
            let inner = WebPkiServerVerifier::builder(Arc::new(roots))
                .build()
                .map_err(|e| DBError::TlsConnection {
                    hint: "Unable to build TLS Connector to connect to PostgreSQL".to_string(),
                    error: Some(e.to_string()),
                })?;
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SkipHostnameVerification(inner)))
                .with_no_client_auth()
        } else {
            builder.with_root_certificates(roots).with_no_client_auth()
        };

        Ok(MakeRustlsConnect::new(config))
    }
}

/// Accepts any server certificate. Used only when TLS verification is disabled
/// explicitly, which the connector warns about.
#[derive(Debug)]
struct NoCertificateVerification;

impl ServerCertVerifier for NoCertificateVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::CryptoProvider::get_default()
            .expect("a default crypto provider is installed at startup")
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Verifies the certificate chain but tolerates a name mismatch, matching the
/// behaviour of the `disable_tls_hostname_verify` option.
#[derive(Debug)]
struct SkipHostnameVerification(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for SkipHostnameVerification {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForName))
            | Err(rustls::Error::InvalidCertificate(CertificateError::NotValidForNameContext {
                ..
            })) => Ok(ServerCertVerified::assertion()),
            other => other,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

#[derive(Parser, Deserialize, Debug, Clone, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum AuthProviderType {
    #[default]
    None,
    AwsCognito,
    GenericOidc,
}

impl std::fmt::Display for AuthProviderType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match *self {
            AuthProviderType::None => write!(f, "none"),
            AuthProviderType::AwsCognito => write!(f, "aws-cognito"),
            AuthProviderType::GenericOidc => write!(f, "generic-oidc"),
        }
    }
}

/// API server configuration read from command-line arguments.
#[derive(Parser, Deserialize, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct ApiServerConfig {
    /// Enable bearer-token based authorization.
    ///
    /// Usage depends on two environment variables to be set
    ///
    /// FELDERA_AUTH_CLIENT_ID, the client-id or application
    /// FELDERA_AUTH_ISSUER, the issuing service
    ///
    /// ** AWS Cognito provider **
    /// If the auth_provider is aws-cognito, there are two more
    /// environment variables that need to be set. This is required
    /// to make use of the AWS hosted login UI
    /// (see <https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-app-integration.html#cognito-user-pools-app-integration-amplify>):
    ///
    /// AWS_COGNITO_LOGIN_URL
    /// AWS_COGNITO_LOGOUT_URL
    ///
    /// These two URLs correspond to the login and logout endpoints.
    /// See here: <https://docs.aws.amazon.com/cognito/latest/developerguide/login-endpoint.html>
    /// There is one caveat though. You need to remove the "state"
    /// and "redirect_uri" URL parameers from the login/logout URLs.
    /// We expect to remove this requirement in the future.
    ///
    /// We also only support implicit grants for now. We expect to
    /// support PKCE soon.
    ///
    /// ** Okta provider **
    /// If the auth_provider is okta, the FELDERA_AUTH_ISSUER should be your Okta domain
    /// including the authorization server ID (e.g., "<https://your-domain.okta.com/oauth2/default>").
    /// The FELDERA_AUTH_CLIENT_ID should be the client ID from your Okta application configuration.
    ///
    /// ** Tenant Assignment **
    /// Tenant assignment follows this priority order:
    /// 1. 'tenant' claim in JWT (if configured by Okta admin)
    /// 2. Issuer domain extraction (if --issuer-tenant flag is set)
    /// 3. Individual user tenant from 'sub' claim (if --individual-tenant=true)
    ///
    /// Use --individual-tenant=false for enterprise deployments requiring explicit tenant assignment.
    /// Use --issuer-tenant for simple multi-user access using organization domain as tenant.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, env = "AUTH_PROVIDER", default_value_t=AuthProviderType::None)]
    pub auth_provider: AuthProviderType,

    /// [Developers only] dump OpenAPI specification to `openapi.json` file and
    /// exit immediately.
    #[serde(skip)]
    #[arg(long)]
    pub dump_openapi: bool,

    /// Allowed origins for CORS configuration. Cannot be used together with
    /// --dev-mode=true.
    ///
    /// The API server allows credentialed CORS requests only from the listed
    /// origins. Without this option, the API server allows CORS requests from
    /// any origin, but not credentialed ones.
    ///
    /// The API server does not use cookies. The web console and API clients
    /// authenticate with a token in the `Authorization` header, and work
    /// without this option. Credentialed requests carry cookies or HTTP Basic
    /// authentication, which only matter for an authenticating proxy in front
    /// of the API server.
    #[serde(default)]
    #[arg(long)]
    pub allowed_origins: Option<Vec<String>>,

    /// [Developers only] Run in development mode.
    ///
    /// This runs with permissive CORS settings and allows the manager to be
    /// accessed from a different host/port.
    ///
    /// The default is `false`.
    #[serde(default)]
    #[arg(long)]
    pub dev_mode: bool,

    /// Local directories in which demos are stored for supplying clients like the UI with
    /// a set of demos to present to the user. Administrators can use this option to set
    /// up environment-specific demos for users (e.g., ones that connect to an internal
    /// data source).
    ///
    /// For each directory, the files are read sorted on the filename.
    /// For multiple directories, the lists of demos are appended one after the other into a single one.
    /// Files which do not end in `.sql` and directories are ignored. Symlinks are followed.
    /// If a `<filename>.sql` exists, checks for `<filename>.udf.rs` and `<filename>.udf.toml`.
    /// If present, these will be included in the demo as well.
    #[arg(long, default_values_t = default_demos_dir())]
    pub demos_dir: Vec<String>,

    /// PostHog telemetry key.
    ///
    /// If a key is set, anonymous usage data will be collected
    /// and sent to our PostHog telemetry service.
    #[arg(long, default_value = "", env = "FELDERA_TELEMETRY")]
    pub telemetry: String,

    /// ConceptualHQ analytics key.
    ///
    /// If set, the WebConsole loads ConceptualHQ analytics to identify the
    /// signed-in user and track sign-in events. Leave empty to disable.
    #[arg(long, default_value = "", env = "FELDERA_CONCEPTUALHQ")]
    pub conceptualhq: String,

    /// Product Fruits workspace code.
    ///
    /// If set, the WebConsole loads Product Fruits for in-app onboarding
    /// (tours, hints, surveys). Leave empty to disable.
    #[arg(long, default_value = "", env = "FELDERA_PRODUCT_FRUITS")]
    pub product_fruits: String,

    /// Support data collection frequency (in seconds).
    ///
    /// This parameter determines how often data should be collected and stored
    /// for support bundles, note that we only actively collect data for running pipelines.
    ///
    /// If set to 0, the continous collection is disabled.
    #[arg(
        long,
        default_value_t = 10 * 60,
        env = "FELDERA_SUPPORT_DATA_COLLECTION_FREQUENCY"
    )]
    pub support_data_collection_frequency: u64,

    /// How many support data collections to keep per pipeline.
    ///
    /// Example: If `--support-data-collection-frequency` is 15 minutes and
    /// `--support-data-retention` is 5, then the support bundle data will
    /// be collected every 15 minutes and the oldest collection will be discarded when
    /// the 6th collection is made.
    #[arg(long, default_value_t = 3, env = "FELDERA_SUPPORT_DATA_RETENTION")]
    pub support_data_retention: u64,

    /// Use the issuer domain as tenant identifier for multi-user deployments.
    ///
    /// When enabled, extracts the subdomain from the JWT issuer claim as the tenant.
    /// For example, "<https://acme-corp.okta.com/oauth2/default>" becomes "acme-corp".
    /// Useful for simple multi-user access without requiring custom tenant claims.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = false, env = "FELDERA_AUTH_ISSUER_TENANT")]
    pub issuer_tenant: bool,

    /// Allow individual user tenants based on the 'sub' claim.
    ///
    /// When true (default), users without explicit tenant or issuer-based tenant
    /// assignment get individual tenants based on their 'sub' claim.
    /// When false, users must have explicit tenant assignment or access is denied.
    /// Set to false for enterprise deployments requiring explicit tenant assignment.
    #[serde(default = "default_individual_tenant")]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true, env = "FELDERA_AUTH_INDIVIDUAL_TENANT")]
    pub individual_tenant: bool,

    /// Comma-separated list of group names that users must belong to for access.
    /// When specified, a user must have at least one group from the authorized_groups list
    /// present in the `groups` claim of the Access OIDC token to access the platform.
    /// If empty, no group restrictions are applied.
    /// Example: "feldera-users,analytics-team"
    #[serde(default)]
    #[arg(long, value_delimiter = ',', env = "FELDERA_AUTH_AUTHORIZED_GROUPS")]
    pub authorized_groups: Vec<String>,

    /// Expected audience claim value in OIDC Access tokens.
    /// This value must match the 'aud' claim in JWT tokens for successful authentication.
    /// For Okta custom authorization servers, this is typically the API identifier.
    /// Default: "feldera-api"
    #[serde(default = "default_auth_audience")]
    #[arg(long, default_value = "feldera-api", env = "FELDERA_AUTH_AUDIENCE")]
    pub auth_audience: String,

    /// Identities granted the platform-wide `owner` role, comma-separated. Each
    /// entry matches an access token in one of three forms:
    ///
    ///   - a provider-verified email:      `ops@acme.com`
    ///   - a bare OIDC subject (`sub`):    `a1b2c3d4-5e6f-7890-abcd-ef1234567890`
    ///   - a provider-qualified subject:   `https://accounts.google.com 1234567890`
    ///
    /// An email matches only when the provider marks it verified, so prefer the
    /// subject forms, which are stable and not user-settable.
    #[serde(default)]
    #[arg(long, value_delimiter = ',', env = "FELDERA_OWNERS")]
    pub owners: Vec<String>,

    /// OIDC trust relationships granting the platform-wide `owner` role, as a
    /// JSON array. A token from `issuer` whose `sub` matches `subject`, and
    /// whose `aud` matches `audience` when one is given, acts as an owner. `*`
    /// is a wildcard in `subject` and `audience`.
    ///
    /// `FELDERA_OWNER_TRUSTS='[{"issuer": "https://accounts.google.com",
    /// "subject": "1234567890", "audience": "my-client-id"}]'`
    ///
    /// Owner is configuration only, like `--owners`: it is never granted at
    /// runtime, so no request can mint an owner. Trusts registered through the
    /// API grant `read`, `write` or `admin` within one tenant.
    #[serde(default)]
    #[arg(long, default_value = "[]", env = "FELDERA_OWNER_TRUSTS")]
    pub owner_trusts: OwnerTrusts,

    /// Permit a trust registered through the API to name an issuer on a private
    /// or loopback address. Default: `false`.
    ///
    /// The manager fetches a trust's issuer from its own network position
    /// before it verifies any token: in installations where tenant admins are
    /// allowed and need to point to local issuers, set this to true. Not
    /// permitted by default, so tenant admins cannot steer the manager to fetch
    /// internal service locations. https is required either way.
    ///
    /// Issuers named at deploy time, the login provider and `--owner-trusts`,
    /// are unaffected: they may sit on a private network either way.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = false, env = "FELDERA_ALLOW_INTERNAL_TENANT_TRUST_ISSUERS")]
    pub allow_internal_tenant_trust_issuers: bool,

    /// Role assigned to an authenticated user who has no explicit tenant
    /// membership yet. Must be `read` or `write`. Default: `read`.
    #[serde(default = "default_default_role")]
    #[arg(long, default_value = "read", value_parser = parse_default_role, env = "FELDERA_AUTH_DEFAULT_ROLE")]
    pub default_role: Role,

    /// Role granted to the user whose login first creates a tenant
    /// (auto-provisioning). Must be `read`, `write`, or `admin`. Default:
    /// `admin`, so the tenant's creator can manage it. Set it lower (e.g.
    /// `write`) for a shared sandbox where users should not administer the
    /// tenant they land in.
    #[serde(default = "default_first_user_role")]
    #[arg(long, default_value = "admin", value_parser = parse_first_user_role, env = "FELDERA_AUTH_FIRST_USER_ROLE")]
    pub first_user_role: Role,

    /// Provision tenants and memberships at login according to the tenancy
    /// strategy: the token's `tenants` claim, the issuer tenant, or the
    /// per-`sub` personal tenant. Default: `true`.
    ///
    /// When `false`, a login creates no tenant and enrolls no one. Access
    /// comes only from membership rows granted through the RBAC endpoints,
    /// a user with no membership is denied, and `--default-role` and
    /// `--first-user-role` do not apply. Requires a configured `--owners` or
    /// `--owner-trusts`, because otherwise no principal could ever grant
    /// access.
    #[serde(default = "default_provision_on_login")]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = true, env = "FELDERA_AUTH_PROVISION_ON_LOGIN")]
    pub provision_on_login: bool,

    /// URL path prefix that Feldera is served under.
    ///
    /// Set this when Feldera sits behind a reverse proxy that mounts it on a
    /// subpath rather than at the origin root — for example, serving
    /// `https://example.com/feldera/` instead of `https://example.com/`.
    ///
    /// The value must start with a `/` and must not end with one (e.g.
    /// `/feldera`). Leave it empty (the default) to serve from the root path.
    ///
    /// When set, the HTTP API is mounted under `<base-path>/v0`, the web
    /// console under `<base-path>/`, and the manager rewrites the embedded
    /// console bundle at startup so its client-side router, links, and API
    /// calls all use the prefix. No rebuild is required.
    #[serde(default)]
    #[arg(long, default_value = "", env = "FELDERA_HTTP_BASE_PATH")]
    pub http_base_path: String,

    /// Allow a `PATCH` of `deployment_config` to change a running pipeline's CPU, memory,
    /// storage, and volume attributes class in place, without a restart. Enable only when the
    /// runner supports it.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = false, env = "FELDERA_ENABLE_PIPELINE_RESIZE")]
    pub enable_pipeline_resize: bool,

    /// Allow only the storage classes in `--storage-classes` in `resources.storage_class`.
    /// Set it the same as the runner.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = false, env = "FELDERA_ENABLE_STORAGE_CLASSES_ALLOWLIST")]
    pub enable_storage_classes_allowlist: bool,

    /// Storage classes allowed when `--enable-storage-classes-allowlist` is set.
    #[serde(default)]
    #[arg(long, value_delimiter = ',', env = "FELDERA_STORAGE_CLASSES")]
    pub storage_classes: Vec<String>,

    /// Allow only the volume attributes classes in `--volume-attributes-classes` in
    /// `resources.volume_attributes_class`. Set it the same as the runner.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, default_value_t = false, env = "FELDERA_ENABLE_VOLUME_ATTRIBUTES_CLASSES_ALLOWLIST")]
    pub enable_volume_attributes_classes_allowlist: bool,

    /// Volume attributes classes allowed when `--enable-volume-attributes-classes-allowlist` is
    /// set.
    #[serde(default)]
    #[arg(long, value_delimiter = ',', env = "FELDERA_VOLUME_ATTRIBUTES_CLASSES")]
    pub volume_attributes_classes: Vec<String>,

    /// Maximum `resources.storage_min` and `resources.storage_max`, in megabytes (M). Unset is
    /// no maximum. Set it the same as the runner.
    #[serde(default)]
    #[arg(long, env = "FELDERA_UPPER_LIMIT_STORAGE_MEGABYTE")]
    pub upper_limit_storage_megabyte: Option<f64>,

    /// Maximum `resources.memory_min` and `resources.memory_max`, in megabytes (M). Unset is no
    /// maximum. Set it the same as the runner.
    #[serde(default)]
    #[arg(long, env = "FELDERA_UPPER_LIMIT_MEMORY_MEGABYTE")]
    pub upper_limit_memory_megabyte: Option<f64>,

    /// Whether a pipeline can set both `resources.storage_min` and `resources.storage_max`, which
    /// turns on storage autoscaling. Unset is not checked. Set it the same as the runner.
    #[serde(default)]
    #[arg(long, action = clap::ArgAction::Set, env = "FELDERA_ENABLE_STORAGE_AUTOSCALING")]
    pub enable_storage_autoscaling: Option<bool>,

    /// Largest JSON request body that the API accepts, in bytes, counted after decompression. It
    /// applies to every endpoint that takes a JSON body. A larger request gets 413.
    ///
    /// The largest bodies are pipelines. In `POST`, `PUT` and `PATCH` of `/v0/pipelines`, the
    /// body holds the pipeline's name, description, tags, SQL program (`program_code`), Rust
    /// UDF code (`udf_rust` and `udf_toml`), and runtime, program and deployment configuration.
    /// `POST /v0/pipelines/{name}/diff` and `POST /v0/validate_program` also send a SQL program.
    ///
    /// The API server holds each request body in memory while it reads and parses it, so this
    /// limit also caps the memory that one request can use.
    #[serde(default = "default_max_json_body_bytes")]
    #[arg(long, default_value_t = default_max_json_body_bytes(), env = "FELDERA_MAX_JSON_BODY_BYTES")]
    pub max_json_body_bytes: usize,
}

/// A trust relationship granting the platform-wide `owner` role, declared at
/// launch through `--owner-trusts` / `FELDERA_OWNER_TRUSTS`.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct OwnerTrust {
    /// Issuer URL, matched against the token's `iss` claim exactly.
    pub issuer: String,
    /// Pattern matched against the token's `sub` claim. `*` matches any
    /// sequence of characters.
    pub subject: String,
    /// Pattern matched against the token's `aud` claim. Omit to accept any
    /// audience.
    #[serde(default)]
    pub audience: Option<String>,
}

impl OwnerTrust {
    /// Whether this trust admits the token described by these claims. The
    /// issuer must match exactly; the subject and, when the trust sets one, the
    /// audience match as claim patterns, where `*` stands for any sequence. A
    /// trust that sets no audience accepts any, since some issuers put nothing
    /// useful in the audience of a workload token.
    pub fn admits(&self, issuer: &str, subject: &str, audiences: &[String]) -> bool {
        self.issuer == issuer
            && claim_matches(&self.subject, subject)
            && match &self.audience {
                None => true,
                Some(pattern) => audiences.iter().any(|aud| claim_matches(pattern, aud)),
            }
    }
}

/// The configured owner trusts. A newtype so that the command line and the
/// environment can carry the whole list as one JSON value, while a config file
/// can spell it as an ordinary list.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct OwnerTrusts(pub Vec<OwnerTrust>);

impl OwnerTrusts {
    /// Whether any configured trust admits this token as a platform owner.
    pub fn admits(&self, issuer: &str, subject: &str, audiences: &[String]) -> bool {
        self.0
            .iter()
            .any(|trust| trust.admits(issuer, subject, audiences))
    }

    /// Whether any configured trust names this issuer. The auth path checks
    /// this before fetching an issuer's discovery document, so that an issuer
    /// nobody trusts never causes an outbound request.
    pub fn names_issuer(&self, issuer: &str) -> bool {
        self.0.iter().any(|trust| trust.issuer == issuer)
    }
}

impl FromStr for OwnerTrusts {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let trusts: Vec<OwnerTrust> = serde_json::from_str(value)
            .map_err(|e| format!("owner trusts must be a JSON array: {e}"))?;
        for trust in &trusts {
            if trust.issuer.is_empty() {
                return Err("owner trust issuer must not be empty".to_string());
            }
            if trust.subject.is_empty() {
                return Err("owner trust subject must not be empty".to_string());
            }
        }
        Ok(OwnerTrusts(trusts))
    }
}

impl ApiServerConfig {
    /// Refuse a configuration that could never mint a membership: with
    /// provisioning off and no configured owner, every login is denied and no
    /// principal could ever create a tenant or grant access. A startup error
    /// beats a silently bricked installation.
    pub fn validate_authorization(&self) -> Result<(), String> {
        if self.auth_provider != AuthProviderType::None
            && !self.provision_on_login
            && self.owners.is_empty()
            && self.owner_trusts.0.is_empty()
        {
            return Err(
                "provision-on-login is disabled but neither --owners nor --owner-trusts is \
                 configured. With provisioning off, access comes only from membership rows, and \
                 without an owner no principal could ever create one. Configure an owner or \
                 re-enable --provision-on-login."
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Refuses the storage in `resources` that the runner refuses at start.
    pub(crate) fn check_storage(&self, resources: &ResourceConfig) -> Result<(), String> {
        if let (Some(min), Some(max)) = (resources.storage_min, resources.storage_max)
            && min > max
        {
            return Err(format!(
                "resources.storage_min ({min}) is more than resources.storage_max ({max}). Lower storage_min or raise storage_max."
            ));
        }
        let field = if resources.storage_max.is_some() {
            "storage_max"
        } else {
            "storage_min"
        };
        if let Some(upper_limit) = self.upper_limit_storage_megabyte
            && let Some(amount) = resources.storage_max.or(resources.storage_min)
            && amount > ConfigSize::from_mb(upper_limit as u64)
        {
            return Err(format!(
                "resources.{field} ({amount}) is more than the maximum of {upper_limit}M on this installation. Lower it, or ask an administrator to raise kubernetesRunner.upperLimitStorageMegabyte."
            ));
        }
        if let Some(class) = &resources.storage_class
            && self.enable_storage_classes_allowlist
            && !self.storage_classes.contains(class)
        {
            return Err(format!(
                "resources.storage_class '{class}' is not allowed on this installation (allowed: {}). Use an allowed class, remove it to use the default, or ask an administrator to add it to kubernetesRunner.storageClassNamesSupported.",
                allowed_list(&self.storage_classes)
            ));
        }
        // An empty name counts as unset, as in the runner.
        if let Some(class) = resources
            .volume_attributes_class
            .as_ref()
            .filter(|class| !class.is_empty())
            && self.enable_volume_attributes_classes_allowlist
            && !self.volume_attributes_classes.contains(class)
        {
            return Err(format!(
                "resources.volume_attributes_class '{class}' is not allowed on this installation (allowed: {}). Use an allowed class, remove it to use the default, or ask an administrator to add it to kubernetesRunner.volumeAttributesClassNamesSupported.",
                allowed_list(&self.volume_attributes_classes)
            ));
        }
        Ok(())
    }

    /// Refuses the memory in `resources` that the runner refuses at start. The runner raises a
    /// value below its minimum, so that is not refused.
    pub(crate) fn check_memory(&self, resources: &ResourceConfig) -> Result<(), String> {
        if let (Some(min), Some(max)) = (resources.memory_min, resources.memory_max)
            && min > max
        {
            return Err(format!(
                "resources.memory_min ({min}) is more than resources.memory_max ({max}). Lower memory_min or raise memory_max."
            ));
        }
        if let Some(upper_limit) = self.upper_limit_memory_megabyte {
            for (field, amount) in [
                ("memory_min", resources.memory_min),
                ("memory_max", resources.memory_max),
            ] {
                if let Some(amount) = amount
                    && amount > ConfigSize::from_mb(upper_limit as u64)
                {
                    return Err(format!(
                        "resources.{field} ({amount}) is more than the maximum of {upper_limit}M on this installation. Lower it, or ask an administrator to raise kubernetesRunner.upperLimitMemoryMegabyte."
                    ));
                }
            }
        }
        Ok(())
    }

    /// Refuses storage autoscaling, both `storage_min` and `storage_max`, when the runner does not
    /// enable it.
    pub(crate) fn check_storage_autoscaling(
        &self,
        resources: &ResourceConfig,
    ) -> Result<(), String> {
        if self.enable_storage_autoscaling == Some(false)
            && resources.storage_min.is_some()
            && resources.storage_max.is_some()
        {
            return Err("resources.storage_min and resources.storage_max are both set, which turns on storage autoscaling, and it is not enabled on this installation. Set only one of them for a fixed size, or ask an administrator to set kubernetesRunner.enableStorageAutoscaling.".to_string());
        }
        Ok(())
    }

    /// Where a trust registered through the API may point.
    pub(crate) fn tenant_issuer_policy(&self) -> TenantIssuerPolicy {
        if self.allow_internal_tenant_trust_issuers {
            TenantIssuerPolicy::AllowInternal
        } else {
            TenantIssuerPolicy::PublicHttpsOnly
        }
    }

    /// CORS configuration
    pub(crate) fn cors(&self) -> actix_cors::Cors {
        if self.dev_mode {
            if self.allowed_origins.is_some() {
                panic!("Allowed origins set while dev-mode is enabled.");
            }
            actix_cors::Cors::permissive()
        } else {
            let cors = actix_cors::Cors::default()
                .block_on_origin_mismatch(true) // Retain default behavior of actix-cors 0.6.x
                .allowed_methods(vec!["GET", "POST", "PATCH", "PUT", "DELETE"])
                .allowed_headers(vec![
                    header::AUTHORIZATION,
                    header::ACCEPT,
                    header::CONTENT_TYPE,
                    header::HeaderName::from_static(crate::auth::TENANT_HEADER),
                ]);
            match self.allowed_origins {
                // Only the listed origins may send credentials (cookies, HTTP auth).
                Some(ref origins) => origins
                    .iter()
                    .fold(cors, |cors, origin| cors.allowed_origin(origin))
                    .supports_credentials(),
                // Any origin may call the API, but browsers send no cookies or HTTP auth.
                // The API needs neither because clients set the `Authorization` header.
                None => cors.allow_any_origin(),
            }
        }
    }

    /// The configured base path, normalized to either an empty string (a root
    /// deployment) or a `/`-prefixed prefix without a trailing slash.
    ///
    /// Normalization is lenient: leading/trailing whitespace and trailing
    /// slashes are trimmed, and a missing leading slash is added. Examples:
    /// `""` → `""`, `"/"` → `""`, `"feldera"` → `"/feldera"`,
    /// `"/feldera/"` → `"/feldera"`.
    pub(crate) fn normalized_http_base_path(&self) -> String {
        let trimmed = self.http_base_path.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            String::new()
        } else if trimmed.starts_with('/') {
            trimmed.to_string()
        } else {
            format!("/{trimmed}")
        }
    }

    #[cfg(test)]
    pub(crate) fn test_config() -> Self {
        Self {
            support_data_collection_frequency: 1, // 1 second for testing
            support_data_retention: 2,            // Keep 2 collections
            auth_provider: crate::config::AuthProviderType::None,
            dev_mode: false,
            allowed_origins: None,
            telemetry: "test".to_string(),
            conceptualhq: "".to_string(),
            product_fruits: "".to_string(),
            demos_dir: vec!["demos".to_string()],
            dump_openapi: false,
            issuer_tenant: false,
            individual_tenant: true,
            authorized_groups: vec![],
            auth_audience: "feldera-api".to_string(),
            owners: vec![],
            owner_trusts: OwnerTrusts::default(),
            allow_internal_tenant_trust_issuers: false,
            default_role: Role::Read,
            first_user_role: Role::Admin,
            provision_on_login: true,
            http_base_path: String::new(),
            enable_pipeline_resize: false,
            enable_storage_classes_allowlist: false,
            storage_classes: vec![],
            enable_volume_attributes_classes_allowlist: false,
            volume_attributes_classes: vec![],
            upper_limit_storage_megabyte: None,
            upper_limit_memory_megabyte: None,
            enable_storage_autoscaling: None,
            max_json_body_bytes: default_max_json_body_bytes(),
        }
    }
}

/// Lists `classes` for an error message.
fn allowed_list(classes: &[String]) -> String {
    if classes.is_empty() {
        "none".to_string()
    } else {
        classes
            .iter()
            .map(|class| format!("'{class}'"))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The URL prefix the API and web console are mounted under, registered as
/// app data so middleware can recover a root-relative path from a request.
///
/// Actix reports the full URL path, so a manager served from `/feldera` sees
/// `/feldera/v0/pipelines`, while every path-matching rule in the manager —
/// the RBAC route table, the session-endpoint exemption — is authored against
/// root-relative patterns like `/v0/pipelines`. Middleware calls
/// [`BasePath::root_relative`] before matching.
#[derive(Clone, Debug, Default)]
pub(crate) struct BasePath(pub String);

impl BasePath {
    /// `req`'s path as the manager's route tables spell it: root-relative, with
    /// the deployment's base path removed.
    ///
    /// Reads the percent-decoded path actix itself dispatches on, so the
    /// comparison sees the same spelling the router used.
    pub(crate) fn root_relative(req: &ServiceRequest) -> &str {
        Self::strip_from(req, req.match_info().as_str())
    }

    /// `path`, already taken from `req`, with `req`'s base path removed.
    ///
    /// The prefix comes from app data, which `build_app` registers on the App.
    /// A request that carries none is already root-relative.
    pub(crate) fn strip_from<'a>(req: &ServiceRequest, path: &'a str) -> &'a str {
        match req.app_data::<BasePath>() {
            Some(base_path) => base_path.strip(path),
            None => path,
        }
    }

    /// `path` with the base prefix removed.
    ///
    /// Callers see only paths actix already routed into a prefixed scope, so
    /// the prefix is always present; a path without it comes back unchanged
    /// rather than truncated into something else.
    fn strip<'a>(&self, path: &'a str) -> &'a str {
        if self.0.is_empty() {
            return path;
        }
        match path.strip_prefix(self.0.as_str()) {
            // The prefix has to end on a segment boundary, as actix's own scope
            // matching requires: `/felderax` is a different mount point, not
            // `/feldera` with a suffix.
            Some(rest) if rest.is_empty() || rest.starts_with('/') => rest,
            _ => path,
        }
    }
}

/// Compiler used for isolated comparison with the primary result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum ShadowCompiler {
    /// Run the Java compiler a second time.
    Java,
    /// Run the `sql2dbsp` hybrid driver, which supervises the Java compiler.
    Hybrid,
    /// Run the hybrid driver with the Rust optimizer passes enabled.
    RustOptimizer,
}

/// Compiler server configuration read from command-line arguments.
#[derive(Parser, Deserialize, Debug, Clone)]
pub struct CompilerConfig {
    /// Directory where the manager stores its filesystem state:
    /// generated Rust crates, pipeline logs, etc.
    #[serde(default = "default_compiler_working_directory")]
    #[arg(long, default_value_t = default_compiler_working_directory())]
    pub compiler_working_directory: String,

    /// Profile used for programs that do not explicitly provide their
    /// own compilation profile in their configuration.
    ///
    /// Available choices are:
    /// * 'dev', for development.
    /// * 'unoptimized', for faster compilation times at the cost of lower runtime performance.
    /// * 'optimized', for faster runtime performance at the cost of slower compilation times.
    #[serde(default = "default_compilation_profile")]
    #[arg(long, default_value_t = default_compilation_profile())]
    pub compilation_profile: CompilationProfile,

    /// Location of the SQL-to-DBSP compiler JAR file.
    #[serde(default = "default_sql_compiler_path")]
    #[arg(long, default_value_t = default_sql_compiler_path())]
    pub sql_compiler_path: String,

    /// Experimental: requires the `sql_shadow_compiler` unstable feature.
    /// Compare stored pipeline compilations with a second compiler. Each server
    /// runs one shadow at a time. The Java heap limit is 512 MiB. In rust-optimizer
    /// mode, JNI also uses native memory outside this limit. Without an explicit
    /// Java heap limit, the native side reached 2.3 GiB peak RSS for a 500 KB SQL
    /// program. On Linux, the supervised worker has a 1 GiB address-space limit.
    #[serde(default)]
    #[arg(long, value_enum)]
    pub shadow_sql_compiler: Option<ShadowCompiler>,

    /// Keep the latest 32 Rust optimizer mismatch bundles under sql-shadow-mismatches
    /// in the compiler working directory. Anonymized SQL can contain original literals.
    #[serde(default)]
    #[arg(long)]
    pub retain_sql_shadow_mismatches: bool,

    /// Maximum time in seconds for a shadow compilation. The default is 30.
    #[arg(long, default_value_t = default_shadow_sql_compiler_timeout_secs())]
    #[serde(default = "default_shadow_sql_compiler_timeout_secs")]
    pub shadow_sql_compiler_timeout_secs: u64,

    /// Base URL of the SQL compiler JAR cache.
    ///
    /// In case a different runtime version is specified, system will try to download
    /// the corresponding compiler from this location.
    #[serde(default = "default_sql_compiler_cache_url")]
    #[arg(long, default_value_t = default_sql_compiler_cache_url())]
    pub sql_compiler_cache_url: String,

    /// Location of the `Cargo.lock` file which will be copied overriding
    /// at each pipeline Rust compilation.
    #[serde(default = "default_compilation_cargo_lock_path")]
    #[arg(long, default_value_t = default_compilation_cargo_lock_path())]
    pub compilation_cargo_lock_path: String,

    /// Override DBSP dependencies in generated Rust crates.
    ///
    /// By default, the Rust crates generated by the SQL compiler depend on local
    /// folder structure assumptions to find crates it needs like the `dbsp`
    /// crate. This configuration option modifies the dependency to point to
    /// a source tree in the local file system.
    #[arg(long, default_value_t = default_dbsp_override_path())]
    pub dbsp_override_path: String,

    /// HTTP endpoint URL for uploading compiled binaries.
    /// If set, compiled binaries will be uploaded to this endpoint instead of being copied locally.
    /// The binary will be uploaded as raw binary data using POST with Content-Type: application/octet-stream.
    /// Metadata is included in the URL path as follows:
    /// {endpoint}/binary/{pipeline_id}/{program_version}/{source_checksum}/{integrity_checksum}
    /// Where:
    /// - pipeline_id: The UUID of the pipeline
    /// - program_version: The version number of the program
    /// - source_checksum: SHA256 checksum of the source code
    /// - integrity_checksum: SHA256 checksum of the compiled binary
    ///
    /// Example: --binary-upload-endpoint http://127.0.0.1:8085
    ///          --binary-upload-endpoint https://compiler-server-0:8085
    #[arg(long)]
    pub binary_upload_endpoint: Option<String>,

    /// Timeout in seconds for binary upload requests.
    /// Default is 600 seconds (10 minutes).
    #[arg(long, default_value_t = 600)]
    pub binary_upload_timeout_secs: u64,

    /// Maximum number of retry attempts for binary upload requests.
    /// Default is 10 retries.
    #[arg(long, default_value_t = 10)]
    pub binary_upload_max_retries: u32,

    /// Initial delay in milliseconds between retry attempts for binary upload requests.
    /// The delay doubles after each retry (exponential backoff).
    /// Default is 1000 milliseconds (1 second).
    #[arg(long, default_value_t = 1000)]
    pub binary_upload_retry_delay_ms: u64,

    /// Directory of a local `feldera-udf` crate, the SDK that the Rust UDFs of Gen2
    /// programs are written against.
    ///
    /// When unset, UDFs build against a crates.io release (`--gen2-udf-sdk-version`).
    #[serde(default)]
    #[arg(long, env = "GEN2_UDF_SDK_PATH")]
    pub gen2_udf_sdk_path: Option<String>,

    /// The crates.io release of `feldera-udf` that the Rust UDFs of Gen2 programs build
    /// against (default: 0.0.1). Mutually exclusive with `--gen2-udf-sdk-path`.
    #[serde(default)]
    #[arg(
        long,
        env = "GEN2_UDF_SDK_VERSION",
        conflicts_with = "gen2_udf_sdk_path"
    )]
    pub gen2_udf_sdk_version: Option<String>,

    /// Precompile Rust dependencies in the working directory.
    ///
    /// Instructs the manager to download and compile all crates needed by
    /// the Rust code generated by the SQL compiler and exit immediately.
    /// This is useful to prepare the working directory, so that the first
    /// compilation job completes quickly.  Also creates the `Cargo.lock`
    /// file, making sure that subsequent `cargo` runs do not access the
    /// network.
    #[serde(skip)]
    #[arg(long)]
    pub precompile: bool,

    /// Directory of pipeline binaries built ahead of time, each named by the
    /// prebuilt binary key of the program it was built from: a checksum of
    /// the program that does not depend on the pipeline.
    ///
    /// A Rust compilation whose prebuilt binary key names a file in this directory
    /// delivers that file instead of running `cargo`. Environments that cannot
    /// compile at runtime (no network, little CPU) can thus still run a fixed
    /// set of programs.
    #[serde(default)]
    #[arg(long)]
    pub prebuilt_binaries_directory: Option<String>,

    /// SQL program file that `--precompile` also compiles into
    /// `--prebuilt-binaries-directory`. Can be repeated.
    #[serde(skip)]
    #[arg(long, requires_all = ["precompile", "prebuilt_binaries_directory"])]
    pub prebuild_sql_program: Vec<String>,
}

impl CompilerConfig {
    /// The `feldera-udf` release Gen2 UDFs build against when no local SDK is configured.
    pub(crate) fn gen2_udf_sdk_release(&self) -> &str {
        self.gen2_udf_sdk_version
            .as_deref()
            .unwrap_or(DEFAULT_GEN2_UDF_SDK_VERSION)
    }

    pub(crate) fn working_dir(&self) -> PathBuf {
        Path::new(&self.compiler_working_directory).to_path_buf()
    }

    /// Convert all directory paths in the `self` to absolute paths.
    pub fn canonicalize(mut self) -> AnyResult<Self> {
        if self.shadow_sql_compiler_timeout_secs == 0 {
            return Err(AnyError::msg(
                "The shadow deadline is zero. Set --shadow-sql-compiler-timeout-secs to at least 1.",
            ));
        }
        if self.retain_sql_shadow_mismatches
            && self.shadow_sql_compiler != Some(ShadowCompiler::RustOptimizer)
        {
            return Err(AnyError::msg(
                "Only the Rust optimizer produces review bundles. Set --shadow-sql-compiler rust-optimizer or remove --retain-sql-shadow-mismatches.",
            ));
        }
        help_create_dir(&self.compiler_working_directory)?;
        self.compiler_working_directory = help_canonicalize_path(&self.compiler_working_directory)?;
        self.sql_compiler_path = help_canonicalize_path(&self.sql_compiler_path)?;
        self.compilation_cargo_lock_path =
            help_canonicalize_path(&self.compilation_cargo_lock_path)?;
        self.dbsp_override_path = help_canonicalize_path(&self.dbsp_override_path)?;
        // Generated UDF crates depend on the SDK by path, which must not be relative to them.
        self.gen2_udf_sdk_path = self
            .gen2_udf_sdk_path
            .as_deref()
            .map(help_canonicalize_path)
            .transpose()?;
        if let Some(sdk_path) = &self.gen2_udf_sdk_path
            && !Path::new(sdk_path).join("Cargo.toml").is_file()
        {
            return Err(AnyError::msg(format!(
                "the Gen-2 UDF SDK location '{sdk_path}' holds no Cargo.toml: \
                 '--gen2-udf-sdk-path' must name the directory of the 'feldera-udf' crate"
            )));
        }
        if self.gen2_udf_sdk_path.is_some() && self.gen2_udf_sdk_version.is_some() {
            return Err(AnyError::msg(
                "'--gen2-udf-sdk-path' and '--gen2-udf-sdk-version' are mutually exclusive: \
                 Gen2 UDFs build against either a local SDK or a crates.io release",
            ));
        }
        if let Some(version) = &self.gen2_udf_sdk_version
            && semver::Version::parse(version).is_err()
        {
            return Err(AnyError::msg(format!(
                "the Gen2 UDF SDK version '{version}' is not a version: \
                 '--gen2-udf-sdk-version' must name a 'feldera-udf' release, such as '0.0.1'"
            )));
        }
        if let Some(prebuilt_binaries_directory) = &self.prebuilt_binaries_directory {
            help_create_dir(prebuilt_binaries_directory)?;
            self.prebuilt_binaries_directory =
                Some(help_canonicalize_path(prebuilt_binaries_directory)?);
        }
        self.prebuild_sql_program = self
            .prebuild_sql_program
            .iter()
            .map(|path| help_canonicalize_path(path))
            .collect::<AnyResult<_>>()?;
        Ok(self)
    }
}

#[derive(Parser, Deserialize, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct LocalRunnerConfig {
    /// Directory where the local runner stores its filesystem state:
    /// fetched binaries, configuration files etc.
    #[serde(default = "default_local_runner_working_directory")]
    #[arg(long, default_value_t = default_local_runner_working_directory())]
    pub runner_working_directory: String,

    /// Path to the `feldera-coordinator` executable.
    ///
    /// Required only to provision multihost pipelines (`runtime_config.hosts >
    /// 1`).  The coordinator binary ships with the enterprise distribution; for
    /// local development build it with `cargo build -p feldera-coordinator` and
    /// point this at the resulting executable.  When unset, the local runner
    /// can only provision single-host pipelines.
    #[serde(default)]
    #[arg(long, env = "FELDERA_COORDINATOR_BINARY")]
    pub coordinator_binary: Option<String>,
}

impl LocalRunnerConfig {
    /// Creates and converts all directory paths in `self` to absolute paths.
    pub fn canonicalize(mut self) -> AnyResult<Self> {
        help_create_dir(&self.runner_working_directory)?;
        self.runner_working_directory = help_canonicalize_path(&self.runner_working_directory)?;
        Ok(self)
    }

    /// Location to store pipeline files at runtime.
    pub(crate) fn pipeline_dir(&self, pipeline_id: PipelineId) -> PathBuf {
        Path::new(&self.runner_working_directory).join(format!("pipeline-{pipeline_id}"))
    }

    /// Location to write the fetched pipeline binary to.
    pub(crate) fn binary_file_path(&self, pipeline_id: PipelineId, version: Version) -> PathBuf {
        self.pipeline_dir(pipeline_id)
            .join(format!("program_{pipeline_id}_v{version}"))
    }

    /// Location to write the fetched UDF library of a Gen-2 pipeline to.
    pub(crate) fn udf_library_file_path(
        &self,
        pipeline_id: PipelineId,
        version: Version,
    ) -> PathBuf {
        self.pipeline_dir(pipeline_id)
            .join(format!("udf_library_{pipeline_id}_v{version}.so"))
    }

    /// Location to write the fetched pipeline binary to.
    pub(crate) fn program_info_file_path(&self, pipeline_id: PipelineId) -> PathBuf {
        self.pipeline_dir(pipeline_id).join("program_info.json")
    }

    /// Location to write the pipeline config file.
    pub(crate) fn config_file_path(&self, pipeline_id: PipelineId, extension: &str) -> PathBuf {
        self.pipeline_dir(pipeline_id)
            .join("config")
            .with_extension(extension)
    }

    /// Location for pipeline port file
    pub(crate) fn port_file_path(&self, pipeline_id: PipelineId) -> PathBuf {
        self.pipeline_dir(pipeline_id)
            .join(feldera_types::transport::http::SERVER_PORT_FILE)
    }

    /// Per-process working directory for one host of a multihost pipeline.
    ///
    /// Each host runs in its own subdirectory so that its storage, config, and
    /// port file do not collide with the other hosts sharing this container.
    /// This mirrors how each Kubernetes pod has its own volume.
    pub(crate) fn host_dir(&self, pipeline_id: PipelineId, ordinal: usize) -> PathBuf {
        self.pipeline_dir(pipeline_id)
            .join(format!("host-{ordinal}"))
    }

    /// Working directory for the coordinator process of a multihost pipeline.
    pub(crate) fn coordinator_dir(&self, pipeline_id: PipelineId) -> PathBuf {
        self.pipeline_dir(pipeline_id).join("coordinator")
    }

    /// Location of a config file within a multihost process's working directory.
    ///
    /// `subdir` is the process's working directory (see [`Self::host_dir`] and
    /// [`Self::coordinator_dir`]).
    pub(crate) fn member_config_file_path(&self, subdir: &Path, extension: &str) -> PathBuf {
        subdir.join("config").with_extension(extension)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    /// `root_relative` reads the prefix from app data. `build_app` always
    /// registers it, so the fallback covers only a request built without it —
    /// which is root-relative already.
    #[test]
    fn root_relative_path_falls_back_to_the_raw_path() {
        let req = actix_web::test::TestRequest::get()
            .uri("/v0/pipelines")
            .to_srv_request();
        assert_eq!(BasePath::root_relative(&req), "/v0/pipelines");

        let req = actix_web::test::TestRequest::get()
            .uri("/feldera/v0/pipelines")
            .app_data(BasePath("/feldera".to_string()))
            .to_srv_request();
        assert_eq!(BasePath::root_relative(&req), "/v0/pipelines");
    }

    /// `strip` recovers the root-relative path the route tables are written
    /// against. A root deployment is a pass-through, and a path that never
    /// carried the prefix is left alone rather than mangled.
    #[test]
    fn base_path_strips_the_prefix() {
        assert_eq!(
            BasePath(String::new()).strip("/v0/pipelines"),
            "/v0/pipelines"
        );
        let base = BasePath("/feldera".to_string());
        assert_eq!(base.strip("/feldera/v0/pipelines"), "/v0/pipelines");
        assert_eq!(base.strip("/feldera"), "");
        assert_eq!(base.strip("/v0/pipelines"), "/v0/pipelines");
        // The prefix must end on a segment boundary: `/felderax` is a different
        // mount point, so its paths are none of this base path's business.
        assert_eq!(base.strip("/felderax/v0"), "/felderax/v0");
    }

    #[test]
    fn owner_trusts_parse_from_json() {
        let trusts: OwnerTrusts = r#"[
            {"issuer": "https://accounts.google.com", "subject": "1234567890", "audience": "my-client"},
            {"issuer": "https://token.actions.githubusercontent.com", "subject": "repo:acme/*"}
        ]"#
        .parse()
        .expect("valid owner trusts");
        assert_eq!(trusts.0.len(), 2);
        assert_eq!(trusts.0[0].audience.as_deref(), Some("my-client"));
        // An omitted audience accepts any audience.
        assert_eq!(trusts.0[1].audience, None);

        // The default, and the value the argument carries when unset.
        assert_eq!("[]".parse::<OwnerTrusts>().unwrap(), OwnerTrusts::default());

        // A trust that names no issuer or no subject would match on the wrong
        // half of the pair, so it is refused at startup rather than at auth time.
        assert!(r#"[{"issuer": "", "subject": "x"}]"#.parse::<OwnerTrusts>().is_err());
        assert!(
            r#"[{"issuer": "https://idp.example", "subject": ""}]"#
                .parse::<OwnerTrusts>()
                .is_err()
        );
        assert!("not json".parse::<OwnerTrusts>().is_err());
    }

    #[test]
    fn owner_trusts_admit_the_right_tokens() {
        let trust = |issuer: &str, subject: &str, audience: Option<&str>| OwnerTrust {
            issuer: issuer.to_string(),
            subject: subject.to_string(),
            audience: audience.map(str::to_string),
        };
        let aud = |a: &str| vec![a.to_string()];

        let trusts = OwnerTrusts(vec![
            trust(
                "https://accounts.google.com",
                "1234567890",
                Some("client-a"),
            ),
            trust("https://ci.example", "repo:acme/*", None),
        ]);

        // Issuer, subject and audience all agree.
        assert!(trusts.admits(
            "https://accounts.google.com",
            "1234567890",
            &aud("client-a")
        ));
        // Right subject, wrong audience.
        assert!(!trusts.admits(
            "https://accounts.google.com",
            "1234567890",
            &aud("client-b")
        ));
        // The issuer is matched exactly, never as a pattern.
        assert!(!trusts.admits(
            "https://accounts.google.com.evil.test",
            "1234567890",
            &aud("client-a")
        ));
        // A trust with no audience accepts any, including none at all.
        assert!(trusts.admits("https://ci.example", "repo:acme/api", &aud("any")));
        assert!(trusts.admits("https://ci.example", "repo:acme/api", &[]));
        // The subject pattern still has to match.
        assert!(!trusts.admits("https://ci.example", "repo:other/api", &[]));
        // No configured trusts admits nobody.
        assert!(!OwnerTrusts::default().admits("https://ci.example", "x", &[]));

        // The issuer gate is separate: it asks only whether fetching that
        // issuer's keys is worth doing.
        assert!(trusts.names_issuer("https://ci.example"));
        assert!(!trusts.names_issuer("https://elsewhere.example"));
    }

    #[test]
    fn test_cpu_quantity() {
        assert_eq!(cpu_quantity_to_workers("100m").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("999m").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("1000m").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("1500m").unwrap(), 2);

        assert_eq!(cpu_quantity_to_workers("0").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("0.0").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("0.0005").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("0.1").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("0.99").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("1.0").unwrap(), 1);
        assert_eq!(cpu_quantity_to_workers("2.1").unwrap(), 3);
        assert_eq!(cpu_quantity_to_workers("2").unwrap(), 2);

        assert!(cpu_quantity_to_workers("foo").is_err());
        assert!(cpu_quantity_to_workers("500x").is_err());
        assert!(cpu_quantity_to_workers("").is_err());
        assert!(cpu_quantity_to_workers("m500").is_err());
        assert!(cpu_quantity_to_workers("500M").is_err()); // uppercase M is invalid
    }

    #[test]
    fn test_https_testing_mode_generates_cert_and_key() {
        crate::enable_test_unstable_features();
        let config = CommonConfig {
            enable_https: true,
            unstable_features: Some("testing".to_string()),
            ..CommonConfig::test_config()
        }
        .canonicalize()
        .unwrap();

        let cert_path = config.https_tls_cert_path.as_ref().unwrap();
        let key_path = config.https_tls_key_path.as_ref().unwrap();
        assert!(Path::new(&cert_path).exists());
        assert!(Path::new(&key_path).exists());
        assert!(config.https_config().is_some());
        assert_eq!(config.api_host, "localhost");
        assert_eq!(config.compiler_host, "localhost");
        assert_eq!(config.runner_host, "localhost");
    }

    /// The client presents a renewed certificate after the reload interval, and keeps the
    /// previous one while the files do not hold a valid certificate.
    #[test]
    fn client_certificate_reloads_after_renewal() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("tls.crt").to_string_lossy().into_owned();
        let key_path = dir.path().join("tls.key").to_string_lossy().into_owned();
        let write_certificate = || {
            let key = rcgen::KeyPair::generate().unwrap();
            let cert = rcgen::CertificateParams::default()
                .self_signed(&key)
                .unwrap();
            write(&cert_path, cert.pem()).unwrap();
            write(&key_path, key.serialize_pem()).unwrap();
            cert.der().clone()
        };
        let presented =
            |files: &ClientCertificateFiles| files.resolve(&[], &[]).unwrap().cert[0].clone();
        let expire = |files: &ClientCertificateFiles| {
            files.loaded.lock().unwrap().0 -= CLIENT_CERTIFICATE_RELOAD_INTERVAL;
        };

        let original = write_certificate();
        let files = ClientCertificateFiles::load(&cert_path, &key_path).unwrap();
        let renewed = write_certificate();
        assert_eq!(presented(&files), original);
        expire(&files);
        assert_eq!(presented(&files), renewed);
        write(&cert_path, "").unwrap();
        expire(&files);
        assert_eq!(presented(&files), renewed);
    }

    /// HTTPS clients built from the same files share their client certificate, so a client
    /// built after the files went missing still presents the last one that loaded.
    #[test]
    fn https_clients_share_client_certificate() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("tls.crt").to_string_lossy().into_owned();
        let key_path = dir.path().join("tls.key").to_string_lossy().into_owned();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::default()
            .self_signed(&key)
            .unwrap();
        write(&cert_path, cert.pem()).unwrap();
        write(&key_path, key.serialize_pem()).unwrap();

        let first = ClientCertificateFiles::shared(&cert_path, &key_path).unwrap();
        std::fs::remove_file(&cert_path).unwrap();
        let second = ClientCertificateFiles::shared(&cert_path, &key_path).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(&second.resolve(&[], &[]).unwrap().cert[0], cert.der());
    }

    /// `canonicalize` refuses client certificate options that cannot work, before any server
    /// starts.
    #[test]
    fn canonicalize_checks_client_certificate_options() {
        let dir = tempfile::tempdir().unwrap();
        let write_pem = |name: &str, contents: String| {
            let path = dir.path().join(name).to_string_lossy().into_owned();
            write(&path, contents).unwrap();
            path
        };
        let server_key = rcgen::KeyPair::generate().unwrap();
        let server_cert = rcgen::CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .self_signed(&server_key)
            .unwrap();
        let client_key = rcgen::KeyPair::generate().unwrap();
        let client_cert = rcgen::CertificateParams::default()
            .self_signed(&client_key)
            .unwrap();
        let https = CommonConfig {
            enable_https: true,
            https_tls_cert_path: Some(write_pem("server.crt", server_cert.pem())),
            https_tls_key_path: Some(write_pem("server.key", server_key.serialize_pem())),
            ..CommonConfig::test_config()
        };
        let client_cert_path = write_pem("client.crt", client_cert.pem());
        let client_key_path = write_pem("client.key", client_key.serialize_pem());
        let error = |config: CommonConfig| format!("{:#}", config.canonicalize().unwrap_err());

        assert!(
            error(CommonConfig {
                require_client_certificates: true,
                ..CommonConfig::test_config()
            })
            .contains("requires --enable-https")
        );
        assert!(
            error(CommonConfig {
                require_client_certificates: true,
                ..https.clone()
            })
            .contains("requires --private-ca-cert-path")
        );
        assert!(
            error(CommonConfig {
                https_client_cert_path: Some(client_cert_path.clone()),
                https_client_key_path: Some(https.https_tls_key_path.clone().unwrap()),
                ..https.clone()
            })
            .contains("--https-client-cert-path and --https-client-key-path")
        );
        CommonConfig {
            require_client_certificates: true,
            private_ca_cert_path: https.https_tls_cert_path.clone(),
            https_client_cert_path: Some(client_cert_path),
            https_client_key_path: Some(client_key_path),
            ..https
        }
        .canonicalize()
        .unwrap();
    }

    #[test]
    fn test_https_without_testing_mode_requires_cert_and_key() {
        let config = CommonConfig {
            enable_https: true,
            unstable_features: None,
            ..CommonConfig::test_config()
        };
        assert!(std::panic::catch_unwind(|| config.https_config()).is_err());
    }

    #[test]
    fn url_schemes_follow_enable_https() {
        let http = CommonConfig::test_config();
        assert_eq!(http.http_scheme(), "http");
        assert_eq!(http.ws_scheme(), "ws");

        let https = CommonConfig {
            enable_https: true,
            ..CommonConfig::test_config()
        };
        assert_eq!(https.http_scheme(), "https");
        assert_eq!(https.ws_scheme(), "wss");
    }

    #[test]
    fn service_urls_follow_hosts_ports_and_scheme() {
        let http = CommonConfig::test_config();
        assert_eq!(http.api_url("healthz"), "http://127.0.0.1:8080/healthz");
        assert_eq!(
            http.compiler_url("validate_program"),
            "http://127.0.0.1:8085/validate_program"
        );
        assert_eq!(http.runner_url("logs/1"), "http://127.0.0.1:8089/logs/1");
        assert_eq!(
            http.pipeline_url("10.0.0.1:8080", "stats", ""),
            "http://10.0.0.1:8080/stats?"
        );
        assert_eq!(
            http.pipeline_ws_url("10.0.0.1:8080", "query", "a=b"),
            "ws://10.0.0.1:8080/query?a=b"
        );

        let https = CommonConfig {
            enable_https: true,
            ..CommonConfig::test_config()
        };
        assert_eq!(https.api_url("healthz"), "https://127.0.0.1:8080/healthz");
        assert_eq!(
            https.compiler_url("validate_program"),
            "https://127.0.0.1:8085/validate_program"
        );
        assert_eq!(https.runner_url("logs/1"), "https://127.0.0.1:8089/logs/1");
        assert_eq!(
            https.pipeline_url("10.0.0.1:8080", "stats", ""),
            "https://10.0.0.1:8080/stats?"
        );
        assert_eq!(
            https.pipeline_ws_url("10.0.0.1:8080", "query", "a=b"),
            "wss://10.0.0.1:8080/query?a=b"
        );
    }

    #[test]
    fn endpoint_urls_match_the_routes() {
        let config = CommonConfig::test_config();
        let id = PipelineId(uuid::Uuid::nil());
        let version = Version(3);
        let compiler = "http://127.0.0.1:8085";
        assert_eq!(
            config.compiler_binary_url(id, version, "src", "bin"),
            format!("{compiler}/binary/{id}/3/src/bin")
        );
        assert_eq!(
            config.compiler_program_info_url(id, version, "src", "info"),
            format!("{compiler}/program_info/{id}/3/src/info")
        );
        assert_eq!(
            config.compiler_artifacts_url(id, version, "src", "bin", "info"),
            format!("{compiler}/artifacts/{id}/3/src/bin/info")
        );

        // An empty query string adds no `?`.
        assert_eq!(
            config.runner_logs_url(id, ""),
            format!("http://127.0.0.1:8089/logs/{id}")
        );
        assert_eq!(
            config.runner_logs_url(id, "follow=false"),
            format!("http://127.0.0.1:8089/logs/{id}?follow=false")
        );

        // An empty base path gives the origin only, with no trailing `/`.
        assert_eq!(
            config.api_base_url("localhost", ""),
            "http://localhost:8080"
        );
        assert_eq!(
            config.api_base_url("localhost", "/feldera"),
            "http://localhost:8080/feldera"
        );
    }

    #[test]
    fn shadow_options_require_positive_timeout_and_optimizer_bundles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let config = |args: &[&str]| {
            let paths = [
                "test",
                "--compiler-working-directory",
                path,
                "--sql-compiler-path",
                path,
                "--compilation-cargo-lock-path",
                path,
            ];
            CompilerConfig::parse_from(paths.into_iter().chain(args.iter().copied())).canonicalize()
        };
        let error = config(&["--shadow-sql-compiler-timeout-secs", "0"]).unwrap_err();
        assert!(error.to_string().contains("at least 1"));
        for mode in [None, Some("java"), Some("hybrid")] {
            let mut args = vec!["--retain-sql-shadow-mismatches"];
            if let Some(mode) = mode {
                args.extend(["--shadow-sql-compiler", mode]);
            }
            let error = config(&args).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("--shadow-sql-compiler rust-optimizer"),
                "{error}"
            );
        }
        assert!(
            config(&[
                "--shadow-sql-compiler",
                "rust-optimizer",
                "--retain-sql-shadow-mismatches",
            ])
            .is_ok()
        );
    }

    #[test]
    fn shadow_memory_limits_in_help_and_operations_guide() {
        use clap::CommandFactory;
        let help = CompilerConfig::command().render_long_help().to_string();
        let guide = include_str!("../../../docs.feldera.com/docs/operations/json-logging.md");
        for text in [help.as_str(), guide] {
            for detail in ["512 MiB", "native memory", "2.3 GiB", "500 KB", "1 GiB"] {
                assert!(text.contains(detail), "missing {detail}");
            }
        }
    }

    /// The Gen-2 UDF SDK location is made absolute, and one that is not a crate stops startup.
    #[test]
    fn gen2_udf_sdk_path_must_name_a_crate() {
        let working_dir = tempfile::tempdir().unwrap();
        let sdk_dir = tempfile::tempdir().unwrap();
        let existing_path = working_dir.path().to_string_lossy().to_string();
        let config = |gen2_udf_sdk_path: Option<String>| CompilerConfig {
            compiler_working_directory: existing_path.clone(),
            compilation_profile: CompilationProfile::Optimized,
            sql_compiler_path: existing_path.clone(),
            shadow_sql_compiler: None,
            retain_sql_shadow_mismatches: false,
            shadow_sql_compiler_timeout_secs: 30,
            sql_compiler_cache_url: String::new(),
            compilation_cargo_lock_path: existing_path.clone(),
            dbsp_override_path: existing_path.clone(),
            binary_upload_endpoint: None,
            binary_upload_timeout_secs: 600,
            binary_upload_max_retries: 3,
            binary_upload_retry_delay_ms: 1000,
            gen2_udf_sdk_path,
            gen2_udf_sdk_version: None,
            precompile: false,
            prebuilt_binaries_directory: None,
            prebuild_sql_program: vec![],
        };
        let sdk_path = format!("{}/.", sdk_dir.path().display());

        assert_eq!(config(None).canonicalize().unwrap().gen2_udf_sdk_path, None);
        let error = config(Some(sdk_path.clone())).canonicalize().unwrap_err();
        assert!(error.to_string().contains("--gen2-udf-sdk-path"), "{error}");

        std::fs::write(sdk_dir.path().join("Cargo.toml"), "").unwrap();
        let canonical_sdk_path = std::fs::canonicalize(sdk_dir.path()).unwrap();
        assert_eq!(
            config(Some(sdk_path))
                .canonicalize()
                .unwrap()
                .gen2_udf_sdk_path,
            Some(canonical_sdk_path.to_string_lossy().to_string())
        );
    }

    /// The Gen2 UDF SDK version must be a version, since it pins the crates.io release, and it
    /// excludes a local SDK path.
    #[test]
    fn gen2_udf_sdk_version_must_be_a_version() {
        let working_dir = tempfile::tempdir().unwrap();
        let existing_path = working_dir.path().to_string_lossy().to_string();
        let config =
            |gen2_udf_sdk_path: Option<String>, gen2_udf_sdk_version: &str| CompilerConfig {
                compiler_working_directory: existing_path.clone(),
                compilation_profile: CompilationProfile::Optimized,
                sql_compiler_path: existing_path.clone(),
                shadow_sql_compiler: None,
                retain_sql_shadow_mismatches: false,
                shadow_sql_compiler_timeout_secs: 30,
                sql_compiler_cache_url: String::new(),
                compilation_cargo_lock_path: existing_path.clone(),
                dbsp_override_path: existing_path.clone(),
                binary_upload_endpoint: None,
                binary_upload_timeout_secs: 600,
                binary_upload_max_retries: 3,
                binary_upload_retry_delay_ms: 1000,
                gen2_udf_sdk_path,
                gen2_udf_sdk_version: Some(gen2_udf_sdk_version.to_string()),
                precompile: false,
                prebuilt_binaries_directory: None,
                prebuild_sql_program: vec![],
            };

        for version in ["0.1.0", "1.2.3-rc.1"] {
            let config = config(None, version).canonicalize().unwrap();
            assert_eq!(config.gen2_udf_sdk_release(), version);
        }
        for not_a_version in ["", "0.1", "latest", "=0.1.0", "0.1.0\"]"] {
            let error = config(None, not_a_version).canonicalize().unwrap_err();
            assert!(
                error.to_string().contains("--gen2-udf-sdk-version"),
                "{not_a_version}: {error}"
            );
        }

        let sdk_dir = tempfile::tempdir().unwrap();
        std::fs::write(sdk_dir.path().join("Cargo.toml"), "").unwrap();
        let sdk_path = Some(sdk_dir.path().to_string_lossy().to_string());
        let error = config(sdk_path, "0.1.0").canonicalize().unwrap_err();
        assert!(error.to_string().contains("mutually exclusive"), "{error}");
        let error = CompilerConfig::try_parse_from([
            "compiler",
            "--gen2-udf-sdk-path=/opt/sdk",
            "--gen2-udf-sdk-version=0.1.0",
        ])
        .unwrap_err();
        assert_eq!(error.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    /// Provisioning off without a configured owner is a bricked installation,
    /// so startup refuses it. With authentication off the flag is inert.
    #[test]
    fn provisioning_off_requires_an_owner() {
        let mut config = ApiServerConfig::test_config();
        config.auth_provider = AuthProviderType::GenericOidc;
        config.provision_on_login = false;
        assert!(config.validate_authorization().is_err());

        config.owners = vec!["ops@acme.test".to_string()];
        assert!(config.validate_authorization().is_ok());

        config.owners.clear();
        config.auth_provider = AuthProviderType::None;
        assert!(config.validate_authorization().is_ok());
    }

    /// `check_storage` refuses what the Kubernetes runner refuses at start, and only that.
    #[test]
    fn check_storage_refuses_what_the_runner_refuses() {
        let resources =
            |value: serde_json::Value| -> ResourceConfig { serde_json::from_value(value).unwrap() };
        let mut config = ApiServerConfig::test_config();

        // Without limits, only `storage_min` > `storage_max` is refused.
        for allowed in [
            serde_json::json!({}),
            serde_json::json!({"storage_class": "any", "volume_attributes_class": "any"}),
            serde_json::json!({"storage_min": "1T", "storage_max": "1T"}),
        ] {
            assert_eq!(config.check_storage(&resources(allowed)), Ok(()));
        }
        let error = config
            .check_storage(&resources(
                serde_json::json!({"storage_min": "2G", "storage_max": "1G"}),
            ))
            .unwrap_err();
        assert!(error.contains("resources.storage_min (2G)"), "{error}");

        config.upper_limit_storage_megabyte = Some(1000.0);
        config.enable_storage_classes_allowlist = true;
        config.storage_classes = vec!["gp3".to_string()];
        config.enable_volume_attributes_classes_allowlist = true;
        config.volume_attributes_classes = vec![];
        for allowed in [
            serde_json::json!({}),
            serde_json::json!({"storage_max": "1G", "storage_class": "gp3"}),
            serde_json::json!({"storage_min": "500M", "storage_max": "1G"}),
            // An empty name counts as unset.
            serde_json::json!({"volume_attributes_class": ""}),
        ] {
            assert_eq!(config.check_storage(&resources(allowed)), Ok(()));
        }
        for (refused, expected) in [
            (
                serde_json::json!({"storage_max": "1001M"}),
                "resources.storage_max (1001M) is more than the maximum of 1000M",
            ),
            (
                serde_json::json!({"storage_min": "2G"}),
                "resources.storage_min (2G) is more than the maximum of 1000M",
            ),
            (
                serde_json::json!({"storage_class": "io2"}),
                "resources.storage_class 'io2' is not allowed on this installation (allowed: 'gp3')",
            ),
            (
                serde_json::json!({"volume_attributes_class": "iops-4000"}),
                "resources.volume_attributes_class 'iops-4000' is not allowed on this installation (allowed: none)",
            ),
        ] {
            let error = config.check_storage(&resources(refused)).unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
    }

    /// `check_memory` and `check_storage_autoscaling` refuse what the Kubernetes runner refuses at
    /// start, and only when the installation says so.
    #[test]
    fn memory_and_storage_autoscaling_are_refused_as_the_runner_refuses_them() {
        let resources =
            |value: serde_json::Value| -> ResourceConfig { serde_json::from_value(value).unwrap() };
        let check = |config: &ApiServerConfig, value: serde_json::Value| {
            let resources = resources(value);
            config
                .check_memory(&resources)
                .and_then(|()| config.check_storage_autoscaling(&resources))
        };
        let both = serde_json::json!({
            "memory_min": "64G", "memory_max": "64G", "storage_min": "1G", "storage_max": "8G",
        });
        let mut config = ApiServerConfig::test_config();

        // Unset, nothing but `memory_min` > `memory_max` is refused.
        assert_eq!(check(&config, both.clone()), Ok(()));
        let error = check(
            &config,
            serde_json::json!({"memory_min": "2G", "memory_max": "1G"}),
        )
        .unwrap_err();
        assert!(error.contains("resources.memory_min (2G)"), "{error}");

        // Allowed, as set by Helm.
        config.upper_limit_memory_megabyte = Some(64_000.0);
        config.enable_storage_autoscaling = Some(true);
        assert_eq!(check(&config, both.clone()), Ok(()));

        config.upper_limit_memory_megabyte = Some(1000.0);
        for (value, expected) in [
            (
                serde_json::json!({"memory_min": "2G"}),
                "resources.memory_min (2G) is more than the maximum of 1000M",
            ),
            (
                serde_json::json!({"memory_max": "1001M"}),
                "resources.memory_max (1001M) is more than the maximum of 1000M",
            ),
        ] {
            let error = check(&config, value).unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        assert_eq!(
            check(&config, serde_json::json!({"memory_max": "1G"})),
            Ok(())
        );

        config.enable_storage_autoscaling = Some(false);
        let error = check(
            &config,
            serde_json::json!({"storage_min": "1G", "storage_max": "8G"}),
        )
        .unwrap_err();
        assert!(
            error.contains("kubernetesRunner.enableStorageAutoscaling"),
            "{error}"
        );
        // A fixed size is not autoscaling.
        assert_eq!(
            check(&config, serde_json::json!({"storage_max": "8G"})),
            Ok(())
        );
    }

    /// The limits parse as the Helm chart passes them, and are unset without them.
    #[test]
    fn runner_limits_parse_from_helm_arguments() {
        let unset = ApiServerConfig::try_parse_from(["api-server"]).unwrap();
        assert_eq!(unset.upper_limit_memory_megabyte, None);
        assert_eq!(unset.enable_storage_autoscaling, None);
        let config = ApiServerConfig::try_parse_from([
            "api-server",
            "--upper-limit-memory-megabyte=32000",
            "--enable-storage-autoscaling=false",
        ])
        .unwrap();
        assert_eq!(config.upper_limit_memory_megabyte, Some(32000.0));
        assert_eq!(config.enable_storage_autoscaling, Some(false));
    }

    /// `--max-json-body-bytes` defaults to 64 MiB and takes a plain number of bytes.
    #[test]
    fn max_json_body_bytes_parses() {
        let unset = ApiServerConfig::try_parse_from(["api-server"]).unwrap();
        assert_eq!(unset.max_json_body_bytes, 64 * 1024 * 1024);
        let config =
            ApiServerConfig::try_parse_from(["api-server", "--max-json-body-bytes=1048576"])
                .unwrap();
        assert_eq!(config.max_json_body_bytes, 1048576);
        for value in ["64MiB", "-1"] {
            let arg = format!("--max-json-body-bytes={value}");
            assert!(ApiServerConfig::try_parse_from(["api-server", &arg]).is_err());
        }
    }

    /// The platform version suffix matches the edition of the build.
    #[test]
    fn platform_version_matches_edition() {
        let platform_version = default_platform_version();
        match crate::edition() {
            "EnterpriseDev" => assert!(
                platform_version.contains("+enterprise-dev"),
                "{platform_version}"
            ),
            "Enterprise" => assert!(
                platform_version.contains("+enterprise") && !platform_version.contains("-dev"),
                "{platform_version}"
            ),
            "Open source" => assert!(
                !platform_version.contains("enterprise"),
                "{platform_version}"
            ),
            edition => panic!("unexpected edition {edition}"),
        }
    }
}
