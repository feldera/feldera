use crate::api::endpoints::config::Configuration;
use crate::api::endpoints::pipeline_interaction::{
    extract_pipeline_dataflow_graph, extract_pipeline_lineage,
};
use crate::api::error::ApiError;
use crate::api::main::ServerState;
use crate::db::error::DBError;
use crate::db::operations::pipeline::{
    cleanup_old_support_data_collections, store_support_data_collection,
};
use crate::db::storage::Storage;
use crate::db::transaction;
use crate::db::types::combined_status::CombinedStatus;
use crate::db::types::pipeline::{ExtendedPipelineDescr, PipelineId};
use crate::db::types::tenant::TenantId;
use crate::diagnostic_redaction::{
    redact_connection_credentials, redact_connection_credentials_in_json,
};
use crate::error::ManagerError;
use crate::runner::error::RunnerError;
use crate::runner::interaction::format_timeout_error_message;
use crate::runner::pipeline_logs::FollowMode;
use actix_web::HttpResponse;
use actix_web::http::Method;
use actix_web::rt::time::timeout;
use awc::Client;
use chrono::{DateTime, Utc};
use feldera_types::adapter_stats::{INVALID_BYTES_MARKER, INVALID_FRAGMENT_MARKER};
use feldera_types::error::{DetailedError, ErrorResponse, debug_detail};
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::Value;
use std::borrow::Cow;
use std::cmp::min;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::time::{Duration, Instant, sleep};
use tracing::{debug, error, info};
use utoipa::{IntoParams, ToSchema};

const COLLECTION_TIMEOUT: Duration = Duration::from_secs(120);
const SKIPPED_BY_USER: &str = "Skipped due to user request";

const MISSING_FROM_DATA_SOURCE: &str =
    "Missing from data source (field was added in newer version)";

type BundleResult<T> = Result<T, String>;

/// Size cap for pipeline response. Counts transferred bytes: an item fetched
/// compressed can be much larger.  Applies to e.g., profiles collected.
const EXTENDED_RESPONSE_SIZE_LIMIT: usize = 300 * 1024 * 1024;

fn collect() -> bool {
    true
}

/// Query parameters to control support bundle data collection.
#[derive(Debug, Deserialize, IntoParams, ToSchema, Clone, Copy)]
pub struct SupportBundleParameters {
    /// Whether to collect new data from the running pipeline (default: true)
    /// When false, only previously collected data will be included in the bundle
    #[serde(default = "collect")]
    pub collect: bool,

    /// Maximum number of collections to include in the bundle, counted from
    /// the most recent. Must be at least 1; `limit=0` is rejected with HTTP 400.
    /// Omit the parameter to include every retained collection (which is capped
    /// server-side by `--support-data-retention`, default 3).
    ///
    /// With the default `collect=true`, `limit=1` returns only the collection
    /// gathered by this request. Combine with `collect=false` to return the
    /// most recent previously stored collections instead.
    #[serde(default)]
    pub limit: Option<u64>,

    /// Whether to collect circuit profile data (default: true)
    #[serde(default = "collect")]
    pub circuit_profile: bool,

    /// Whether to collect heap profile data (default: true)
    #[serde(default = "collect")]
    pub heap_profile: bool,

    /// Whether to collect metrics data (default: true)
    #[serde(default = "collect")]
    pub metrics: bool,

    /// Whether to collect logs data (default: true)
    #[serde(default = "collect")]
    pub logs: bool,

    /// Whether to collect stats data (default: true)
    #[serde(default = "collect")]
    pub stats: bool,

    /// Whether to collect pipeline configuration data (default: true)
    #[serde(default = "collect")]
    pub pipeline_config: bool,

    /// Whether the pipeline configuration includes the program source code
    /// (default: true). When false, the bundle removes from the pipeline
    /// configuration the SQL program, the UDF code, the generated Rust code,
    /// and the code excerpts in the compiler messages. The dataflow graph is a
    /// separate item, controlled by `dataflow_graph`.
    ///
    /// When the bundle includes the source code (`pipeline_config` and
    /// `source_code` are both true), it also includes the lineage of the
    /// program as `lineage.json`. The file holds `null` for a program compiled
    /// before the compiler computed lineage.
    #[serde(default = "collect")]
    pub source_code: bool,

    /// Set this option to true to remove data records (rows that the pipeline
    /// reads or writes) from connector errors in `stats.json`. The manager
    /// replaces the whole message of each parse error and each encode error
    /// with `Message removed because no_user_data is true.` It does the same
    /// for a transport error, a fatal error, or a health description that
    /// quotes a record. It removes the `record` field from each error whose
    /// message it replaces. Other transport errors, fatal errors, and health
    /// descriptions keep their text. They can contain values that an external
    /// system reports, such as a database error.
    ///
    /// The manager leaves out `logs.txt`. The manifests keep only the HTTP
    /// status of a failed step. Other files can still contain records. The
    /// option applies to the data that this download collects and the data that
    /// the manager collected earlier. The default is false.
    ///
    /// The manager sends the header `feldera-no-user-data: true` when it
    /// applies the option. An older Feldera instance ignores the option. `fda`
    /// and the Python SDK then stop with an error and do not save the bundle.
    #[serde(default)]
    pub no_user_data: bool,

    /// Whether to collect system configuration data (default: true)
    #[serde(default = "collect")]
    pub system_config: bool,

    /// Whether to collect dataflow graph data (default: true)
    #[serde(default = "collect")]
    pub dataflow_graph: bool,

    /// Whether to collect the pipeline monitor event history (default: true)
    #[serde(default = "collect")]
    pub pipeline_events: bool,
}

impl SupportBundleParameters {
    /// Whether the bundle includes the program source code and its lineage.
    fn includes_source_code(&self) -> bool {
        self.pipeline_config && self.source_code
    }
}

impl Default for SupportBundleParameters {
    /// Default enables all data collection types.
    /// For production background collection, set `dataflow_graph: false`
    /// to exclude expensive items.
    fn default() -> Self {
        Self {
            collect: true,
            limit: None,
            circuit_profile: true,
            heap_profile: true,
            metrics: true,
            logs: true,
            stats: true,
            pipeline_config: true,
            source_code: true,
            no_user_data: false,
            system_config: true,
            dataflow_graph: true,
            pipeline_events: true,
        }
    }
}

/// Fetch data from a pipeline endpoint, within `COLLECTION_TIMEOUT` from the
/// request to the last byte of the body.
///
/// `query_string` is appended verbatim after `?` and must already be URL-encoded
/// (e.g., `"include_connector_errors=true"`). Pass `""` for endpoints that take no query.
#[allow(clippy::too_many_arguments)]
async fn fetch_pipeline_data(
    state: &ServerState,
    client: &awc::Client,
    tenant_id: TenantId,
    pipeline_name: &str,
    endpoint: &str,
    query_string: &str,
    body_size_limit: Option<usize>,
    accept_encoding: Option<&str>,
) -> Result<HttpResponse, ManagerError> {
    let fetch = state
        .runner
        .forward_http_request_to_pipeline_by_name_with_accept_encoding(
            client,
            tenant_id,
            pipeline_name,
            Method::GET,
            endpoint,
            query_string,
            Some(COLLECTION_TIMEOUT),
            body_size_limit,
            accept_encoding,
        );
    within(COLLECTION_TIMEOUT, pipeline_name, endpoint, fetch).await
}

/// Fails `fetch` if its whole response does not arrive within `limit`.
///
/// The runner's limit stops when the response headers arrive, so it does not
/// stop a pipeline that sends its headers and then a slow body. For example,
/// a multihost pipeline sends the headers of its profile with the first
/// host's profile, before the other hosts' profiles arrive.
async fn within(
    limit: Duration,
    pipeline_name: &str,
    endpoint: &str,
    fetch: impl Future<Output = Result<HttpResponse, ManagerError>>,
) -> Result<HttpResponse, ManagerError> {
    timeout(limit, fetch).await.unwrap_or_else(|_| {
        Err(RunnerError::PipelineInteractionUnreachable {
            pipeline_name: pipeline_name.to_string(),
            request: format!("GET /{endpoint}"),
            error: format_timeout_error_message(limit, "the response body was not complete"),
        }
        .into())
    })
}

/// Reads the pipeline's retained logs.
async fn collect_pipeline_logs(
    state: &ServerState,
    client: &awc::Client,
    tenant_id: TenantId,
    pipeline_name: &str,
) -> Result<String, ManagerError> {
    let response = state
        .runner
        // The bundle wants the whole retained buffer every time, and nothing after it.
        .get_logs_from_pipeline(client, tenant_id, pipeline_name, FollowMode::Snapshot)
        .await?;

    Ok(drain_logs(response, Duration::from_millis(500), COLLECTION_TIMEOUT).await)
}

/// Reads a log stream until it ends, pauses for `gap`, or `total` has passed.
/// The limits matter for a runner older than `follow=false`, which streams forever.
async fn drain_logs<S, B, E>(mut stream: S, gap: Duration, total: Duration) -> String
where
    S: futures_util::Stream<Item = Result<B, E>> + Unpin,
    B: AsRef<[u8]>,
    E: std::fmt::Display,
{
    let deadline = Instant::now() + total;
    let mut first_line = true;
    let mut logs = String::with_capacity(4096);

    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        // `timeout` polls the stream before the timer, so a ready stream never times out.
        if left.is_zero() {
            break;
        }
        let wait = if first_line { left } else { min(gap, left) };
        let Ok(Some(chunk)) = timeout(wait, stream.next()).await else {
            break;
        };
        match chunk {
            Ok(chunk) => {
                logs.push_str(&String::from_utf8_lossy(chunk.as_ref()));
                first_line = false;
            }
            Err(e) => {
                let _ = write!(&mut logs, "ERROR: Unable to read server response: {e}");
            }
        }
    }

    logs
}

/// Prettify JSON data for better readability in support bundles.
fn json_prettify(data: Vec<u8>) -> Vec<u8> {
    if let Ok(json) = serde_json::from_slice::<serde_json::Value>(&data) {
        serde_json::to_vec_pretty(&json).unwrap_or(data)
    } else {
        data
    }
}

/// Compress data to .gz
fn gz_compress(data: Vec<u8>) -> Result<Vec<u8>, String> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(&data).map_err(|e| e.to_string())?;
    encoder.finish().map_err(|e| e.to_string())
}

/// Decompress data from .gz
fn gz_decompress(data: &[u8]) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let mut decoder = flate2::read::GzDecoder::new(data);
    let mut decompressed = Vec::new();
    decoder
        .read_to_end(&mut decompressed)
        .map_err(|e| e.to_string())?;
    Ok(decompressed)
}

/// A gzip member, split into the parts that a deflated ZIP entry holds.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GzipMember<'a> {
    /// The raw deflate stream.
    pub deflate: &'a [u8],
    /// CRC-32 of the uncompressed data.
    pub crc32: u32,
    /// Size of the uncompressed data, modulo 2^32.
    pub size: u32,
}

/// Splits `data` into its deflate stream and trailer, if `data` is a gzip
/// member with the 10-byte header without flags that `gz_compress` writes.
fn gzip_member(data: &[u8]) -> Option<GzipMember<'_>> {
    const HEADER: usize = 10;
    const TRAILER: usize = 8;
    // ID1, ID2, deflate method, no flags.
    if data.len() < HEADER + TRAILER || data[..4] != [0x1f, 0x8b, 8, 0] {
        return None;
    }
    let (rest, trailer) = data.split_at(data.len() - TRAILER);
    let (crc32, size) = trailer.split_at(4);
    Some(GzipMember {
        deflate: &rest[HEADER..],
        crc32: u32::from_le_bytes(crc32.try_into().ok()?),
        size: u32::from_le_bytes(size.try_into().ok()?),
    })
}

/// The data of one file in a support bundle.
#[derive(Debug, Clone, Copy)]
pub(crate) enum ZipContent<'a> {
    /// Bytes that the ZIP writer stores with the given method.
    Bytes(&'a [u8], zip::CompressionMethod),
    /// A gzip member whose deflate stream becomes the file's data unchanged.
    Gzip(GzipMember<'a>),
}

/// A `Content-Encoding` the collector accepts from a pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransportEncoding {
    Identity,
    Gzip,
}

/// Parses a `Content-Encoding` header value; an absent header is identity.
fn parse_transport_encoding(value: &str) -> BundleResult<TransportEncoding> {
    match value.to_ascii_lowercase().as_str() {
        "" | "identity" => Ok(TransportEncoding::Identity),
        "gzip" | "x-gzip" => Ok(TransportEncoding::Gzip),
        other => Err(format!("unsupported Content-Encoding {other:?}")),
    }
}

/// Undoes the transport encoding of `body`.
fn decode_transport_encoding(body: Vec<u8>, content_encoding: &str) -> BundleResult<Vec<u8>> {
    match parse_transport_encoding(content_encoding)? {
        TransportEncoding::Identity => Ok(body),
        TransportEncoding::Gzip => gz_decompress(&body),
    }
}

/// Converts a pipeline's JSON profile response to the stored form,
/// gzip-compressed JSON, whether it arrived gzip-compressed, as plain JSON, or
/// as a zip holding `profile.json`. Legacy pipelines send the last two.
fn stored_json_profile(
    body: Vec<u8>,
    content_type: &str,
    content_encoding: &str,
) -> BundleResult<Vec<u8>> {
    match parse_transport_encoding(content_encoding)? {
        TransportEncoding::Gzip => Ok(body),
        TransportEncoding::Identity if content_type.contains("application/zip") => {
            extract_from_zip(&body, "profile.json").and_then(gz_compress)
        }
        TransportEncoding::Identity => gz_compress(body),
    }
}

/// Removes `fields` from `value` if `value` is a JSON object.
fn remove_fields(value: Option<&mut serde_json::Value>, fields: &[&str]) {
    if let Some(serde_json::Value::Object(object)) = value {
        for field in fields {
            object.shift_remove(*field);
        }
    }
}

/// Removes the program source code from `config`, a pipeline configuration in
/// JSON: the SQL program, the UDF code, the generated Rust code, the circuit
/// IR, the copy of the dataflow graph that older collections hold, and the
/// code excerpts in the compiler messages.
fn strip_source_code(config: &[u8]) -> BundleResult<Vec<u8>> {
    let mut config: serde_json::Value = feldera_types::deep_json::from_slice(config)
        .map_err(|e| format!("Failed to parse the configuration to remove the source code: {e}"))?;
    if !config.is_object() {
        return Err(
            "Failed to remove the source code: the configuration is not a JSON object".into(),
        );
    }
    remove_fields(Some(&mut config), &["program_code", "udf_rust", "udf_toml"]);
    remove_fields(
        config.pointer_mut("/program_info"),
        &["main_rust", "udf_stubs", "circuit_ir", "dataflow"],
    );
    remove_fields(
        config.pointer_mut("/program_error/rust_compilation"),
        &["stdout", "stderr"],
    );
    for (messages, excerpt) in [
        ("/program_error/sql_compilation/messages", "snippet"),
        ("/program_error/rust_compilation/messages", "rendered"),
    ] {
        if let Some(serde_json::Value::Array(messages)) = config.pointer_mut(messages) {
            for message in messages {
                remove_fields(Some(message), &[excerpt]);
            }
        }
    }
    serde_json::to_vec_pretty(&config).map_err(|e| e.to_string())
}

const REMOVED_MESSAGE: &str = "Message removed because no_user_data is true.";

fn quotes_record(message: &str) -> bool {
    message.contains(INVALID_FRAGMENT_MARKER) || message.contains(INVALID_BYTES_MARKER)
}

/// Remove records from the error lists and diagnostic strings of one connector.
fn replace_connector_messages(connector: &mut Value) -> BundleResult<usize> {
    let connector = connector
        .as_object_mut()
        .ok_or("Expected a connector object")?;
    let mut replaced = 0;
    for field in ["parse_errors", "transport_errors", "encode_errors"] {
        let Some(list) = connector.get_mut(field).filter(|v| !v.is_null()) else {
            continue;
        };
        for error in list
            .as_array_mut()
            .ok_or_else(|| format!("Expected an array in {field}"))?
        {
            let error = error
                .as_object_mut()
                .ok_or("Expected a connector error object")?;
            let has_record = match error.get("record") {
                None | Some(Value::Null) => false,
                Some(Value::String(_)) => true,
                _ => return Err("Expected text in record".into()),
            };
            let message = error
                .get("message")
                .and_then(Value::as_str)
                .ok_or("Expected text in message")?;
            if field != "transport_errors" || has_record || quotes_record(message) {
                error.shift_remove("record");
                error.insert("message".into(), REMOVED_MESSAGE.into());
                replaced += 1;
            }
        }
    }
    replaced += replace_diagnostic(connector.get_mut("fatal_error"))?;
    if let Some(health) = connector.get_mut("health").filter(|v| !v.is_null()) {
        let health = health
            .as_object_mut()
            .ok_or("Expected a connector health object")?;
        replaced += replace_diagnostic(health.get_mut("description"))?;
    }
    Ok(replaced)
}

fn replace_diagnostic(value: Option<&mut Value>) -> BundleResult<usize> {
    match value {
        Some(Value::String(text)) if quotes_record(text) => {
            *text = REMOVED_MESSAGE.into();
            Ok(1)
        }
        None | Some(Value::String(_) | Value::Null) => Ok(0),
        _ => Err("Expected text in the connector diagnostic".into()),
    }
}

/// Returns the processed `stats.json` and the number of messages that it replaced.
fn remove_user_data_from_stats(content: &[u8]) -> BundleResult<(Vec<u8>, usize)> {
    let mut stats: Value = serde_json::from_slice(content).map_err(|e| {
        format!(
            "Invalid stats JSON at line {}, column {}",
            e.line(),
            e.column()
        )
    })?;
    let mut replaced = 0;
    for field in ["inputs", "outputs"] {
        let connectors = stats
            .get_mut(field)
            .and_then(Value::as_array_mut)
            .ok_or_else(|| format!("Expected an array in {field}"))?;
        for connector in connectors {
            replaced += replace_connector_messages(connector)?;
        }
    }
    Ok((
        serde_json::to_vec_pretty(&stats).map_err(|e| e.to_string())?,
        replaced,
    ))
}

/// Extract a specific file from a ZIP archive
fn extract_from_zip(zip_data: &[u8], filename: &str) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let cursor = std::io::Cursor::new(zip_data);
    let mut archive = zip::ZipArchive::new(cursor).map_err(|e| format!("Invalid ZIP: {}", e))?;

    let mut file = archive
        .by_name(filename)
        .map_err(|e| format!("File '{}' not found in ZIP: {}", filename, e))?;

    let mut contents = Vec::new();
    file.read_to_end(&mut contents)
        .map_err(|e| format!("Failed to read '{}' from ZIP: {}", filename, e))?;

    Ok(contents)
}

/// Convert the HTTP response from a pipeline to a bundle result or
/// a string error message in case of an error.
async fn response_to_bundle_result(
    response: Result<HttpResponse, ManagerError>,
) -> BundleResult<Vec<u8>> {
    response_to_bundle_result_with_transform(response, |body, _, _| Ok(body)).await
}

/// Convert the HTTP response from a pipeline to a bundle result, passing a
/// successful body through `transform(body, content_type, content_encoding)`.
async fn response_to_bundle_result_with_transform<F>(
    response: Result<HttpResponse, ManagerError>,
    transform: F,
) -> BundleResult<Vec<u8>>
where
    F: FnOnce(Vec<u8>, &str, &str) -> BundleResult<Vec<u8>>,
{
    match response {
        Ok(response) if response.status().is_success() => {
            let header_value = |name| {
                response
                    .headers()
                    .get(name)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string()
            };
            let content_type = header_value(actix_web::http::header::CONTENT_TYPE);
            let content_encoding = header_value(actix_web::http::header::CONTENT_ENCODING);

            let body_bytes = actix_web::body::to_bytes(response.into_body())
                .await
                .map(|bytes| bytes.to_vec())
                .map_err(|e| e.to_string())?;

            transform(body_bytes, &content_type, &content_encoding)
        }
        Ok(response) => {
            let mut error_string = format!("HTTP {}", response.status());
            let body = response.into_body();
            let body_bytes = actix_web::body::to_bytes(body).await.unwrap_or_default();
            if !body_bytes.is_empty() {
                let body_str = String::from_utf8_lossy(&body_bytes);
                if let Ok(error_response) = serde_json::from_str::<ErrorResponse>(&body_str) {
                    let _ = write!(
                        &mut error_string,
                        ": {}",
                        error_response.message.trim_end_matches('\n')
                    );
                } else {
                    let _ = write!(&mut error_string, ": {}", body_str.trim_end_matches('\n'));
                }
            }
            Err(error_string)
        }
        Err(e) => Err(e.to_string()),
    }
}

/// Per-file outcome inside one collection: successfully placed in the ZIP,
/// failed to retrieve, or skipped by the caller's query parameters.
#[derive(Debug, Default, serde::Serialize)]
pub(crate) struct CollectionSummary {
    pub collected: Vec<String>,
    pub failed: Vec<CollectionFailure>,
    pub skipped: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub no_user_data: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages_replaced: Option<usize>,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct CollectionFailure {
    pub file: String,
    pub reason: String,
}

impl CollectionSummary {
    fn collected(&mut self, file: &str) {
        self.collected.push(file.to_string());
    }

    fn failed(&mut self, file: &str, reason: String) {
        self.failed.push(CollectionFailure {
            file: file.to_string(),
            reason,
        });
    }

    fn collection_failed(&mut self, file: &str, reason: &str) {
        if reason == SKIPPED_BY_USER {
            return;
        }
        let reason = if !self.no_user_data || reason == MISSING_FROM_DATA_SOURCE {
            reason.to_owned()
        } else if let Some(code) = reason
            .strip_prefix("HTTP ")
            .and_then(|rest| rest.get(..3))
            .filter(|code| code.bytes().all(|b| b.is_ascii_digit()))
        {
            format!("HTTP {code}")
        } else {
            // A stored reason can quote a remote response, so keep only the HTTP status.
            "Reason removed because no_user_data is true.".to_owned()
        };
        self.failed(file, reason);
    }

    fn skipped(&mut self, file: &str) {
        self.skipped.push(file.to_string());
    }
}

/// Support bundle data collected from various sources at a single point in time.
#[derive(Debug, serde::Serialize, Eq, PartialEq)]
pub struct SupportBundleData {
    /// Version of the stored collection. Missing versions are unproven legacy
    /// data and must pass through export redaction.
    #[serde(default)]
    pub version: u32,
    pub time: DateTime<Utc>,
    /// Formerly the graphviz circuit profile; always `Err(SKIPPED_BY_USER)` now.
    /// The field keeps its slot because stored bundles encode fields by position.
    pub legacy_dot_profile: BundleResult<Vec<u8>>,
    pub json_circuit_profile: BundleResult<Vec<u8>>,
    pub heap_profile: BundleResult<Vec<u8>>,
    pub metrics: BundleResult<Vec<u8>>,
    pub logs: BundleResult<String>,
    pub stats: BundleResult<Vec<u8>>,
    pub pipeline_config: BundleResult<Vec<u8>>,
    pub system_config: BundleResult<Vec<u8>>,
    pub dataflow_graph: BundleResult<Vec<u8>>,
    pub pipeline_events: BundleResult<Vec<u8>>,
    pub lineage: BundleResult<Vec<u8>>,
}

impl SupportBundleData {
    /// Current stored collection version; the exported file schemas stay the same.
    pub const fn current_version() -> u32 {
        7
    }

    /// Collections at this version or later were written with this scrub;
    /// older ones are scrubbed again at export.
    pub const REDACTED_SINCE_VERSION: u32 = 6;

    #[cfg(test)]
    pub(crate) fn test_data() -> Self {
        Self {
            version: Self::current_version(),
            time: chrono::Utc::now(),
            legacy_dot_profile: Err(SKIPPED_BY_USER.to_string()),
            json_circuit_profile: Ok(vec![1, 2, 3]),
            heap_profile: Ok(vec![4, 5, 6]),
            metrics: Ok(vec![7, 8, 9]),
            logs: Ok("test logs".to_string()),
            // Diagnostics are decoded for redaction, so they hold JSON.
            stats: Ok(b"{}".to_vec()),
            pipeline_config: gz_compress(b"{}".to_vec()),
            system_config: Ok(vec![16, 17, 18]),
            dataflow_graph: Ok(vec![19, 20, 21]),
            pipeline_events: Ok(b"[]".to_vec()),
            lineage: Ok(b"null".to_vec()),
        }
    }
}

impl<'de> serde::Deserialize<'de> for SupportBundleData {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Helper function to create a default error for missing fields
        fn missing_field_error<T>() -> BundleResult<T> {
            Err(MISSING_FROM_DATA_SOURCE.to_string())
        }

        #[derive(serde::Deserialize)]
        struct Helper {
            #[serde(default)]
            version: u32,
            time: DateTime<Utc>,
            #[serde(default)]
            legacy_dot_profile: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            json_circuit_profile: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            heap_profile: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            metrics: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            logs: Option<BundleResult<String>>,
            #[serde(default)]
            stats: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            pipeline_config: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            system_config: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            dataflow_graph: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            pipeline_events: Option<BundleResult<Vec<u8>>>,
            #[serde(default)]
            lineage: Option<BundleResult<Vec<u8>>>,
        }

        let helper = Helper::deserialize(deserializer)?;

        Ok(SupportBundleData {
            version: helper.version,
            time: helper.time,
            legacy_dot_profile: helper
                .legacy_dot_profile
                .unwrap_or_else(missing_field_error),
            json_circuit_profile: helper
                .json_circuit_profile
                .unwrap_or_else(missing_field_error),
            heap_profile: helper.heap_profile.unwrap_or_else(missing_field_error),
            metrics: helper.metrics.unwrap_or_else(missing_field_error),
            logs: helper.logs.unwrap_or_else(missing_field_error),
            stats: helper.stats.unwrap_or_else(missing_field_error),
            pipeline_config: helper.pipeline_config.unwrap_or_else(missing_field_error),
            system_config: helper.system_config.unwrap_or_else(missing_field_error),
            dataflow_graph: helper.dataflow_graph.unwrap_or_else(missing_field_error),
            pipeline_events: helper.pipeline_events.unwrap_or_else(missing_field_error),
            lineage: helper.lineage.unwrap_or_else(missing_field_error),
        })
    }
}

impl SupportBundleData {
    pub(crate) async fn collect(
        state: &ServerState,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        params: &SupportBundleParameters,
    ) -> Result<Self, ManagerError> {
        // Helper function to create skipped result
        fn skipped<T>() -> BundleResult<T> {
            Err(SKIPPED_BY_USER.to_string())
        }

        let (
            (json_circuit_profile, heap_profile),
            metrics,
            logs,
            stats,
            pipeline_config,
            system_config,
            dataflow_graph,
            pipeline_events,
            lineage,
        ) = tokio::join!(
            // Profiles can be very large: fetching them one after another keeps the
            // pipeline memory bounded.
            async {
                let json_circuit_profile = if params.circuit_profile {
                    Self::collect_json_circuit_profile(state, client, tenant_id, pipeline_name)
                        .await
                } else {
                    skipped()
                };
                let heap_profile = if params.heap_profile {
                    Self::collect_heap_profile(state, client, tenant_id, pipeline_name).await
                } else {
                    skipped()
                };
                (json_circuit_profile, heap_profile)
            },
            async {
                if params.metrics {
                    Self::collect_metrics(state, client, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
            Self::collect_logs(
                params,
                collect_pipeline_logs(state, client, tenant_id, pipeline_name)
            ),
            async {
                if params.stats {
                    Self::collect_stats(state, client, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
            async {
                if params.pipeline_config {
                    Self::collect_pipeline_config(state, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
            async {
                if params.system_config {
                    Self::collect_system_config(state).await
                } else {
                    skipped()
                }
            },
            async {
                if params.dataflow_graph {
                    Self::collect_dataflow_graph(state, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
            async {
                if params.pipeline_events {
                    Self::collect_pipeline_events(state, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
            async {
                if params.includes_source_code() {
                    Self::collect_lineage(state, tenant_id, pipeline_name).await
                } else {
                    skipped()
                }
            },
        );

        Ok(SupportBundleData {
            version: Self::current_version(),
            time: chrono::Utc::now(),
            legacy_dot_profile: skipped(),
            json_circuit_profile,
            heap_profile,
            metrics,
            logs,
            stats,
            pipeline_config,
            system_config,
            dataflow_graph,
            pipeline_events,
            lineage,
        }
        .redact_diagnostics())
    }

    /// Removes URL passwords from the diagnostics of this collection: the
    /// error and status detail fields of the pipeline record, the monitor
    /// events, `/stats`, and the logs. The pipeline on a fixed runtime does
    /// not emit them; this covers a pipeline on an older runtime and the
    /// collections stored before [`Self::REDACTED_SINCE_VERSION`]. SQL,
    /// UDFs, and configuration are kept as supplied.
    pub(crate) fn redact_diagnostics(mut self) -> Self {
        // Failed endpoint requests carry the runtime error in the metadata,
        // even when there is no successful file payload to redact.
        for result in [
            &mut self.legacy_dot_profile,
            &mut self.json_circuit_profile,
            &mut self.heap_profile,
            &mut self.metrics,
            &mut self.stats,
            &mut self.pipeline_config,
            &mut self.system_config,
            &mut self.dataflow_graph,
            &mut self.pipeline_events,
            &mut self.lineage,
        ] {
            redact_failure_reason(result);
        }
        redact_failure_reason(&mut self.logs);
        if let Ok(content) = &self.pipeline_config {
            self.pipeline_config = redact_pipeline_record(content);
        }
        if let Ok(content) = &self.pipeline_events {
            self.pipeline_events = redact_json_document(content, "pipeline events");
        }
        if let Ok(content) = &self.stats {
            self.stats = redact_json_document(content, "stats");
        }
        if let Ok(content) = &self.logs
            && let Cow::Owned(redacted) = redact_connection_credentials(content)
        {
            self.logs = Ok(redacted);
        }
        self
    }

    async fn collect_json_circuit_profile(
        state: &ServerState,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let response = fetch_pipeline_data(
            state,
            client,
            tenant_id,
            pipeline_name,
            "dump_json_profile",
            "",
            Some(EXTENDED_RESPONSE_SIZE_LIMIT),
            Some("gzip"),
        )
        .await;

        response_to_bundle_result_with_transform(response, stored_json_profile).await
    }

    async fn collect_heap_profile(
        state: &ServerState,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let response = fetch_pipeline_data(
            state,
            client,
            tenant_id,
            pipeline_name,
            "heap_profile",
            "",
            Some(EXTENDED_RESPONSE_SIZE_LIMIT),
            Some("gzip"),
        )
        .await;

        response_to_bundle_result_with_transform(response, |body, _, encoding| {
            decode_transport_encoding(body, encoding)
        })
        .await
    }

    async fn collect_metrics(
        state: &ServerState,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let response = fetch_pipeline_data(
            state,
            client,
            tenant_id,
            pipeline_name,
            "metrics",
            "",
            None,
            None,
        )
        .await;

        response_to_bundle_result(response).await
    }

    async fn collect_logs(
        params: &SupportBundleParameters,
        fetch: impl Future<Output = Result<String, ManagerError>>,
    ) -> BundleResult<String> {
        if params.logs && !params.no_user_data {
            fetch.await.map_err(|e| e.to_string())
        } else {
            Err(SKIPPED_BY_USER.to_owned())
        }
    }

    /// Fetch `/stats` from the running pipeline, requesting
    /// `?include_connector_errors=true` so the response carries the recent
    /// per-endpoint error message arrays alongside the counters. Connector
    /// error messages survive pipeline restarts via the checkpoint, so
    /// post-resume bundles still capture them.
    async fn collect_stats(
        state: &ServerState,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let response = fetch_pipeline_data(
            state,
            client,
            tenant_id,
            pipeline_name,
            "stats",
            "include_connector_errors=true",
            None,
            None,
        )
        .await;

        response_to_bundle_result(response).await.map(json_prettify)
    }

    async fn collect_pipeline_config(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        Self::get_pipeline_configuration(state, tenant_id, pipeline_name)
            .await
            .map_err(|e| e.to_string())
            .and_then(gz_compress)
    }

    async fn collect_system_config(state: &ServerState) -> BundleResult<Vec<u8>> {
        Self::get_system_configuration(state)
            .await
            .map_err(|e| e.to_string())
    }

    async fn collect_dataflow_graph(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        Self::get_dataflow_graph(state, tenant_id, pipeline_name)
            .await
            .map_err(|e| e.to_string())
            .map(json_prettify)
    }

    async fn collect_lineage(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let lineage = extract_pipeline_lineage(state, tenant_id, pipeline_name)
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_vec(&lineage).map_err(|e| format!("Failed to serialize lineage: {e}"))
    }

    /// Snapshot the pipeline monitor event history via the database. Bypasses
    /// HTTP since the data lives locally and we want the structured form (all
    /// detail fields) rather than the truncated `status` selector.
    async fn collect_pipeline_events(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> BundleResult<Vec<u8>> {
        let events = state
            .db
            .list_pipeline_monitor_events_extended(tenant_id, pipeline_name.to_string())
            .await
            .map_err(|e| e.to_string())?;
        serde_json::to_vec_pretty(&events).map_err(|e| e.to_string())
    }

    /// Adds this collection's files to a bundle. `add_to_zip` receives the file
    /// name and its data: items that are already compressed (gzip, zip) are
    /// stored verbatim, everything else deflated.
    #[allow(clippy::type_complexity)]
    pub(crate) async fn push_to_zip(
        &self,
        add_to_zip: &mut dyn FnMut(&str, ZipContent<'_>) -> Result<(), Box<dyn std::error::Error>>,
        params: &SupportBundleParameters,
    ) -> Result<CollectionSummary, Box<dyn std::error::Error>> {
        use ZipContent::{Bytes, Gzip};
        use zip::CompressionMethod::{Deflated, Stored};

        let mut summary = CollectionSummary {
            no_user_data: params.no_user_data,
            ..Default::default()
        };

        // Add circuit profile
        if params.circuit_profile {
            match &self.json_circuit_profile {
                // Since data version 4 the profile is stored as gzip-compressed JSON,
                // which the bundle carries unchanged: a large profile is never
                // inflated on the manager.
                Ok(content) if self.version >= 4 => {
                    let _ = add_to_zip("circuit_profile.json.gz", Bytes(content, Stored));
                    summary.collected("circuit_profile.json.gz");
                }
                // Older versions hold a zip with `profile.json` inside.
                Ok(content) => match extract_from_zip(content, "profile.json").and_then(|json| {
                    gz_compress(json).map_err(|e| format!("Failed to compress: {e}"))
                }) {
                    Ok(gz) => {
                        let _ = add_to_zip("circuit_profile.json.gz", Bytes(&gz, Stored));
                        summary.collected("circuit_profile.json.gz");
                    }
                    Err(reason) => summary.failed("circuit_profile.json.gz", reason),
                },
                Err(e) => summary.collection_failed("circuit_profile.json.gz", e),
            }
        } else {
            summary.skipped("circuit_profile.json.gz");
        }

        // Add heap profile
        if params.heap_profile {
            match &self.heap_profile {
                Ok(content) => {
                    let _ = add_to_zip("heap_profile.pb.gz", Bytes(content, Stored));
                    summary.collected("heap_profile.pb.gz");
                }
                Err(e) => summary.collection_failed("heap_profile.pb.gz", e),
            }
        } else {
            summary.skipped("heap_profile.pb.gz");
        }

        // Add metrics
        if params.metrics {
            match &self.metrics {
                Ok(content) => {
                    let _ = add_to_zip("metrics.txt", Bytes(content, Deflated));
                    summary.collected("metrics.txt");
                }
                Err(e) => summary.collection_failed("metrics.txt", e),
            }
        } else {
            summary.skipped("metrics.txt");
        }

        // Add logs. `no_user_data` leaves them out, because the log is not filtered.
        if params.no_user_data {
            summary.skipped("logs.txt");
        } else if params.logs {
            match &self.logs {
                Ok(content) => {
                    let _ = add_to_zip("logs.txt", Bytes(content.as_bytes(), Deflated));
                    summary.collected("logs.txt");
                }
                Err(e) => summary.collection_failed("logs.txt", e),
            }
        } else {
            summary.skipped("logs.txt");
        }

        // Add stats
        if params.stats {
            match &self.stats {
                Ok(content) if params.no_user_data => match remove_user_data_from_stats(content) {
                    Ok((stats, count)) => {
                        add_to_zip("stats.json", Bytes(&stats, Deflated))?;
                        summary.collected("stats.json");
                        summary.messages_replaced = Some(count);
                    }
                    Err(reason) => {
                        summary.failed("stats.json", format!("Cannot apply no_user_data. {reason}"))
                    }
                },
                Ok(content) => {
                    let _ = add_to_zip("stats.json", Bytes(content, Deflated));
                    summary.collected("stats.json");
                }
                Err(e) => summary.collection_failed("stats.json", e),
            }
        } else {
            summary.skipped("stats.json");
        }

        // Add pipeline config
        if params.pipeline_config {
            match &self.pipeline_config {
                // The field holds gzip-compressed JSON, which version 0 bundles
                // carry as it is.
                Ok(content) if self.version == 0 && params.source_code => {
                    let _ = add_to_zip("pipeline_config.json.gz", Bytes(content, Stored));
                    summary.collected("pipeline_config.json.gz");
                }
                // Later versions carry the JSON: the stored deflate stream when it
                // keeps the source code, else the decompressed JSON, without the
                // source code if requested, deflated again.
                Ok(content) => match gzip_member(content) {
                    Some(member) if params.source_code => {
                        let _ = add_to_zip("pipeline_config.json", Gzip(member));
                        summary.collected("pipeline_config.json");
                    }
                    _ => {
                        let config = gz_decompress(content)
                            .map_err(|e| format!("Failed to decompress: {e}"))
                            .and_then(|config| {
                                if params.source_code {
                                    Ok(config)
                                } else {
                                    strip_source_code(&config)
                                }
                            });
                        match config {
                            Ok(config) => {
                                let _ =
                                    add_to_zip("pipeline_config.json", Bytes(&config, Deflated));
                                summary.collected("pipeline_config.json");
                                if !params.source_code {
                                    summary.skipped("source code in pipeline_config.json");
                                }
                            }
                            Err(reason) => summary.failed("pipeline_config.json", reason),
                        }
                    }
                },
                Err(e) => {
                    let name = if self.version > 0 {
                        "pipeline_config.json"
                    } else {
                        "pipeline_config.json.gz"
                    };
                    summary.collection_failed(name, e);
                }
            }
        } else {
            summary.skipped("pipeline_config.json");
        }

        // Add system config
        if params.system_config {
            match &self.system_config {
                Ok(content) => {
                    let _ = add_to_zip("system_config.json", Bytes(content, Deflated));
                    summary.collected("system_config.json");
                }
                Err(e) => summary.collection_failed("system_config.json", e),
            }
        } else {
            summary.skipped("system_config.json");
        }

        // Add dataflow graph
        if params.dataflow_graph {
            match &self.dataflow_graph {
                Ok(content) => {
                    let _ = add_to_zip("dataflow_graph.json", Bytes(content, Deflated));
                    summary.collected("dataflow_graph.json");
                }
                Err(e) => summary.collection_failed("dataflow_graph.json", e),
            }
        } else {
            summary.skipped("dataflow_graph.json");
        }

        // Pipeline events were added in bundle data version 5; for earlier
        // versions the field is filled by the deserializer with a sentinel error
        // we map to the standard "missing field" message instead of a failure.
        if params.pipeline_events {
            match &self.pipeline_events {
                Ok(content) => {
                    let _ = add_to_zip("pipeline_events.json", Bytes(content, Deflated));
                    summary.collected("pipeline_events.json");
                }
                Err(e) => summary.collection_failed("pipeline_events.json", e),
            }
        } else {
            summary.skipped("pipeline_events.json");
        }

        // The lineage goes with the source code. Bundle data of version 6 or
        // older has no lineage: a bundle with source code then shows the
        // lineage as failed, with the "missing field" message.
        if params.includes_source_code() {
            match &self.lineage {
                Ok(content) => {
                    let _ = add_to_zip("lineage.json", Bytes(content, Deflated));
                    summary.collected("lineage.json");
                }
                Err(e) => {
                    if e != SKIPPED_BY_USER {
                        summary.failed("lineage.json", e.clone());
                    }
                }
            }
        } else {
            summary.skipped("lineage.json");
        }

        Ok(summary)
    }

    /// Get pipeline configuration from local database, without the dataflow
    /// graph, which the bundle has as `dataflow_graph.json`.
    async fn get_pipeline_configuration(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<Vec<u8>, ManagerError> {
        let mut pipeline = state.db.get_pipeline(tenant_id, pipeline_name).await?;
        if let Some(serde_json::Value::Object(program_info)) = &mut pipeline.program_info {
            program_info.shift_remove("dataflow");
        }

        serde_json::to_vec_pretty(&pipeline_record(&pipeline)).map_err(|e| {
            ManagerError::from(ApiError::UnableToCreateSupportBundle {
                reason: format!("Failed to serialize pipeline config: {}", e),
            })
        })
    }

    /// Get system configuration
    async fn get_system_configuration(state: &ServerState) -> Result<Vec<u8>, ManagerError> {
        let config = Configuration::gather(state).await;
        serde_json::to_vec_pretty(&config).map_err(|e| {
            ManagerError::from(ApiError::UnableToCreateSupportBundle {
                reason: format!("Failed to serialize system config: {}", e),
            })
        })
    }

    /// Get dataflow graph from local database
    async fn get_dataflow_graph(
        state: &ServerState,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<Vec<u8>, ManagerError> {
        // Use the shared helper function to extract the dataflow graph
        // This handles all error cases consistently with the API endpoint
        let dataflow = extract_pipeline_dataflow_graph(state, tenant_id, pipeline_name).await?;

        // Serialize the dataflow graph to bytes for storage
        serde_json::to_vec(&dataflow).map_err(|e| {
            ManagerError::from(ApiError::UnableToCreateSupportBundle {
                reason: format!("Failed to serialize dataflow graph: {}", e),
            })
        })
    }
}

/// The pipeline record as JSON, from an explicit list of fields. The
/// pattern names every field without `..`: a new database field breaks the
/// build here until someone decides if it is exported.
fn pipeline_record(pipeline: &ExtendedPipelineDescr) -> serde_json::Value {
    let ExtendedPipelineDescr {
        id,
        name,
        description,
        tags,
        created_at,
        version,
        platform_version,
        runtime_config,
        program_code,
        udf_rust,
        udf_toml,
        program_config,
        program_version,
        program_status,
        program_status_since,
        program_error,
        program_info,
        program_binary_source_checksum,
        program_binary_integrity_checksum,
        program_info_integrity_checksum,
        deployment_error,
        deployment_config,
        deployment_location,
        refresh_version,
        storage_status,
        storage_status_details,
        deployment_id,
        deployment_initial,
        bootstrap_policy,
        deployment_resources_status,
        deployment_resources_status_since,
        deployment_resources_status_details,
        deployment_resources_desired_status,
        deployment_resources_desired_status_since,
        deployment_runtime_status,
        deployment_runtime_status_details,
        deployment_runtime_status_since,
        deployment_runtime_desired_status,
        deployment_runtime_desired_status_since,
        staged_program,
        max_program_version,
    } = pipeline;
    serde_json::json!({
        "id": id,
        "name": name,
        "description": description,
        "tags": tags,
        "created_at": created_at,
        "version": version,
        "platform_version": platform_version,
        "runtime_config": runtime_config,
        "program_code": program_code,
        "udf_rust": udf_rust,
        "udf_toml": udf_toml,
        "program_config": program_config,
        "program_version": program_version,
        "program_status": program_status,
        "program_status_since": program_status_since,
        "program_error": program_error,
        "program_info": program_info,
        "program_binary_source_checksum": program_binary_source_checksum,
        "program_binary_integrity_checksum": program_binary_integrity_checksum,
        "program_info_integrity_checksum": program_info_integrity_checksum,
        "deployment_error": deployment_error,
        "deployment_config": deployment_config,
        "deployment_location": deployment_location,
        "refresh_version": refresh_version,
        "storage_status": storage_status,
        "storage_status_details": storage_status_details,
        "deployment_id": deployment_id,
        "deployment_initial": deployment_initial,
        "bootstrap_policy": bootstrap_policy,
        "deployment_resources_status": deployment_resources_status,
        "deployment_resources_status_since": deployment_resources_status_since,
        "deployment_resources_status_details": deployment_resources_status_details,
        "deployment_resources_desired_status": deployment_resources_desired_status,
        "deployment_resources_desired_status_since": deployment_resources_desired_status_since,
        "deployment_runtime_status": deployment_runtime_status,
        "deployment_runtime_status_details": deployment_runtime_status_details,
        "deployment_runtime_status_since": deployment_runtime_status_since,
        "deployment_runtime_desired_status": deployment_runtime_desired_status,
        "deployment_runtime_desired_status_since": deployment_runtime_desired_status_since,
        "staged_program": staged_program,
        "max_program_version": max_program_version,
    })
}

/// Removes connection credentials from the reason of a failed collection.
fn redact_failure_reason<T>(result: &mut BundleResult<T>) {
    if let Err(reason) = result {
        *reason = redact_connection_credentials(reason).into_owned();
    }
}

/// The diagnostic fields of the stored pipeline record. Every other field
/// is configuration or source and is exported as supplied.
const PIPELINE_RECORD_DIAGNOSTIC_FIELDS: [&str; 5] = [
    "deployment_error",
    "program_error",
    "deployment_resources_status_details",
    "deployment_runtime_status_details",
    "storage_status_details",
];

/// Why a stored item is left out of a bundle instead of exported unredacted.
fn undecodable(what: &str, error: impl std::fmt::Display) -> String {
    format!(
        "Omitted: the stored {what} could not be decoded for redaction ({error}). \
         A new collection holds it: request the bundle again without \
         `collect=false` (`--no-collect` in fda)"
    )
}

/// Redacts the diagnostic fields of the stored pipeline record, which is
/// gzip-compressed JSON, and returns it compressed again.
fn redact_pipeline_record(content: &[u8]) -> BundleResult<Vec<u8>> {
    let json = gz_decompress(content).map_err(|e| undecodable("pipeline configuration", e))?;
    let mut record: serde_json::Value = feldera_types::deep_json::from_slice(&json)
        .map_err(|e| undecodable("pipeline configuration", e))?;
    if let Some(fields) = record.as_object_mut() {
        for name in PIPELINE_RECORD_DIAGNOSTIC_FIELDS {
            if let Some(field) = fields.get_mut(name) {
                redact_connection_credentials_in_json(field);
            }
        }
    }
    let json = serde_json::to_vec_pretty(&record).map_err(|e| e.to_string())?;
    gz_compress(json)
}

/// Redacts every string of a stored JSON document.
fn redact_json_document(content: &[u8], what: &str) -> BundleResult<Vec<u8>> {
    let mut document: serde_json::Value =
        serde_json::from_slice(content).map_err(|e| undecodable(what, e))?;
    redact_connection_credentials_in_json(&mut document);
    serde_json::to_vec_pretty(&document).map_err(|e| e.to_string())
}

/// Entry in the collection schedule
#[derive(Debug, Clone)]
struct CollectionScheduleEntry {
    /// Pipeline ID
    pipeline_id: PipelineId,
    /// Tenant ID
    tenant_id: TenantId,
    /// Next collection time
    #[allow(dead_code)]
    next_collection: Instant,
}

/// Support data collector that manages collection scheduling and execution
pub struct SupportDataCollector {
    /// Database connection
    state: Arc<ServerState>,
    /// Collection frequency in minutes
    collection_frequency: u64,
    /// Number of collections to retain per pipeline
    retention_count: u64,
    /// Collection schedule ordered by next collection time
    schedule: BTreeMap<Instant, CollectionScheduleEntry>,
    /// HTTP client for making requests to pipelines
    http_client: Client,
    /// Shutdown signal receiver
    shutdown_rx: watch::Receiver<bool>,
}

enum PostCollectionAction {
    Reschedule,
    Remove,
}

impl SupportDataCollector {
    /// Create a new support data collector
    pub(crate) fn new(
        state: Arc<ServerState>,
        client: Client,
        collection_frequency: u64,
        retention_count: u64,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            state,
            collection_frequency,
            retention_count,
            schedule: BTreeMap::new(),
            http_client: client,
            shutdown_rx,
        }
    }

    /// Start the support data collection task
    pub async fn run(mut self) {
        info!(
            "Starting support data collector with frequency of {} seconds and retention of {} collections",
            self.collection_frequency, self.retention_count
        );

        let mut backoff_duration = Duration::from_secs(30);
        loop {
            if *self.shutdown_rx.borrow() {
                info!("Support data collector shutting down (signal)");
                break;
            }

            if let Err(e) = self.run_iteration().await {
                // The error can hold a stored deployment error, which can quote a record.
                error!("Support data collector iteration failed: {}", log_text(&*e));
                debug!(
                    "Support data collector iteration failed: {}",
                    debug_detail(&e.to_string())
                );
                // Sleep for a short time before retrying, but exit early on shutdown
                if self.sleep_or_shutdown(backoff_duration).await {
                    info!("Support data collector shutting down (post-error)");
                    break;
                }
                backoff_duration = min(Duration::from_secs(180), backoff_duration * 2);
            } else {
                backoff_duration = Duration::from_secs(30);
            }
        }
    }

    /// Run one iteration of the collection loop
    async fn run_iteration(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Find the next wakeup time
        let next_wakeup = self.schedule.keys().next().copied();

        if let Some(wakeup_time) = next_wakeup {
            let now = Instant::now();
            if wakeup_time > now {
                let sleep_duration = wakeup_time.duration_since(now);
                debug!("Sleeping for {:?} until next collection", sleep_duration);
                if self.sleep_or_shutdown(sleep_duration).await {
                    // Graceful shutdown requested
                    return Ok(());
                }
            }
        } else {
            // No scheduled collections, sleep for the collection frequency
            let sleep_duration = Duration::from_secs(self.collection_frequency);
            debug!(
                "No scheduled collections, sleeping for {:?}",
                sleep_duration
            );
            if self.sleep_or_shutdown(sleep_duration).await {
                // Graceful shutdown requested
                return Ok(());
            }
        }

        // Check for new pipelines and collect data for due pipelines
        self.check_for_new_pipelines().await?;
        self.collect_due_pipelines().await?;

        Ok(())
    }

    /// Sleep for the specified duration or return early if shutdown is requested.
    /// Returns true if shutdown was requested, false if the sleep completed.
    async fn sleep_or_shutdown(&mut self, duration: Duration) -> bool {
        if *self.shutdown_rx.borrow() {
            return true;
        }
        tokio::select! {
            _ = sleep(duration) => {
                false
            }
            _ = self.shutdown_rx.changed() => {
                true
            }
        }
    }

    /// Check for new pipelines and add them to the schedule
    async fn check_for_new_pipelines(
        &mut self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Get all running pipelines that aren't already scheduled
        let running_pipelines = self
            .state
            .db
            .list_pipelines_across_all_tenants_for_monitoring()
            .await?;

        for (tenant_id, pipeline) in running_pipelines {
            // Only collect data for pipelines that are actually running
            let combined_status = CombinedStatus::new(
                pipeline.deployment_resources_status,
                pipeline.deployment_runtime_status,
            );
            if combined_status == CombinedStatus::Running {
                let pipeline_id = pipeline.id;

                // Check if this pipeline is already scheduled
                // This is O(n) but (probably?) not a big deal.
                let is_scheduled = self
                    .schedule
                    .values()
                    .any(|entry| entry.pipeline_id == pipeline_id);

                if !is_scheduled {
                    let next_collection = Instant::now();
                    let entry = CollectionScheduleEntry {
                        pipeline_id,
                        tenant_id,
                        next_collection,
                    };

                    self.schedule.insert(next_collection, entry);
                    debug!(
                        pipeline_id = %pipeline_id,
                        pipeline = "N/A",
                        "Added support data collection to schedule"
                    );
                }
            }
        }

        Ok(())
    }

    /// Collect support data for pipelines that are due for collection
    async fn collect_due_pipelines(
        &mut self,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let now = Instant::now();
        let mut to_collect = Vec::new();

        // Find all pipelines that are due for collection
        while let Some((&wakeup_time, entry)) = self.schedule.first_key_value() {
            if wakeup_time <= now {
                to_collect.push(entry.clone());
                self.schedule.remove(&wakeup_time);
            } else {
                break;
            }
        }

        // Collect data for each due pipeline
        for entry in to_collect {
            match self.collect_pipeline_data(&entry).await {
                Ok(PostCollectionAction::Reschedule) => {
                    // Schedule next collection at `collection_frequency` seconds from now.
                    let next_collection =
                        Instant::now() + Duration::from_secs(self.collection_frequency);
                    let next_entry = CollectionScheduleEntry {
                        pipeline_id: entry.pipeline_id,
                        tenant_id: entry.tenant_id,
                        next_collection,
                    };
                    self.schedule.insert(next_collection, next_entry);
                }
                Err(e) => {
                    error!(
                        pipeline_id = %entry.pipeline_id,
                        pipeline = "N/A",
                        "Failed to collect support data: {}",
                        log_text(e.as_ref())
                    );

                    // Try again in a minute.
                    let backoff_duration = Duration::from_secs(60);
                    let next_collection = Instant::now() + backoff_duration;
                    let rescheduled_entry = CollectionScheduleEntry {
                        pipeline_id: entry.pipeline_id,
                        tenant_id: entry.tenant_id,
                        next_collection,
                    };
                    self.schedule.insert(next_collection, rescheduled_entry);
                }
                Ok(PostCollectionAction::Remove) => {}
            }
        }

        Ok(())
    }

    /// Collect support data for a specific pipeline
    async fn collect_pipeline_data(
        &self,
        entry: &CollectionScheduleEntry,
    ) -> Result<PostCollectionAction, Box<dyn std::error::Error + Send + Sync>> {
        let pipeline = match self
            .state
            .db
            .get_pipeline_by_id_for_monitoring(entry.tenant_id, entry.pipeline_id)
            .await
        {
            Ok(pipeline) => pipeline,
            Err(DBError::UnknownPipeline { .. }) => {
                debug!(
                    pipeline_id = %entry.pipeline_id,
                    pipeline = "N/A",
                    "Removing from support data collection schedule (pipeline deleted)"
                );
                return Ok(PostCollectionAction::Remove);
            }
            Err(e) => {
                error!(
                    pipeline_id = %entry.pipeline_id,
                    pipeline = "N/A",
                    "Failed to get pipeline: {}",
                    e.log_message()
                );
                return Err(e.into());
            }
        };

        // Only collect data for running pipelines
        let combined_status = CombinedStatus::new(
            pipeline.deployment_resources_status,
            pipeline.deployment_runtime_status,
        );
        if combined_status != CombinedStatus::Running {
            debug!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                "Removing from support data collection schedule (status change to: {:?})",
                combined_status
            );
            return Ok(PostCollectionAction::Remove);
        }

        // Collect support data
        let support_data = self
            .collect_support_data(entry.tenant_id, &pipeline)
            .await?;
        self.store_support_data(entry.pipeline_id, entry.tenant_id, &support_data)
            .await?;
        if let Err(err) = self.cleanup_old_collections(entry.pipeline_id).await {
            error!(
                pipeline_id = %pipeline.id,
                pipeline = %pipeline.name,
                "Failed to cleanup old support data collections: {}",
                log_text(err.as_ref())
            );
        }

        debug!(
            pipeline_id = %pipeline.id,
            pipeline = %pipeline.name,
            "Collected support data, reschedule"
        );

        Ok(PostCollectionAction::Reschedule)
    }

    /// Collect support data for a pipeline
    async fn collect_support_data(
        &self,
        tenant_id: TenantId,
        pipeline: &crate::db::types::pipeline::ExtendedPipelineDescrMonitoring,
    ) -> Result<SupportBundleData, Box<dyn std::error::Error + Send + Sync>> {
        let params = SupportBundleParameters::default();
        SupportBundleData::collect(
            &self.state,
            &self.http_client,
            tenant_id,
            pipeline.name.as_str(),
            &params,
        )
        .await
        .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)
    }

    /// Store support data in the database
    async fn store_support_data(
        &self,
        pipeline_id: PipelineId,
        tenant_id: TenantId,
        support_bundle: &SupportBundleData,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // Get a client from the pool and create a transaction
        let mut client = self.state.db.pool.get().await?;
        let txn = transaction::begin(&mut client).await?;

        store_support_data_collection(&txn, pipeline_id, tenant_id, support_bundle).await?;

        txn.commit().await?;
        Ok(())
    }

    /// Clean up old support data collections
    async fn cleanup_old_collections(
        &self,
        pipeline_id: PipelineId,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut client = self.state.db.pool.get().await?;
        let txn = transaction::begin(&mut client).await?;
        let r =
            cleanup_old_support_data_collections(&txn, pipeline_id, self.retention_count as i64)
                .await?;
        txn.commit().await?;
        if r != 0 {
            debug!(
                pipeline_id = %pipeline_id,
                pipeline = "N/A",
                "Cleaned up {} old support data collection(s)",
                r
            );
        }
        Ok(())
    }
}

/// The text of an error for a log at the `info` level and above: the log text
/// of a database or manager error, which leaves out stored values that can
/// hold pipeline data.
fn log_text(error: &(dyn std::error::Error + Send + Sync + 'static)) -> String {
    if let Some(error) = error.downcast_ref::<crate::db::error::DBError>() {
        error.log_message()
    } else if let Some(error) = error.downcast_ref::<crate::error::ManagerError>() {
        error.log_message()
    } else {
        error.to_string()
    }
}

#[cfg(test)]
mod log_text_test {
    use super::log_text;
    use crate::db::error::DBError;
    use crate::error::ManagerError;

    /// A boxed database or manager error gives its log text, which leaves out
    /// the stored value. Another error gives its own text.
    #[test]
    fn a_boxed_error_gives_its_log_text() {
        type Boxed = Box<dyn std::error::Error + Send + Sync>;
        let db = || DBError::InvalidJsonData {
            data: "{\"k\": \"record-2136\"".to_string(),
            error: "EOF".to_string(),
        };
        assert!(db().to_string().contains("record-2136"));
        let boxed: Boxed = Box::new(db());
        assert!(!log_text(boxed.as_ref()).contains("record-2136"));
        let boxed: Boxed = Box::new(ManagerError::from(db()));
        assert!(!log_text(boxed.as_ref()).contains("record-2136"));
        let boxed: Boxed = "plain".into();
        assert_eq!(log_text(boxed.as_ref()), "plain");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::TenantRecord;
    use crate::db::test::setup_pg;
    use crate::db::types::pipeline::PipelineDescr;
    use crate::db::types::program::{RustCompilationInfo, SqlCompilationInfo};
    use crate::db::types::version::Version;
    use feldera_types::runtime_status::{BootstrapConfig, RuntimeDesiredStatus, RuntimeStatus};
    use serde_json::json;
    use std::sync::Arc;

    use tokio::time::{Duration, sleep};
    use uuid::Uuid;

    #[test]
    fn serialization_roundtrip() {
        let original = SupportBundleData {
            version: SupportBundleData::current_version(),
            time: chrono::Utc::now(),
            legacy_dot_profile: Err(SKIPPED_BY_USER.to_string()),
            json_circuit_profile: Ok(vec![1, 2, 3]),
            heap_profile: Err("test error".to_string()),
            metrics: Ok(vec![4, 5, 6]),
            logs: Ok("test logs".to_string()),
            stats: Err("stats error".to_string()),
            pipeline_config: Ok(vec![7, 8, 9]),
            system_config: Ok(vec![10, 11, 12]),
            dataflow_graph: Ok(vec![13, 14, 15]),
            pipeline_events: Ok(vec![16, 17, 18]),
            lineage: Ok(b"null".to_vec()),
        };

        let serialized = rmp_serde::to_vec(&original).unwrap();
        let deserialized: SupportBundleData = rmp_serde::from_slice(&serialized).unwrap();
        assert_eq!(original, deserialized);
    }

    #[test]
    fn missing_collection_version_is_unproven() {
        #[derive(serde::Serialize)]
        struct WithoutVersion {
            time: DateTime<Utc>,
            logs: BundleResult<String>,
        }
        let data = WithoutVersion {
            time: Utc::now(),
            logs: Ok("postgres://u:unversioned-secret-2136@host/db".to_string()),
        };
        let stored = rmp_serde::to_vec_named(&data).unwrap();
        let legacy: SupportBundleData = rmp_serde::from_slice(&stored).unwrap();
        assert_eq!(legacy.version, 0);
        assert!(
            !legacy
                .redact_diagnostics()
                .logs
                .unwrap()
                .contains("unversioned-secret-2136")
        );
    }

    #[test]
    fn missing_fields_handling() {
        #[derive(Debug, serde::Serialize)]
        struct LossySupportBundleData {
            version: u32,
            time: DateTime<Utc>,
        }
        let missing_fields_bundle = LossySupportBundleData {
            version: 0,
            time: chrono::Utc::now(),
        };
        let serialized = rmp_serde::to_vec(&missing_fields_bundle).unwrap();
        let deserialized: SupportBundleData = rmp_serde::from_slice(&serialized).unwrap();

        assert_eq!(deserialized.version, 0);
        assert_eq!(
            deserialized.legacy_dot_profile,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.json_circuit_profile,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.heap_profile,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.metrics,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.logs,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.stats,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.pipeline_config,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.system_config,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.dataflow_graph,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.pipeline_events,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
        assert_eq!(
            deserialized.lineage,
            Err("Missing from data source (field was added in newer version)".to_string())
        );
    }

    /// A stored item that cannot be decoded is left out with a reason
    /// instead of being exported unredacted.
    #[test]
    fn undecodable_stored_diagnostics_are_omitted() {
        let mut data = SupportBundleData::test_data();
        data.pipeline_config = Ok(b"not json, not gzip".to_vec());
        data.pipeline_events = Ok(b"[".to_vec());
        data.stats = Ok(b"{".to_vec());
        let data = data.redact_diagnostics();
        for reason in [
            data.pipeline_config.unwrap_err(),
            data.pipeline_events.unwrap_err(),
            data.stats.unwrap_err(),
        ] {
            assert!(reason.starts_with("Omitted:"), "{reason}");
            assert!(reason.contains("without `collect=false`"), "{reason}");
        }
        // Items that are not diagnostics are untouched.
        assert_eq!(data.metrics, Ok(vec![7, 8, 9]));
    }

    /// Older managers serialized `SupportBundleData` without a `pipeline_events`
    /// field. Verify the version-5 Deserialize impl reads such payloads back,
    /// keeps every existing field intact, and reports the new field as missing.
    #[test]
    fn deserialize_v4_payload_marks_pipeline_events_missing() {
        #[derive(serde::Serialize)]
        struct V4Bundle {
            version: u32,
            time: DateTime<Utc>,
            circuit_profile: BundleResult<Vec<u8>>,
            json_circuit_profile: BundleResult<Vec<u8>>,
            heap_profile: BundleResult<Vec<u8>>,
            metrics: BundleResult<Vec<u8>>,
            logs: BundleResult<String>,
            stats: BundleResult<Vec<u8>>,
            pipeline_config: BundleResult<Vec<u8>>,
            system_config: BundleResult<Vec<u8>>,
            dataflow_graph: BundleResult<Vec<u8>>,
        }

        let when = chrono::Utc::now();
        let v4 = V4Bundle {
            version: 4,
            time: when,
            circuit_profile: Ok(vec![1, 2, 3]),
            json_circuit_profile: Ok(vec![4]),
            heap_profile: Err("nope".to_string()),
            metrics: Ok(vec![5]),
            logs: Ok("hi".to_string()),
            stats: Ok(vec![6]),
            pipeline_config: Ok(vec![7]),
            system_config: Ok(vec![8]),
            dataflow_graph: Ok(vec![9]),
        };

        let payload = rmp_serde::to_vec(&v4).unwrap();
        let parsed: SupportBundleData = rmp_serde::from_slice(&payload).unwrap();

        assert_eq!(parsed.version, 4);
        assert_eq!(parsed.time, when);
        assert_eq!(parsed.legacy_dot_profile, Ok(vec![1, 2, 3]));
        assert_eq!(parsed.heap_profile, Err("nope".to_string()));
        assert_eq!(parsed.logs, Ok("hi".to_string()));
        assert_eq!(
            parsed.pipeline_events,
            Err("Missing from data source (field was added in newer version)".to_string()),
            "v4 payload must surface pipeline_events as a missing-field error"
        );
    }

    /// Storage holds gzip-compressed JSON whatever shape the pipeline sent.
    #[test]
    fn stored_json_profile_normalizes_every_wire_shape() {
        use std::io::Write as _;
        let json = br#"{"worker_profiles":[]}"#.to_vec();

        // Compressed by the pipeline: stored byte for byte.
        let gz = gz_compress(json.clone()).unwrap();
        assert_eq!(
            stored_json_profile(gz.clone(), "application/json", "gzip").unwrap(),
            gz
        );

        // Plain JSON: compressed here.
        let stored = stored_json_profile(json.clone(), "application/json", "").unwrap();
        assert_eq!(gz_decompress(&stored).unwrap(), json);

        // Legacy zip holding `profile.json`: unpacked, then compressed.
        let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        archive
            .start_file("profile.json", zip::write::SimpleFileOptions::default())
            .unwrap();
        archive.write_all(&json).unwrap();
        let legacy = archive.finish().unwrap().into_inner();
        let stored = stored_json_profile(legacy, "application/zip", "identity").unwrap();
        assert_eq!(gz_decompress(&stored).unwrap(), json);

        // Unknown encodings are refused rather than stored as garbage.
        assert!(stored_json_profile(json, "application/json", "br").is_err());
    }

    #[test]
    fn decode_transport_encoding_undoes_gzip_only() {
        let payload = b"PK\x03\x04 pretend zip".to_vec();
        assert_eq!(
            decode_transport_encoding(payload.clone(), "").unwrap(),
            payload
        );
        assert_eq!(
            decode_transport_encoding(payload.clone(), "identity").unwrap(),
            payload
        );
        let gz = gz_compress(payload.clone()).unwrap();
        assert_eq!(
            decode_transport_encoding(gz.clone(), "GZIP").unwrap(),
            payload
        );
        assert_eq!(decode_transport_encoding(gz, "x-gzip").unwrap(), payload);
        assert!(decode_transport_encoding(payload, "br").is_err());
    }

    /// A log stream that never pauses still ends at the total cap.
    #[tokio::test(start_paused = true)]
    async fn drain_logs_stops_at_total_cap() {
        // 30 ms does not divide 500 ms, so no line lands on the deadline.
        let endless = Box::pin(futures_util::stream::unfold((), |()| async {
            sleep(Duration::from_millis(30)).await;
            Some((Ok::<_, String>(b"line\n"), ()))
        }));
        let logs = tokio::time::timeout(
            Duration::from_secs(5),
            drain_logs(
                endless,
                Duration::from_millis(200),
                Duration::from_millis(500),
            ),
        )
        .await
        .expect("drain_logs must stop at the total cap");
        assert_eq!(logs.matches("line\n").count(), 16);
    }

    /// A stream that always has data ready still ends once the cap has passed.
    #[tokio::test]
    async fn drain_logs_stops_when_data_is_always_ready() {
        let ready = futures_util::stream::iter(vec![Ok::<_, String>(b"line\n"); 1000]);
        let logs = drain_logs(ready, Duration::from_millis(200), Duration::ZERO).await;
        assert!(logs.is_empty(), "read {} bytes past the cap", logs.len());
    }

    /// A `follow=false` stream ends by itself, and the collector returns at once with all of it.
    #[tokio::test(start_paused = true)]
    async fn drain_logs_returns_when_the_stream_ends() {
        let finite = futures_util::stream::iter(vec![Ok::<_, String>(b"line\n"); 3]);
        let start = Instant::now();
        let logs = drain_logs(finite, Duration::from_secs(30), Duration::from_secs(60)).await;
        assert_eq!(logs, "line\nline\nline\n");
        assert_eq!(
            start.elapsed(),
            Duration::ZERO,
            "waited after the stream ended"
        );
    }

    /// A pipeline that sends its headers at once and then never finishes its
    /// body. The runner's limit stops at the headers, so without `within`
    /// this fetch never ends.
    #[actix_web::test]
    async fn within_stops_a_body_that_never_ends() {
        use crate::config::CommonConfig;
        use crate::runner::interaction::RunnerInteraction;
        use actix_web::{App, web};
        use futures_util::stream;

        crate::ensure_default_crypto_provider();
        let server = actix_test::start(|| {
            App::new().route(
                "/slow",
                web::get().to(|| async {
                    let first = stream::once(async {
                        Ok::<_, actix_web::Error>(web::Bytes::from_static(b"{"))
                    });
                    HttpResponse::Ok().streaming(first.chain(stream::pending()))
                }),
            )
        });
        let location = server.addr().to_string();
        let config = CommonConfig::test_config();
        let client = awc::Client::default();
        let limit = Duration::from_millis(500);
        let fetch = RunnerInteraction::forward_http_request_to_pipeline(
            &config,
            &client,
            "p",
            &location,
            Method::GET,
            "slow",
            "",
            Some(limit),
            None,
            None,
        );
        let result = timeout(Duration::from_secs(10), within(limit, "p", "slow", fetch))
            .await
            .expect("the limit did not stop the body");
        let error = result.unwrap_err().to_string();
        assert!(error.contains("GET /slow"), "{error}");
    }

    /// The bytes of a bundle file and how the ZIP writer stores them. A gzip
    /// member is inflated, so that tests compare uncompressed data.
    fn entry_data(content: ZipContent<'_>) -> (Vec<u8>, zip::CompressionMethod) {
        match content {
            ZipContent::Bytes(bytes, method) => (bytes.to_vec(), method),
            ZipContent::Gzip(member) => {
                use std::io::Read;
                let mut data = Vec::new();
                flate2::read::DeflateDecoder::new(member.deflate)
                    .read_to_end(&mut data)
                    .unwrap();
                (data, zip::CompressionMethod::Deflated)
            }
        }
    }

    /// Data collected before version 4 holds the JSON profile inside a zip;
    /// the bundle still carries it as `circuit_profile.json.gz`. A corrupt
    /// archive is reported properly.
    #[tokio::test]
    async fn push_to_zip_converts_legacy_json_profile() {
        use std::io::Write as _;
        let json = br#"{"worker_profiles":[]}"#;
        let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        archive
            .start_file("profile.json", zip::write::SimpleFileOptions::default())
            .unwrap();
        archive.write_all(json).unwrap();
        let legacy_zip = archive.finish().unwrap().into_inner();

        let params = SupportBundleParameters::default();
        let mut entries = Vec::new();
        let mut add = |name: &str, content: ZipContent<'_>| {
            let (content, method) = entry_data(content);
            entries.push((name.to_string(), content, method));
            Ok(())
        };

        let mut legacy = SupportBundleData::test_data();
        legacy.version = 3;
        legacy.json_circuit_profile = Ok(legacy_zip);
        let converted = legacy.push_to_zip(&mut add, &params).await.unwrap();

        let mut corrupt = SupportBundleData::test_data();
        corrupt.version = 3;
        corrupt.json_circuit_profile = Ok(b"not a zip".to_vec());
        let rejected = corrupt.push_to_zip(&mut add, &params).await.unwrap();

        assert!(
            converted
                .collected
                .iter()
                .any(|file| file == "circuit_profile.json.gz")
        );
        let (_, gz, method) = entries
            .iter()
            .find(|(name, _, _)| name == "circuit_profile.json.gz")
            .unwrap();
        assert_eq!(*method, zip::CompressionMethod::Stored);
        assert_eq!(gz_decompress(gz).unwrap(), json);

        let failure = rejected
            .failed
            .iter()
            .find(|failure| failure.file == "circuit_profile.json.gz")
            .unwrap();
        assert!(
            failure.reason.starts_with("Invalid ZIP"),
            "{}",
            failure.reason
        );
    }

    #[tokio::test]
    async fn push_to_zip_with_ignores() {
        let bundle_data = SupportBundleData {
            version: SupportBundleData::current_version(),
            time: chrono::Utc::now(),
            legacy_dot_profile: Err(SKIPPED_BY_USER.to_string()),
            json_circuit_profile: Ok(vec![
                31, 139, 8, 0, 0, 0, 0, 0, 0, 255, 171, 174, 5, 0, 67, 191, 166, 163, 2, 0, 0, 0,
            ]),
            heap_profile: Ok(vec![4, 5, 6]),
            metrics: Ok(vec![7, 8, 9]),
            logs: Ok("test logs".to_string()),
            stats: Ok(vec![10, 11, 12]),
            pipeline_config: Ok(vec![
                31, 139, 8, 0, 0, 0, 0, 0, 0, 255, 171, 174, 5, 0, 67, 191, 166, 163, 2, 0, 0, 0,
            ]),
            system_config: Ok(vec![16, 17, 18]),
            dataflow_graph: Ok(vec![19, 20, 21]),
            pipeline_events: Ok(vec![22, 23, 24]),
            lineage: Ok(b"null".to_vec()),
        };

        // Test with all parameters enabled
        let all_enabled = SupportBundleParameters::default();
        let mut zip_entries = Vec::new();

        let summary = bundle_data
            .push_to_zip(
                &mut |filename, content| {
                    let (content, method) = entry_data(content);
                    zip_entries.push((filename.to_string(), content, method));
                    Ok(())
                },
                &all_enabled,
            )
            .await
            .unwrap();

        assert_eq!(summary.collected.len(), 10);
        assert_eq!(summary.failed.len(), 0);
        assert_eq!(summary.skipped.len(), 0);
        assert_eq!(zip_entries.len(), 10);

        // The gzip-compressed JSON profile goes into the bundle as is,
        // stored rather than deflated.
        let json_entry = zip_entries
            .iter()
            .find(|(name, _, _)| name == "circuit_profile.json.gz")
            .expect("circuit_profile.json.gz in bundle");
        assert_eq!(
            &json_entry.1,
            bundle_data.json_circuit_profile.as_ref().unwrap()
        );
        assert_eq!(json_entry.2, zip::CompressionMethod::Stored);

        // Test with some parameters disabled
        let some_disabled = SupportBundleParameters {
            circuit_profile: false,
            heap_profile: true,
            metrics: false,
            logs: true,
            stats: false,
            pipeline_config: true,
            source_code: true,
            no_user_data: false,
            system_config: false,
            dataflow_graph: true,
            pipeline_events: false,
            collect: true,
            limit: None,
        };

        zip_entries.clear();

        let summary = bundle_data
            .push_to_zip(
                &mut |filename, content| {
                    let (content, method) = entry_data(content);
                    zip_entries.push((filename.to_string(), content, method));
                    Ok(())
                },
                &some_disabled,
            )
            .await
            .unwrap();

        // The lineage goes with the source code.
        assert_eq!(summary.collected.len(), 5);
        assert_eq!(summary.failed.len(), 0);
        assert_eq!(summary.skipped.len(), 5);
        assert_eq!(zip_entries.len(), 5);
    }

    #[tokio::test]
    async fn no_user_data_skips_the_log_request() {
        let params = SupportBundleParameters {
            logs: true,
            no_user_data: true,
            ..Default::default()
        };
        let logs =
            SupportBundleData::collect_logs(&params, async { panic!("Unexpected log request") })
                .await;
        assert_eq!(logs.unwrap_err(), SKIPPED_BY_USER);
    }

    #[test]
    fn no_user_data_filters_connector_diagnostics() {
        let errors = json!([
            {"timestamp": "2026-03-08T05:26:42Z", "index": 1, "tag": "csv", "fatal": false,
             "record": "row", "message": "invalid type: private value"},
            {"index": 2, "message": "Invalid fragment: row"},
            {"index": 3, "message": "Invalid bytes: [42]"},
            {"index": 4, "message": "disconnected"},
            {"index": 5, "record": "", "message": "empty input"},
            {"index": 6, "message": "Parse error (event #1): bad ... private row'"}
        ]);
        let transport = json!([
            {"timestamp": "2026-03-08T05:26:42Z", "index": 1, "tag": "csv", "fatal": false,
             "message": REMOVED_MESSAGE},
            {"index": 2, "message": REMOVED_MESSAGE},
            {"index": 3, "message": REMOVED_MESSAGE},
            errors[3], {"index": 5, "message": REMOVED_MESSAGE}, errors[5]
        ]);
        let mut all = transport.clone();
        all[3]["message"] = REMOVED_MESSAGE.into();
        all[5]["message"] = REMOVED_MESSAGE.into();
        let input = json!({
            "parse_errors": errors, "transport_errors": errors, "fatal_error": "Invalid bytes: [42]",
            "metrics": {"num_parse_errors": 123}, "health": {"description": "offline"}
        });
        let output = json!({
            "encode_errors": errors, "transport_errors": errors, "fatal_error": "offline",
            "health": {"status": "Unhealthy", "description": "Invalid fragment: row"}
        });
        let mut stats =
            json!({"inputs": [input, {}], "outputs": [output], "host_metrics": [{}, {}]});
        let (filtered, count) =
            remove_user_data_from_stats(&serde_json::to_vec(&stats).unwrap()).unwrap();
        stats["inputs"][0]["parse_errors"] = all.clone();
        stats["inputs"][0]["transport_errors"] = transport.clone();
        stats["outputs"][0]["encode_errors"] = all;
        stats["outputs"][0]["transport_errors"] = transport;
        stats["inputs"][0]["fatal_error"] = REMOVED_MESSAGE.into();
        stats["outputs"][0]["health"]["description"] = REMOVED_MESSAGE.into();
        assert_eq!(serde_json::from_slice::<Value>(&filtered).unwrap(), stats);
        assert_eq!(count, 22);
    }

    #[test]
    fn no_user_data_replaces_a_fatal_parse_error() {
        let mut connector = json!({"fatal_error": "Parse error (event #1): bad row\nInvalid fragment: 'private row'"});
        assert_eq!(replace_connector_messages(&mut connector).unwrap(), 1);
        assert_eq!(connector["fatal_error"], REMOVED_MESSAGE);
    }

    async fn export_stats_and_logs(
        data: &SupportBundleData,
        params: &SupportBundleParameters,
    ) -> (BTreeMap<String, Vec<u8>>, Value) {
        let mut files = BTreeMap::new();
        let summary = data
            .push_to_zip(
                &mut |name, content| {
                    if matches!(name, "stats.json" | "logs.txt") {
                        files.insert(name.to_owned(), entry_data(content).0);
                    }
                    Ok(())
                },
                params,
            )
            .await
            .unwrap();
        (files, serde_json::to_value(summary).unwrap())
    }

    #[tokio::test]
    async fn no_user_data_defaults_to_original_export() {
        let mut data = SupportBundleData::test_data();
        let stats =
            br#"{ "inputs":[{"parse_errors":[{"record":"row","message":"row"}]}], "outputs":[] }"#;
        data.stats = Ok(stats.to_vec());
        let params = serde_json::from_value(json!({})).unwrap();
        for params in [params, SupportBundleParameters::default()] {
            let (files, summary) = export_stats_and_logs(&data, &params).await;
            assert_eq!(files["stats.json"], stats);
            assert_eq!(files["logs.txt"], b"test logs");
            assert!(summary.get("no_user_data").is_none());
            assert!(summary.get("messages_replaced").is_none());
        }
    }

    #[tokio::test]
    async fn no_user_data_applies_to_stored_collection() {
        let mut data = SupportBundleData::test_data();
        data.stats = Ok(
            br#"{"inputs":[{"parse_errors":[{"message":"Invalid fragment: row"}]}],"outputs":[]}"#
                .to_vec(),
        );
        let stored = rmp_serde::to_vec(&data).unwrap();
        let restored = rmp_serde::from_slice(&stored).unwrap();
        let params = SupportBundleParameters {
            collect: false,
            no_user_data: true,
            ..Default::default()
        };
        let (files, summary) = export_stats_and_logs(&restored, &params).await;
        assert!(!files.contains_key("logs.txt"));
        assert!(
            summary["skipped"]
                .as_array()
                .unwrap()
                .contains(&json!("logs.txt"))
        );
        let stats: Value = serde_json::from_slice(&files["stats.json"]).unwrap();
        assert_eq!(
            stats["inputs"][0]["parse_errors"][0],
            json!({"message": REMOVED_MESSAGE})
        );
        assert_eq!(summary["no_user_data"], true);
        assert_eq!(summary["messages_replaced"], 1);
    }

    #[tokio::test]
    async fn no_user_data_omits_unreadable_stats() {
        let params = SupportBundleParameters {
            no_user_data: true,
            ..Default::default()
        };
        for invalid in [
            "not JSON",
            "[]",
            "{}",
            r#"{"inputs":[],"outputs":{}}"#,
            r#"{"inputs":[{"parse_errors":{}}],"outputs":[]}"#,
            r#"{"inputs":[{"parse_errors":[{"record":42,"message":"private"}]}],"outputs":[]}"#,
        ] {
            let mut data = SupportBundleData::test_data();
            data.stats = Ok(invalid.as_bytes().to_vec());
            let (files, summary) = export_stats_and_logs(&data, &params).await;
            assert!(!files.contains_key("stats.json"));
            let failures = summary["failed"].as_array().unwrap();
            let failure = failures.iter().find(|f| f["file"] == "stats.json").unwrap();
            assert!(
                failure["reason"]
                    .as_str()
                    .unwrap()
                    .starts_with("Cannot apply no_user_data.")
            );
            assert!(summary.get("messages_replaced").is_none());
        }
    }

    /// Without the source code, `pipeline_config.json` keeps the rest of the
    /// configuration, for the current and the version 0 data format, and for a
    /// collection that holds a copy of the dataflow graph. A configuration that
    /// is not a JSON object is left out.
    #[tokio::test]
    async fn push_to_zip_strips_source_code() {
        let code = "SOURCE_CODE";
        let config = json!({
            "name": "p",
            "runtime_config": { "workers": 4 },
            "program_code": code,
            "udf_rust": code,
            "udf_toml": code,
            "program_info": {
                "schema": { "inputs": [], "outputs": [] },
                "main_rust": code,
                "udf_stubs": code,
                "dataflow": { "calcite_plan": { "v": { "rels": [{ "condition": code }] } } },
                "circuit_ir": [code],
            },
            "program_error": {
                "sql_compilation": {
                    "exit_code": 1,
                    "messages": [{ "message": "m", "snippet": code }],
                },
                "rust_compilation": {
                    "exit_code": 1,
                    "stdout": code,
                    "stderr": code,
                    "messages": [{ "message": "m", "rendered": code }],
                },
                "system_error": null,
            },
        });
        let params = SupportBundleParameters {
            source_code: false,
            ..SupportBundleParameters::default()
        };
        let mut entries = Vec::new();
        let mut add = |name: &str, content: ZipContent<'_>| {
            entries.push((name.to_string(), entry_data(content).0));
            Ok(())
        };

        let mut data = SupportBundleData::test_data();
        data.pipeline_config = gz_compress(serde_json::to_vec(&config).unwrap());
        let summary = data.push_to_zip(&mut add, &params).await.unwrap();
        let mut version_0 = SupportBundleData::test_data();
        version_0.version = 0;
        version_0.pipeline_config = gz_compress(serde_json::to_vec(&config).unwrap());
        version_0.push_to_zip(&mut add, &params).await.unwrap();
        let mut not_object = SupportBundleData::test_data();
        not_object.pipeline_config = gz_compress(serde_json::to_vec(&json!([code])).unwrap());
        let rejected = not_object.push_to_zip(&mut add, &params).await.unwrap();

        assert!(
            entries
                .iter()
                .all(|(name, _)| name != "pipeline_config.json.gz")
        );
        let configs: Vec<_> = entries
            .iter()
            .filter(|(name, _)| name == "pipeline_config.json")
            .collect();
        assert_eq!(configs.len(), 2);
        for (_, config_bytes) in configs {
            let stripped: serde_json::Value = serde_json::from_slice(config_bytes).unwrap();
            assert!(!stripped.to_string().contains(code), "{stripped:#}");
            assert_eq!(stripped["runtime_config"], config["runtime_config"]);
            assert_eq!(
                stripped["program_info"]["schema"],
                config["program_info"]["schema"]
            );
            assert_eq!(
                stripped["program_error"]["rust_compilation"]["messages"][0]["message"],
                "m"
            );
        }
        assert!(
            summary
                .skipped
                .iter()
                .any(|entry| entry == "source code in pipeline_config.json")
        );
        assert!(
            rejected
                .failed
                .iter()
                .any(|failure| failure.file == "pipeline_config.json")
        );
    }

    /// A pipeline configuration whose circuit IR nests past the default JSON limit is
    /// stripped of its source code, and redacted, like any other.
    #[test]
    fn a_deeply_nested_circuit_ir_is_stripped_and_redacted() {
        let mut circuit_ir = json!("SOURCE_CODE");
        for _ in 0..200 {
            circuit_ir = json!([circuit_ir]);
        }
        let config = json!({ "name": "p", "program_info": { "circuit_ir": circuit_ir } });
        let config_bytes = serde_json::to_vec(&config).unwrap();

        let stripped = strip_source_code(&config_bytes).unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&stripped).unwrap(),
            json!({ "name": "p", "program_info": {} })
        );

        let redacted = redact_pipeline_record(&gz_compress(config_bytes).unwrap()).unwrap();
        let redacted: serde_json::Value =
            feldera_types::deep_json::from_slice(&gz_decompress(&redacted).unwrap()).unwrap();
        assert_eq!(redacted, config);
    }

    #[tokio::test]
    async fn support_bundle_collections_deleted_when_pipeline_deleted() {
        // Setup test database and server state
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db: Arc<crate::db::storage_postgres::StoragePostgres> = Arc::new(db);
        let state: Arc<ServerState> = Arc::new(ServerState::test_state(db.clone()).await);

        // Create a tenant and pipeline
        let tenant_record = TenantRecord::default();
        let tenant_id = tenant_record.id;
        let pipeline_id = PipelineId(Uuid::now_v7());

        // Create a pipeline
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", PipelineDescr::test_descr())
            .await
            .unwrap();

        // Set program status to success (required for deployment)
        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo::success(),
            &json!({
                "schema": {
                    "inputs": [],
                    "outputs": []
                },
                "input_connectors": {},
                "output_connectors": {},
            }),
        )
        .await
        .unwrap();
        db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_success(
            tenant_id,
            pipeline_id,
            Version(1),
            &RustCompilationInfo::default(),
            "test-checksum",
            "test-integrity-checksum",
            "test-info-integrity-checksum",
        )
        .await
        .unwrap();

        // Set deployment status to running
        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "test_pipeline",
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline_id,
            Version(1),
            Uuid::nil(),
            json!({
                "inputs": {}
            }),
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            "test-location",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Running,
        )
        .await
        .unwrap();
        db.remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            json!({}),
            RuntimeStatus::Running,
            json!(""),
            RuntimeDesiredStatus::Running,
            Some(json!({
                "checkpoints": []
            })),
        )
        .await
        .unwrap();

        // Create support data collector
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let http_client = awc::Client::default();
        let mut collector =
            SupportDataCollector::new(state.clone(), http_client, 1, 2, shutdown_rx);

        // Run one iteration to add pipeline to schedule
        collector.check_for_new_pipelines().await.unwrap();

        // Verify pipeline is scheduled
        assert_eq!(collector.schedule.len(), 1);
        let scheduled_pipeline_id = collector.schedule.values().next().unwrap().pipeline_id;
        assert_eq!(scheduled_pipeline_id, pipeline_id);

        // Store support bundle data directly
        collector
            .store_support_data(pipeline_id, tenant_id, &SupportBundleData::test_data())
            .await
            .unwrap();

        // Verify support bundle data was stored
        let mut client = db.pool.get().await.unwrap();
        let txn = transaction::begin(&mut client).await.unwrap();
        let bundles =
            crate::db::operations::pipeline::get_support_bundle_data(&txn, pipeline_id, 10)
                .await
                .unwrap();
        txn.commit().await.unwrap();
        assert_eq!(bundles.len(), 1);

        // Stop and clear the pipeline
        db.set_deployment_resources_desired_status_stopped(tenant_id, "test_pipeline")
            .await
            .unwrap();
        db.transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline_id,
            Version(1),
            None,
            None,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_stopped(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_storage_status_to_clearing_if_not_cleared(tenant_id, "test_pipeline")
            .await
            .unwrap();
        db.transit_storage_status_to_cleared(tenant_id, pipeline_id)
            .await
            .unwrap();
        db.delete_pipeline(tenant_id, "test_pipeline")
            .await
            .unwrap();

        // Verify support bundle data was deleted (due to CASCADE)
        let mut client = db.pool.get().await.unwrap();
        let txn = transaction::begin(&mut client).await.unwrap();
        let bundles =
            crate::db::operations::pipeline::get_support_bundle_data(&txn, pipeline_id, 10)
                .await
                .unwrap();
        txn.commit().await.unwrap();

        assert_eq!(bundles.len(), 0);
        let _ = shutdown_tx.send(true);
    }

    #[tokio::test]
    async fn support_bundles_garbage_collected_over_time() {
        // Setup test database and server state
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db = Arc::new(db);
        let state = Arc::new(ServerState::test_state(db.clone()).await);

        // Create a tenant and pipeline
        let tenant_record = TenantRecord::default();
        let tenant_id = tenant_record.id;
        let pipeline_id = PipelineId(Uuid::now_v7());

        // Create a pipeline
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", PipelineDescr::test_descr())
            .await
            .unwrap();

        // Set pipeline to running status
        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo::success(),
            &json!({
                "schema": {
                    "inputs": [],
                    "outputs": []
                },
                "input_connectors": {},
                "output_connectors": {},
            }),
        )
        .await
        .unwrap();
        db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_success(
            tenant_id,
            pipeline_id,
            Version(1),
            &RustCompilationInfo::default(),
            "checksum1",
            "checksum2",
            "checksum3",
        )
        .await
        .unwrap();

        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "test_pipeline",
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline_id,
            Version(1),
            Uuid::from_u128(1),
            json!({
                "inputs": {}
            }),
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            "test-location",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Running,
        )
        .await
        .unwrap();
        db.remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            json!({}),
            RuntimeStatus::Running,
            json!(""),
            RuntimeDesiredStatus::Running,
            Some(json!({
                "checkpoints": []
            })),
        )
        .await
        .unwrap();

        // Create support data collector
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let http_client = awc::Client::default();
        let retention_count = 3;
        let collector =
            SupportDataCollector::new(state.clone(), http_client, 1, retention_count, shutdown_rx);

        // Create 5 mock support bundle data entries
        for _i in 0..5 {
            // Store support bundle data directly
            collector
                .store_support_data(pipeline_id, tenant_id, &SupportBundleData::test_data())
                .await
                .unwrap();
            // Small delay to ensure different timestamps
            sleep(Duration::from_millis(10)).await;
        }

        // Verify we have 5 collections initially
        let mut client = db.pool.get().await.unwrap();
        let txn = transaction::begin(&mut client).await.unwrap();
        let bundles =
            crate::db::operations::pipeline::get_support_bundle_data(&txn, pipeline_id, 10)
                .await
                .unwrap();
        assert_eq!(bundles.len(), 5);
        txn.commit().await.unwrap();

        // Run cleanup to remove old collections
        collector
            .cleanup_old_collections(pipeline_id)
            .await
            .unwrap();

        // Verify only 3 collections remain (retention_count)
        let mut client = db.pool.get().await.unwrap();
        let txn = transaction::begin(&mut client).await.unwrap();
        let bundles = crate::db::operations::pipeline::get_support_bundle_data(
            &txn,
            pipeline_id,
            retention_count + 10,
        )
        .await
        .unwrap();
        assert_eq!(bundles.len(), retention_count as usize);
        txn.commit().await.unwrap();

        // Signal shutdown
        let _ = shutdown_tx.send(true);
    }

    #[tokio::test]
    async fn pipelines_added_removed_from_collection_as_started_stopped() {
        // Setup test database and server state
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db = Arc::new(db);
        let state = Arc::new(ServerState::test_state(db.clone()).await);

        // Create a tenant and pipeline
        let tenant_record = TenantRecord::default();
        let tenant_id = tenant_record.id;
        let pipeline_id = PipelineId(Uuid::now_v7());

        // Create a pipeline
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", PipelineDescr::test_descr())
            .await
            .unwrap();

        // Set pipeline to compiled status
        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo::success(),
            &json!({
                "schema": {
                    "inputs": [],
                    "outputs": []
                },
                "input_connectors": {},
                "output_connectors": {},
            }),
        )
        .await
        .unwrap();
        db.transit_program_status_to_compiling_rust(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();
        db.transit_program_status_to_success(
            tenant_id,
            pipeline_id,
            Version(1),
            &RustCompilationInfo::default(),
            "checksum1",
            "checksum2",
            "checksum3",
        )
        .await
        .unwrap();

        // Create support data collector
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let http_client = awc::Client::default();
        let mut collector =
            SupportDataCollector::new(state.clone(), http_client, 1, 2, shutdown_rx);

        // Initially pipeline is stopped, so it shouldn't be in schedule
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        // Start the pipeline
        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "test_pipeline",
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();

        // Still not collecting data for this pipelines
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        db.transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline_id,
            Version(1),
            Uuid::from_u128(456),
            json!({
                "inputs": {}
            }),
        )
        .await
        .unwrap();

        // Still not collecting data for this pipelines
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        db.transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            "test-location",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Running,
        )
        .await
        .unwrap();

        // Still not collecting data for this pipelines
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        db.remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            json!({}),
            RuntimeStatus::Running,
            json!(""),
            RuntimeDesiredStatus::Running,
            Some(json!({
                "checkpoints": []
            })),
        )
        .await
        .unwrap();

        // Check for new pipelines - should add the running pipeline
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 1);
        let scheduled_pipeline_id = collector.schedule.values().next().unwrap().pipeline_id;
        assert_eq!(scheduled_pipeline_id, pipeline_id);

        // Stop the pipeline
        db.set_deployment_resources_desired_status_stopped(tenant_id, "test_pipeline")
            .await
            .unwrap();

        db.transit_deployment_resources_status_to_stopping(
            tenant_id,
            pipeline_id,
            Version(1),
            None,
            None,
        )
        .await
        .unwrap();

        db.transit_deployment_resources_status_to_stopped(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();

        // Stopped...
        collector.collect_due_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        // Remains out of schedule...
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 0);

        // Start the pipeline again
        db.set_deployment_resources_desired_status_provisioned(
            tenant_id,
            "test_pipeline",
            RuntimeDesiredStatus::Running,
            BootstrapConfig::default(),
            false,
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioning(
            tenant_id,
            pipeline_id,
            Version(1),
            Uuid::from_u128(123),
            json!({
                "inputs": {}
            }),
        )
        .await
        .unwrap();
        db.transit_deployment_resources_status_to_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            "test-location",
            json!({}),
            RuntimeStatus::Initializing,
            json!(""),
            RuntimeDesiredStatus::Running,
        )
        .await
        .unwrap();
        db.remain_deployment_resources_status_provisioned(
            tenant_id,
            pipeline_id,
            Version(1),
            json!({}),
            RuntimeStatus::Running,
            json!(""),
            RuntimeDesiredStatus::Running,
            None,
        )
        .await
        .unwrap();

        // Check for new pipelines - should add the running pipeline again
        collector.check_for_new_pipelines().await.unwrap();
        assert_eq!(collector.schedule.len(), 1);
        let scheduled_pipeline_id = collector.schedule.values().next().unwrap().pipeline_id;
        assert_eq!(scheduled_pipeline_id, pipeline_id);

        // Signal shutdown
        let _ = shutdown_tx.send(true);
    }

    fn test_dataflow_value() -> serde_json::Value {
        json!({
          "calcite_plan": {
            "example_count": {
              "rels": [{
                  "id": 1,
                  "inputs": [
                    1
                  ],
                  "relOp": "LogicalAggregate",
                  "table": null,
                  "condition": null,
                  "joinType": null,
                  "exprs": null,
                  "fields": null,
                  "all": null,
                  "aggs": [
                    {
                      "agg": {
                        "kind": "COUNT",
                        "name": "COUNT",
                        "syntax": "FUNCTION_STAR"
                      },
                      "distinct": false,
                      "name": "num_rows",
                      "operands": [],
                      "type": {
                        "nullable": false,
                        "type": "BIGINT"
                      }
                    }
                  ],
                  "group": [],
                }
              ]
            }
          },
          "mir": {
            "s0": {
              "calcite": {
                "partial": 0
              },
              "table": null,
              "view": null,
              "inputs": [],
              "operation": "constant",
              "outputs": null,
              "persistent_id": "8b384059bdb44ad811ab341cc5e2a59697f39aac7b463cab027b185db8105e73",
              "positions": []
            }
          }
        }
        )
    }

    #[tokio::test]
    async fn test_get_dataflow_graph() {
        // Setup test database and server state
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db: Arc<crate::db::storage_postgres::StoragePostgres> = Arc::new(db);
        let state: Arc<ServerState> = Arc::new(ServerState::test_state(db.clone()).await);

        // Create a tenant and pipeline
        let tenant_record = TenantRecord::default();
        let tenant_id = tenant_record.id;
        let pipeline_id = PipelineId(Uuid::now_v7());
        let pipeline_name = "test_dataflow_pipeline";

        // Create a pipeline
        let mut descr = PipelineDescr::test_descr();
        descr.name = pipeline_name.to_string();
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", descr)
            .await
            .unwrap();

        // Test 1: Pipeline without program_info should return error
        let result = SupportBundleData::get_dataflow_graph(&state, tenant_id, pipeline_name).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("has not been compiled yet"));

        // Test 2: Set program status with program_info containing dataflow
        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();

        let program_info = json!({
            "schema": {
                "inputs": [],
                "outputs": []
            },
            "input_connectors": {},
            "output_connectors": {},
            "main_rust": "fn main() {}",
            "udf_stubs": "",
            "dataflow": test_dataflow_value()
        });

        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo::success(),
            &program_info,
        )
        .await
        .unwrap();

        // Test 3: Pipeline with dataflow should return success
        let result = SupportBundleData::get_dataflow_graph(&state, tenant_id, pipeline_name).await;
        assert!(result.is_ok());

        let dataflow_bytes = result.unwrap();
        let retrieved_dataflow: serde_json::Value =
            serde_json::from_slice(&dataflow_bytes).unwrap();
        assert_eq!(retrieved_dataflow, test_dataflow_value());

        // Test 4: Pipeline with program_info but no dataflow should return error
        let program_info_without_dataflow = json!({
            "schema": {
                "inputs": [],
                "outputs": []
            },
            "input_connectors": {},
            "output_connectors": {},
            "main_rust": "fn main() {}",
            "udf_stubs": ""
            // No dataflow field
        });

        // Create another pipeline
        let pipeline_id_2 = PipelineId(Uuid::now_v7());
        let pipeline_name_2 = "test_no_dataflow_pipeline";
        let mut descr2 = PipelineDescr::test_descr();
        descr2.name = pipeline_name_2.to_string();
        db.new_pipeline(tenant_id, pipeline_id_2.0, "v0", descr2)
            .await
            .unwrap();

        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id_2, Version(1))
            .await
            .unwrap();

        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id_2,
            Version(1),
            &SqlCompilationInfo::success(),
            &program_info_without_dataflow,
        )
        .await
        .unwrap();

        let result =
            SupportBundleData::get_dataflow_graph(&state, tenant_id, pipeline_name_2).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(err_msg.contains("Dataflow graph is missing from pipeline"));
    }

    /// A pipeline on a runtime from before the secret fix reports a
    /// deployment error with the resolved URI. Rows written by an older
    /// manager hold it as well. A new collection must not carry the password.
    #[actix_web::test]
    async fn collected_record_and_events_carry_no_url_password() {
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db: Arc<crate::db::storage_postgres::StoragePostgres> = Arc::new(db);
        let state: Arc<ServerState> = Arc::new(ServerState::test_state(db.clone()).await);
        let tenant_id = TenantRecord::default().id;
        let pipeline_id = PipelineId(Uuid::now_v7());
        let mut descr = PipelineDescr::test_descr();
        descr.name = "collect_redaction".to_string();
        descr.runtime_config = json!({"env": {"INLINE_PASSWORD": "inline-config-kept"}});
        descr.udf_rust = "pub fn udf_example() {}".to_string();
        descr.udf_toml = "[dependencies]".to_string();
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", descr)
            .await
            .unwrap();

        // Written as an older manager would: the stored error keeps the URI.
        let uri = "postgres://feldera:collect-secret-2136@db.internal:5432/app";
        let stored_error = json!({
            "message": format!("Failed to connect to {uri}"),
            "error_code": "InitializationError",
            "details": {"error": format!("Failed to connect to {uri}")}
        })
        .to_string();
        {
            let mut client = db.pool.get().await.unwrap();
            let txn = transaction::begin(&mut client).await.unwrap();
            crate::db::operations::pipeline_monitor::new_pipeline_monitor_event(
                &txn,
                tenant_id,
                pipeline_id,
                Uuid::now_v7(),
            )
            .await
            .unwrap();
            for (table, key) in [
                ("pipeline", "id"),
                ("pipeline_monitor_event", "pipeline_id"),
            ] {
                let updated = txn
                    .execute(
                        &format!("UPDATE {table} SET deployment_error = $1 WHERE {key} = $2"),
                        &[&stored_error, &pipeline_id.0],
                    )
                    .await
                    .unwrap();
                // Creating the pipeline may have recorded an event already.
                assert!(updated >= 1, "{table}");
            }
            txn.commit().await.unwrap();
        }

        let params = SupportBundleParameters {
            collect: true,
            limit: None,
            circuit_profile: false,
            heap_profile: false,
            metrics: false,
            logs: false,
            stats: false,
            pipeline_config: true,
            system_config: false,
            dataflow_graph: false,
            pipeline_events: true,
            source_code: true,
            no_user_data: false,
        };
        let bundle = SupportBundleData::collect(
            &state,
            &awc::Client::default(),
            tenant_id,
            "collect_redaction",
            &params,
        )
        .await
        .unwrap();

        let pipeline = db
            .get_pipeline(tenant_id, "collect_redaction")
            .await
            .unwrap();
        assert_eq!(
            pipeline_record(&pipeline),
            serde_json::to_value(&pipeline).unwrap()
        );
        let record = gz_decompress(&bundle.pipeline_config.unwrap()).unwrap();
        let record = std::str::from_utf8(&record).unwrap();
        assert!(!record.contains("collect-secret-2136"), "{record}");
        assert!(
            record.contains("postgres://feldera:[REDACTED]@db.internal:5432/app"),
            "{record}"
        );
        assert!(record.contains("CREATE TABLE test (col1 INT);"), "{record}");
        assert!(record.contains("inline-config-kept"), "{record}");
        assert!(record.contains("pub fn udf_example() {}"), "{record}");
        assert!(record.contains("[dependencies]"), "{record}");
        let events = bundle.pipeline_events.unwrap();
        let events = std::str::from_utf8(&events).unwrap();
        assert!(!events.contains("collect-secret-2136"), "{events}");
        assert!(
            events.contains("postgres://feldera:[REDACTED]@db.internal:5432/app"),
            "{events}"
        );
    }

    #[actix_web::test]
    async fn test_support_bundle_data_collect() {
        // Setup test database and server state
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db: Arc<crate::db::storage_postgres::StoragePostgres> = Arc::new(db);
        let state: Arc<ServerState> = Arc::new(ServerState::test_state(db.clone()).await);

        // Create a tenant and pipeline
        let tenant_record = TenantRecord::default();
        let tenant_id = tenant_record.id;
        let pipeline_id = PipelineId(Uuid::now_v7());
        let pipeline_name = "test_collect_pipeline";

        // Create a pipeline with program_info containing dataflow
        let mut descr = PipelineDescr::test_descr();
        descr.name = pipeline_name.to_string();
        db.new_pipeline(tenant_id, pipeline_id.0, "v0", descr)
            .await
            .unwrap();

        db.transit_program_status_to_compiling_sql(tenant_id, pipeline_id, Version(1))
            .await
            .unwrap();

        let program_info = json!({
            "schema": {
                "inputs": [],
                "outputs": []
            },
            "input_connectors": {},
            "output_connectors": {},
            "main_rust": "fn main() {}",
            "udf_stubs": "",
            "dataflow": test_dataflow_value()
        });

        db.transit_program_status_to_sql_compiled(
            tenant_id,
            pipeline_id,
            Version(1),
            &SqlCompilationInfo::success(),
            &program_info,
        )
        .await
        .unwrap();

        let http_client = awc::Client::default();

        // Test 1: Collect with default parameters (all enabled including dataflow_graph)
        let params_all = SupportBundleParameters::default();
        let bundle =
            SupportBundleData::collect(&state, &http_client, tenant_id, pipeline_name, &params_all)
                .await
                .unwrap();

        // Pipeline config and system config should succeed
        assert!(bundle.pipeline_config.is_ok());
        assert!(bundle.system_config.is_ok());

        // The pipeline config has no copy of the dataflow graph
        let config = gz_decompress(bundle.pipeline_config.as_ref().unwrap()).unwrap();
        let config: serde_json::Value = serde_json::from_slice(&config).unwrap();
        assert!(
            config["program_info"].get("dataflow").is_none(),
            "{config:#}"
        );
        assert_eq!(config["program_info"]["main_rust"], "fn main() {}");

        // Dataflow graph should succeed with default params
        assert!(bundle.dataflow_graph.is_ok());
        let dataflow_bytes = bundle.dataflow_graph.unwrap();
        let retrieved_dataflow: serde_json::Value =
            serde_json::from_slice(&dataflow_bytes).unwrap();
        assert_eq!(retrieved_dataflow, test_dataflow_value());

        // Test 2: Collect with dataflow_graph disabled
        let params_no_dataflow = SupportBundleParameters {
            dataflow_graph: false,
            ..SupportBundleParameters::default()
        };
        let bundle = SupportBundleData::collect(
            &state,
            &http_client,
            tenant_id,
            pipeline_name,
            &params_no_dataflow,
        )
        .await
        .unwrap();

        // Pipeline config and system config should still succeed
        assert!(bundle.pipeline_config.is_ok());
        assert!(bundle.system_config.is_ok());

        // Dataflow graph should be skipped
        assert!(bundle.dataflow_graph.is_err());
        assert_eq!(
            bundle.dataflow_graph.unwrap_err(),
            SKIPPED_BY_USER.to_string()
        );

        // Test 3: Collect with custom parameters (only pipeline_config and dataflow_graph enabled)
        let params_custom = SupportBundleParameters {
            collect: true,
            limit: None,
            circuit_profile: false,
            heap_profile: false,
            metrics: false,
            logs: false,
            stats: false,
            pipeline_config: true,
            source_code: true,
            no_user_data: false,
            system_config: false,
            dataflow_graph: true,
            pipeline_events: false,
        };

        let bundle = SupportBundleData::collect(
            &state,
            &http_client,
            tenant_id,
            pipeline_name,
            &params_custom,
        )
        .await
        .unwrap();

        // Only pipeline_config, dataflow_graph and the lineage should have actual
        // data. The lineage goes with the source code. The test dataflow graph has
        // no lineage.
        assert!(bundle.pipeline_config.is_ok());
        assert!(bundle.dataflow_graph.is_ok());
        assert_eq!(bundle.lineage, Ok(b"null".to_vec()));

        // All others should be skipped
        assert_eq!(
            bundle.legacy_dot_profile.unwrap_err(),
            SKIPPED_BY_USER.to_string()
        );
        assert_eq!(
            bundle.heap_profile.unwrap_err(),
            SKIPPED_BY_USER.to_string()
        );
        assert_eq!(bundle.metrics.unwrap_err(), SKIPPED_BY_USER.to_string());
        assert_eq!(bundle.logs.unwrap_err(), SKIPPED_BY_USER.to_string());
        assert_eq!(bundle.stats.unwrap_err(), SKIPPED_BY_USER.to_string());
        assert_eq!(
            bundle.system_config.unwrap_err(),
            SKIPPED_BY_USER.to_string()
        );

        // Test 4: Without the source code, the bundle has no lineage.
        let params_no_source_code = SupportBundleParameters {
            source_code: false,
            ..params_custom
        };
        let bundle = SupportBundleData::collect(
            &state,
            &http_client,
            tenant_id,
            pipeline_name,
            &params_no_source_code,
        )
        .await
        .unwrap();
        assert!(bundle.pipeline_config.is_ok());
        assert_eq!(bundle.lineage.unwrap_err(), SKIPPED_BY_USER.to_string());
    }

    /// The bundle has the lineage only when it has the source code, also in the
    /// background collections. A `lineage` parameter from an older client has no
    /// effect.
    #[test]
    fn support_bundle_parameters_lineage() {
        use actix_web::web::Query;
        assert!(SupportBundleParameters::default().includes_source_code());
        let query = |text: &str| Query::<SupportBundleParameters>::from_query(text).unwrap();
        assert!(query("").includes_source_code());
        assert!(query("lineage=false").includes_source_code());
        assert!(!query("source_code=false").includes_source_code());
        assert!(!query("pipeline_config=false").includes_source_code());
        assert!(!query("source_code=false&lineage=true").includes_source_code());
    }

    /// The lineage entry for each state of the collected lineage and of the
    /// source code parameters. Bundle data of version 6 or older has no lineage.
    #[tokio::test]
    async fn push_to_zip_lineage() {
        const MISSING: &str = "Missing from data source (field was added in newer version)";
        let lineage =
            br#"{"version":[1,0],"kinds":["D:I"],"relations":[],"columns":[],"rows":[]}"#.to_vec();
        /// (collected lineage, `pipeline_config` and `source_code` parameters,
        /// summary list, failure reason)
        type Case = (
            BundleResult<Vec<u8>>,
            (bool, bool),
            &'static str,
            Option<&'static str>,
        );
        let cases: [Case; 6] = [
            (Ok(lineage.clone()), (true, true), "collected", None),
            (Ok(lineage.clone()), (true, false), "skipped", None),
            (Ok(lineage.clone()), (false, true), "skipped", None),
            (
                Err(MISSING.to_string()),
                (true, true),
                "failed",
                Some(MISSING),
            ),
            (Err(SKIPPED_BY_USER.to_string()), (true, true), "none", None),
            (
                Err(SKIPPED_BY_USER.to_string()),
                (true, false),
                "skipped",
                None,
            ),
        ];
        for (collected, (pipeline_config, source_code), list, reason) in cases {
            let case = format!(
                "{collected:?}, pipeline_config={pipeline_config}, source_code={source_code}"
            );
            let mut data = SupportBundleData::test_data();
            data.lineage = collected.clone();
            let params = SupportBundleParameters {
                pipeline_config,
                source_code,
                ..SupportBundleParameters::default()
            };
            let mut entries = Vec::new();
            let summary = data
                .push_to_zip(
                    &mut |filename, content| {
                        entries.push((filename.to_string(), entry_data(content)));
                        Ok(())
                    },
                    &params,
                )
                .await
                .unwrap();
            let entry = entries.iter().find(|(name, _)| name == "lineage.json");
            let failure = summary.failed.iter().find(|f| f.file == "lineage.json");
            let lists = (
                summary.collected.contains(&"lineage.json".to_string()),
                failure.is_some(),
                summary.skipped.contains(&"lineage.json".to_string()),
            );
            let expected = match list {
                "collected" => (true, false, false),
                "failed" => (false, true, false),
                "skipped" => (false, false, true),
                _ => (false, false, false),
            };
            assert_eq!(lists, expected, "{case}");
            assert_eq!(failure.map(|f| f.reason.as_str()), reason, "{case}");
            match (list, entry) {
                ("collected", Some((_, (content, method)))) => {
                    assert_eq!(content, &lineage, "{case}");
                    assert_eq!(*method, zip::CompressionMethod::Deflated, "{case}");
                }
                ("collected", None) => panic!("{case}: no lineage.json"),
                (_, Some(_)) => panic!("{case}: lineage.json in the bundle"),
                (_, None) => {}
            }
        }
    }

    /// `collect` with the source code reads the lineage of each kind of stored
    /// program information.
    #[actix_web::test]
    async fn collect_lineage() {
        crate::ensure_default_crypto_provider();
        let (db, _temp_dir) = setup_pg().await;
        let db: Arc<crate::db::storage_postgres::StoragePostgres> = Arc::new(db);
        let state: Arc<ServerState> = Arc::new(ServerState::test_state(db.clone()).await);
        let tenant_id = TenantRecord::default().id;
        // A field that this version does not know is kept: the lineage is not parsed.
        let lineage = json!({
            "version": [1, 1],
            "kinds": ["D:I"],
            "relations": [{"name": "t", "kind": "table", "columns": ["id"]}],
            "columns": [[[]]],
            "rows": [[]],
            "connectors": [[{"name": "c", "transport": "datagen", "external": false}]],
            "a_newer_field": [1, {"x": 2}]
        });
        let mut dataflow = test_dataflow_value();
        dataflow["lineage"] = lineage.clone();
        /// (pipeline, program_info, lineage or a part of the error)
        type Case = (&'static str, Option<String>, Result<Vec<u8>, &'static str>);
        // The manager stores no lineage that it cannot read, but the bundle serves what is
        // stored, for example from a program that an older version compiled.
        let unreadable = json!({"version": [2, 0], "relations": 5});
        let mut unreadable_dataflow = test_dataflow_value();
        unreadable_dataflow["lineage"] = unreadable.clone();
        let cases: [Case; 6] = [
            (
                "with_lineage",
                Some(json!({ "dataflow": dataflow }).to_string()),
                Ok(serde_json::to_vec(&lineage).unwrap()),
            ),
            (
                "unreadable_lineage",
                Some(json!({ "dataflow": unreadable_dataflow }).to_string()),
                Ok(serde_json::to_vec(&unreadable).unwrap()),
            ),
            (
                "without_lineage",
                Some(json!({ "dataflow": test_dataflow_value() }).to_string()),
                Ok(b"null".to_vec()),
            ),
            (
                "without_dataflow",
                Some(json!({ "main_rust": "" }).to_string()),
                Err("Dataflow graph is missing from pipeline"),
            ),
            ("not_compiled", None, Err("has not been compiled yet")),
            (
                "malformed",
                Some(r#"{"dataflow": {"lineage": [}"#.to_string()),
                Err("Invalid program info"),
            ),
        ];
        let params = SupportBundleParameters {
            collect: true,
            limit: Some(1),
            circuit_profile: false,
            heap_profile: false,
            metrics: false,
            logs: false,
            stats: false,
            pipeline_config: true,
            source_code: true,
            system_config: false,
            dataflow_graph: false,
            pipeline_events: false,
            no_user_data: false,
        };
        let http_client = awc::Client::default();
        for (name, program_info, expected) in cases {
            let mut descr = PipelineDescr::test_descr();
            descr.name = name.to_string();
            db.new_pipeline(tenant_id, Uuid::now_v7(), "v0", descr)
                .await
                .unwrap();
            db.pool
                .get()
                .await
                .unwrap()
                .execute(
                    "UPDATE pipeline SET program_info = $1 WHERE name = $2",
                    &[&program_info, &name],
                )
                .await
                .unwrap();
            let bundle = SupportBundleData::collect(&state, &http_client, tenant_id, name, &params)
                .await
                .unwrap();
            match expected {
                Ok(content) => assert_eq!(bundle.lineage, Ok(content), "{name}"),
                Err(message) => {
                    let error = bundle.lineage.unwrap_err();
                    assert!(error.contains(message), "{name}: {error}");
                }
            }
        }
    }
}
