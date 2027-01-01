use crate::api::error::ApiError;
use crate::config::CommonConfig;
use crate::db::storage::Storage;
use crate::db::storage_postgres::StoragePostgres;
use crate::db::types::pipeline::ExtendedPipelineDescrMonitoring;
use crate::db::types::tenant::TenantId;
use crate::error::ManagerError;
use crate::runner::error::{RunnerError, without_query};
use crate::runner::pipeline_logs::FollowMode;
use actix_web::http::StatusCode;
use actix_web::http::header::{self, HeaderMap, HeaderValue};
use actix_web::{HttpRequest, HttpResponse, HttpResponseBuilder, http::Method, web::Payload};
use actix_ws::{CloseCode, CloseReason};
use awc::error::{ConnectError, PayloadError, SendRequestError};
use awc::{ClientRequest, ClientResponse};
use crossbeam::sync::ShardedLock;
use feldera_types::error::ErrorResponse;
use feldera_types::query::{MAX_WS_FRAME_SIZE, WS_SUBPROTOCOL};
use futures_util::stream::LocalBoxStream;
use futures_util::{Stream, StreamExt, stream};
use std::cell::Cell;
use std::fmt::Display;
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::time::{Instant, sleep_until};
use tracing::{error, info, warn};

use crate::db::listen_table::PIPELINE_NOTIFY_CHANNEL_CAPACITY;
use crate::db::types::resources_status::ResourcesStatus;
use actix_http::encoding::Decoder;
use feldera_types::runtime_status::RuntimeStatus;

/// Max non-streaming HTTP response body size returned by the pipeline, counted
/// as transferred bytes. The awc default is 2MiB.
const RESPONSE_SIZE_LIMIT: usize = 50 * 1024 * 1024;

/// Pick the subprotocol to echo back on a WebSocket handshake.
///
/// Returns `None` when the client offered none (non-browser clients such as
/// `fda` authenticate via headers and offer no subprotocol, so nothing is
/// echoed). Otherwise prefers the [`WS_SUBPROTOCOL`] sentinel and falls back to
/// the first offered protocol, so an older console that offers only the
/// `feldera-bearer.*`/`feldera-tenant.*` auth subprotocols still gets an echo.
///
/// Subprotocol tokens are matched case-sensitively (RFC 6455): the console and
/// manager share the [`WS_SUBPROTOCOL`] constant verbatim, so no normalization
/// is needed, and the bearer/tenant tokens are case-sensitive base64url anyway.
fn select_ws_subprotocol(request: &HttpRequest) -> Option<String> {
    let offered: Vec<&str> = request
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)?
        .to_str()
        .ok()?
        .split(',')
        .map(str::trim)
        .filter(|protocol| !protocol.is_empty())
        .collect();
    if offered.contains(&WS_SUBPROTOCOL) {
        return Some(WS_SUBPROTOCOL.to_string());
    }
    offered.first().map(|protocol| protocol.to_string())
}

/// Echo one of the client's offered subprotocols onto a WebSocket handshake
/// response (see [`select_ws_subprotocol`] for the choice).
fn echo_ws_subprotocol(response: &mut HttpResponse, request: &HttpRequest) {
    let Some(selected) = select_ws_subprotocol(request) else {
        return;
    };
    match HeaderValue::from_str(&selected) {
        // `actix_ws::handle` never sets `Sec-WebSocket-Protocol`, so insert
        // (replace) rather than append: there is no prior value.
        Ok(value) => {
            response
                .headers_mut()
                .insert(header::SEC_WEBSOCKET_PROTOCOL, value);
        }
        // Unreachable in practice: a subprotocol token is ASCII-visible and was
        // already parsed once by actix on the way in. Warn (and skip the echo)
        // so a broken invariant is discoverable rather than a silent 1006.
        Err(e) => warn!("failed to echo websocket subprotocol {selected:?}: {e}"),
    }
}

pub(crate) struct CachedPipelineDescr {
    pipeline: ExtendedPipelineDescrMonitoring,
    instantiated: Instant,
}

impl CachedPipelineDescr {
    const CACHE_TTL: Duration = Duration::from_secs(5);
}

impl ExtendedPipelineDescrMonitoring {
    /// Return the deployment location only if the pipeline is in the correct
    /// status to be interacted with (i.e., running or paused).
    pub(crate) fn deployment_location_based_on_status(&self) -> Result<String, ManagerError> {
        // Interaction with the pipeline is only useful to be attempted if the pipeline has its
        // resources provisioned, and the latest runtime status check did not return indicate even
        // the runner can't interact with it.
        if self.deployment_resources_status == ResourcesStatus::Provisioned {
            if self.deployment_runtime_status == Some(RuntimeStatus::Unavailable) {
                return Err(ManagerError::from(RunnerError::PipelineUnavailable {
                    pipeline_name: self.name.clone(),
                }));
            }
        } else {
            return Err(ManagerError::from(
                RunnerError::PipelineInteractionNotDeployed {
                    pipeline_name: self.name.clone(),
                    status: self.deployment_resources_status,
                    desired_status: self.deployment_resources_desired_status,
                },
            ));
        }

        Ok(match &self.deployment_location {
            None => Err(RunnerError::PipelineMissingDeploymentLocation {
                pipeline_name: self.name.clone(),
            })?,
            Some(location) => location.clone(),
        })
    }
}

impl From<ExtendedPipelineDescrMonitoring> for CachedPipelineDescr {
    fn from(pipeline: ExtendedPipelineDescrMonitoring) -> Self {
        Self {
            pipeline,
            instantiated: Instant::now(),
        }
    }
}

/// Formats the error message displayed when a request to a pipeline timed out.
pub fn format_timeout_error_message<T: Display>(timeout: Duration, error: T) -> String {
    format!(
        "timeout ({}s) was reached: this means the pipeline took too long to respond -- \
         this can simply be because the request was too difficult to process in time, \
         or other reasons (e.g., deadlock): the pipeline logs might contain \
         additional information (original send request error: {error})",
        timeout.as_secs()
    )
}

/// Formats the error message displayed when a request to a pipeline made no progress.
pub fn format_idle_timeout_error_message(idle: Duration) -> String {
    format!(
        "for {}s, the pipeline took no data of the request and did not respond -- \
         the pipeline can have applied part or all of the request. This can be because \
         input to the pipeline is on hold after the pipeline accepted part of the request, \
         because the client stopped sending data, or other reasons (e.g., deadlock): the \
         pipeline logs might contain additional information",
        idle.as_secs()
    )
}

/// Format the error message displayed when a request to the runner timed out.
pub fn format_runner_timeout_error_message<T: Display>(timeout: Duration, error: T) -> String {
    format!(
        "timeout ({}s) was reached: this means the runner took too long to respond -- \
         the runner logs might contain additional information (original send request error: {error})",
        timeout.as_secs()
    )
}

/// Formats the error message displayed when a request to a pipeline experiences
/// a disconnection at the HTTP connector level.
///
/// The original error message is:
///   "Failed to connect to host: Internal error: connector has been disconnected"
///
/// ... which is replaced because it does not explain well the cause and the term
/// "connector" refers to the `awc` HTTP connector, not a Feldera connector, which
/// is confusing.
pub fn format_disconnected_error_message<T: Display>(_error: T) -> String {
    "the pipeline disconnected while it was processing this HTTP request. This could be because \
    the pipeline either (a) encountered a fatal error or panic, (b) was stopped, or (c) \
    experienced network issues -- retrying might help in the last case. Alternatively, \
    check the pipeline logs."
        .to_string()
}

/// Converts an error from sending a request to a pipeline into a [`RunnerError`].
///
/// A failure to open the connection gets its own error code, because then the
/// request was not sent and the client can safely retry it.
fn pipeline_send_error(
    pipeline_name: &str,
    request_str: &str,
    timeout: Duration,
    e: SendRequestError,
) -> RunnerError {
    let pipeline_name = pipeline_name.to_string();
    let request = request_str.to_string();
    match e {
        SendRequestError::Timeout => RunnerError::PipelineInteractionUnreachable {
            pipeline_name,
            request,
            error: format_timeout_error_message(timeout, e),
        },
        SendRequestError::Connect(ConnectError::Disconnected) => {
            RunnerError::PipelineInteractionUnreachable {
                pipeline_name,
                request,
                error: format_disconnected_error_message(e),
            }
        }
        SendRequestError::Connect(_) => RunnerError::PipelineInteractionConnectFailed {
            pipeline_name,
            request,
            error: format!("{e}"),
        },
        _ => RunnerError::PipelineInteractionUnreachable {
            pipeline_name,
            request,
            error: format!("{e}"),
        },
    }
}

/// Helper for the API server endpoints to interact through HTTP with a pipeline or a pipeline runner.
pub struct RunnerInteraction {
    common_config: CommonConfig,
    db: Arc<StoragePostgres>,
    endpoint_cache: Arc<ShardedLock<HashMap<(TenantId, String), CachedPipelineDescr>>>,
}

impl RunnerInteraction {
    /// Default timeout for an HTTP request to a pipeline.
    pub const PIPELINE_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

    /// Default timeout for an HTTP request to a pipeline runner.
    pub const RUNNER_HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

    /// Creates the interaction interface.
    /// The database is used to retrieve pipelines.
    pub fn new(common_config: CommonConfig, db: Arc<StoragePostgres>) -> Self {
        let endpoint_cache = Arc::new(ShardedLock::new(HashMap::new()));
        {
            let (tx, mut rx) = tokio::sync::mpsc::channel(PIPELINE_NOTIFY_CHANNEL_CAPACITY);
            tokio::spawn(crate::db::listen_table::listen_table(db.clone(), tx));
            let endpoint_cache = endpoint_cache.clone();
            tokio::spawn(async move {
                while rx.recv().await.is_some() {
                    let mut cache = endpoint_cache.write().unwrap();
                    cache.clear();
                }
            });
        }

        Self {
            common_config,
            db,
            endpoint_cache,
        }
    }

    /// Checks that the pipeline (1) exists and retrieves it, (2) is either running or paused,
    /// and (3) has a deployment location. Returns the retrieved deployment location.
    async fn check_pipeline(
        &self,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<(String, bool), ManagerError> {
        let cache = self.endpoint_cache.read().unwrap();
        let entry = cache
            .get(&(tenant_id, pipeline_name.to_string()))
            .filter(|entry| entry.instantiated.elapsed() <= CachedPipelineDescr::CACHE_TTL);
        match entry {
            Some(entry) => {
                let location = entry.pipeline.deployment_location_based_on_status()?;
                Ok((location, true))
            }
            None => {
                drop(cache);
                let pipeline = self
                    .db
                    .get_pipeline_for_monitoring(tenant_id, pipeline_name)
                    .await?;
                let cached_descriptor: CachedPipelineDescr = pipeline.into();
                let deployment_location = cached_descriptor
                    .pipeline
                    .deployment_location_based_on_status();
                let mut cache = self.endpoint_cache.write().unwrap();
                cache.insert((tenant_id, pipeline_name.to_string()), cached_descriptor);
                let location = deployment_location?;
                Ok((location, false))
            }
        }
    }

    /// Makes a new HTTP request without body to the pipeline.
    /// The response is fully composed before returning including headers, with
    /// the body and its `Content-Encoding` as the pipeline sent them.
    ///
    /// This method is static as it is directly provided the pipeline
    /// identifier and location. It thus does not need to retrieve it
    /// from the database.
    #[allow(clippy::too_many_arguments)]
    pub async fn forward_http_request_to_pipeline(
        common_config: &CommonConfig,
        client: &awc::Client,
        pipeline_name: &str,
        location: &str,
        method: Method,
        endpoint: &str,
        query_string: &str,
        timeout: Option<Duration>,
        body_size_limit: Option<usize>,
        accept_encoding: Option<&str>,
    ) -> Result<HttpResponse, ManagerError> {
        // Perform request to the pipeline
        let url = common_config.pipeline_url(location, endpoint, query_string);
        let timeout = timeout.unwrap_or(Self::PIPELINE_HTTP_REQUEST_TIMEOUT);
        // `.no_decompress()` also suppresses awc's own `Accept-Encoding` header.
        let mut request = client
            .request(method, &url)
            .timeout(timeout)
            .force_close()
            .no_decompress();
        if let Some(accept_encoding) = accept_encoding {
            request = request.insert_header((header::ACCEPT_ENCODING, accept_encoding));
        }
        let request_str = Self::format_request(&request);

        let mut original_response = request
            .send()
            .await
            .map_err(|e| pipeline_send_error(pipeline_name, &request_str, timeout, e))?;
        let status = original_response.status();

        if !status.is_success() {
            info!(
                pipeline = pipeline_name,
                pipeline_id = "N/A",
                "HTTP request to pipeline returned status code {status}. Failed request: {}",
                without_query(&request_str)
            );
        }

        // Build the HTTP response with the original status
        let mut response_builder = HttpResponse::build(status);

        // Add all the same headers as the original response, excluding:
        // - `connection`: hop-by-hop header, must not be forwarded by proxies
        //   (https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Connection#Directives)
        // - `content-length`: let actix-web recompute it for the body it sends.
        for (header_name, header_value) in original_response
            .headers()
            .iter()
            .filter(|(h, _)| *h != "connection" && *h != "content-length")
        {
            response_builder.insert_header((header_name.clone(), header_value.clone()));
        }

        // Copy over the original response body
        let body_size_limit = body_size_limit.unwrap_or(RESPONSE_SIZE_LIMIT);
        let response_body = original_response
            .body()
            .limit(body_size_limit)
            .await
            .map_err(|e| {
                warn!(
                    pipeline = pipeline_name,
                    pipeline_id = "N/A",
                    "Rejected the response body of {} (limit {body_size_limit} bytes): {e}",
                    without_query(&request_str)
                );
                RunnerError::PipelineInteractionInvalidResponse {
                    pipeline_name: pipeline_name.to_string(),
                    error: format!("unable to reconstruct response body due to: {e}"),
                }
            })?;
        Ok(response_builder.body(response_body))
    }

    /// Makes a new HTTP request without body to the pipeline.
    /// The response is fully composed before returning including headers.
    ///
    /// The pipeline location is retrieved from the database using the
    /// provided tenant identifier and pipeline name.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_http_request_to_pipeline_by_name(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        method: Method,
        endpoint: &str,
        query_string: &str,
        timeout: Option<Duration>,
        body_size_limit: Option<usize>,
    ) -> Result<HttpResponse, ManagerError> {
        self.forward_http_request_to_pipeline_by_name_with_accept_encoding(
            client,
            tenant_id,
            pipeline_name,
            method,
            endpoint,
            query_string,
            timeout,
            body_size_limit,
            None,
        )
        .await
    }

    /// Like [`Self::forward_http_request_to_pipeline_by_name`], sending the
    /// given `Accept-Encoding` so the pipeline may compress the body.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_http_request_to_pipeline_by_name_with_accept_encoding(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        method: Method,
        endpoint: &str,
        query_string: &str,
        timeout: Option<Duration>,
        body_size_limit: Option<usize>,
        accept_encoding: Option<&str>,
    ) -> Result<HttpResponse, ManagerError> {
        let (location, cache_hit) = self.check_pipeline(tenant_id, pipeline_name).await?;
        let r = RunnerInteraction::forward_http_request_to_pipeline(
            &self.common_config,
            client,
            pipeline_name,
            &location,
            method.clone(),
            endpoint,
            query_string,
            timeout,
            body_size_limit,
            accept_encoding,
        )
        .await;

        match r {
            Ok(response) => Ok(response),
            Err(e) => {
                if !cache_hit {
                    Err(e)
                } else {
                    // In case of a cache hit&error, we remove the cache entry and retry the request
                    // as the cache entry might be outdated. The only time this solves a problem is
                    // when a pipeline transitions to a different state (e.g. from running
                    // to paused to running) and we have not yet processed the notification from the
                    // database that evicts the cache (this scenario is highly unlikely not just because
                    // we've probably processed the notification, but also because we have to do 3 pipeline
                    // transitions within the cache ttl of 5 secs).
                    let mut cache = self.endpoint_cache.write().unwrap();
                    cache.remove(&(tenant_id, pipeline_name.to_string()));
                    drop(cache);
                    Box::pin(
                        self.forward_http_request_to_pipeline_by_name_with_accept_encoding(
                            client,
                            tenant_id,
                            pipeline_name,
                            method,
                            endpoint,
                            query_string,
                            timeout,
                            body_size_limit,
                            accept_encoding,
                        ),
                    )
                    .await
                }
            }
        }
    }

    pub(crate) async fn forward_websocket_request_to_pipeline_by_name(
        &self,
        awc_client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        endpoint: &str,
        client_request: HttpRequest,
        client_body: Payload,
    ) -> Result<HttpResponse, ManagerError> {
        use awc::ws::Frame;
        use bytestring::ByteString;
        use futures_util::SinkExt;

        let (location, _cache_hit) = self.check_pipeline(tenant_id, pipeline_name).await?;

        // Handle client request
        let (mut res, mut client_tx, client_rx) = actix_ws::handle(&client_request, client_body)
            .map_err(|e| ManagerError::ApiError {
                api_error: ApiError::UnableToConnect {
                    reason: format!("Unable to initiate websocket connection with client: {e}"),
                },
            })?;

        echo_ws_subprotocol(&mut res, &client_request);

        let mut client_rx = client_rx.max_frame_size(MAX_WS_FRAME_SIZE);

        // Connect to the pipeline
        let server_url =
            self.common_config
                .pipeline_ws_url(&location, endpoint, client_request.query_string());
        let (_response, pipeline_conn) = awc_client
            .ws(server_url)
            .max_frame_size(MAX_WS_FRAME_SIZE)
            .connect()
            .await
            .map_err(|e| ManagerError::ApiError {
                api_error: ApiError::UnableToConnect {
                    reason: format!("Unable to initiate websocket connection with pipeline: {e}"),
                },
            })?;
        let (mut pipeline_tx, mut pipeline_rx) = pipeline_conn.split();

        // Forward backend → client using `session`
        let client_send = async move {
            while let Some(Ok(msg)) = pipeline_rx.next().await {
                match msg {
                    Frame::Text(bytes) => {
                        let maybe_text: Result<ByteString, _> = bytes.try_into();
                        if let Ok(text) = maybe_text {
                            if client_tx.text(text).await.is_err() {
                                break;
                            }
                        } else {
                            // If the conversion fails, we ignore the message
                            // as it is not a valid UTF-8 string.
                            // This shouldn't happen in practice, the pipeline
                            // should only send valid UTF-8 strings.
                            error!(
                                "Skipped invalid UTF-8 returned over web-socket as msg-type text from pipeline",
                            );
                            let _r = client_tx
                                .close(Some(CloseReason {
                                    code: CloseCode::Error,
                                    description: None,
                                }))
                                .await;
                            break;
                        }
                    }
                    Frame::Binary(bin) => {
                        if client_tx.binary(bin).await.is_err() {
                            break;
                        }
                    }
                    Frame::Ping(bytes) => {
                        if client_tx.ping(&bytes).await.is_err() {
                            break;
                        }
                    }
                    Frame::Pong(bytes) => {
                        if client_tx.pong(&bytes).await.is_err() {
                            break;
                        }
                    }
                    Frame::Close(reason) => {
                        let _ = client_tx.close(reason).await;
                        break;
                    }
                    _ => {}
                }
            }
        };

        // Spawn the task that forwards client → pipeline
        let pipeline_send = async move {
            while let Some(Ok(msg)) = client_rx.next().await {
                if pipeline_tx.send(msg).await.is_err() {
                    break;
                }
            }
        };

        // Run both tasks until one finishes
        actix_web::rt::spawn(async move {
            tokio::select! {
                _ = client_send => {},
                _ = pipeline_send => {},
            };
        });

        Ok(res)
    }

    /// Forwards the provided HTTP request to the pipeline, for which the
    /// request body can be streaming, and the response body is streaming.
    /// The response has all headers.
    ///
    /// The pipeline location is retrieved from the database using the
    /// provided tenant identifier and pipeline name.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn forward_streaming_http_request_to_pipeline_by_name(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        endpoint: &str,
        request: HttpRequest,
        body: Payload,
        timeout: Option<ProxyTimeout>, // If no timeout is specified, a default timeout is used
        length: StreamLength,
    ) -> Result<HttpResponse, ManagerError> {
        let (location, _cache_hit) = self.check_pipeline(tenant_id, pipeline_name).await?;
        let url = self
            .common_config
            .pipeline_url(&location, endpoint, request.query_string());
        let timeout = timeout.unwrap_or(ProxyTimeout::Total(Self::PIPELINE_HTTP_REQUEST_TIMEOUT));
        streaming_proxy(client, &url, pipeline_name, &request, body, timeout, length).await
    }

    pub(crate) async fn get_logs_from_pipeline(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        mode: FollowMode,
    ) -> Result<ClientResponse<Decoder<actix_http::Payload>>, ManagerError> {
        // Retrieve pipeline
        let pipeline = self
            .db
            .get_pipeline_for_monitoring(tenant_id, pipeline_name)
            .await?;

        // Build request to the runner. The query string is rendered from the parsed mode
        // rather than forwarded verbatim, so the URL is well-formed whatever the caller
        // sent. `Full` renders empty, leaving the URL as it is without a cursor.
        let query = mode.to_query_string();
        let url = self.common_config.runner_logs_url(pipeline.id, &query);

        // Perform request to the runner
        let response = client
            .request(Method::GET, &url)
            .timeout(Self::RUNNER_HTTP_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|e| match e {
                SendRequestError::Timeout => RunnerError::RunnerInteractionUnreachable {
                    error: format_runner_timeout_error_message(
                        Self::RUNNER_HTTP_REQUEST_TIMEOUT,
                        e,
                    ),
                },
                _ => RunnerError::RunnerInteractionUnreachable {
                    error: format!("{e}"),
                },
            })?;

        check_log_filter_applied(mode, response.status(), response.headers())?;
        Ok(response)
    }

    /// Retrieves the streaming logs of the pipeline through the runner.
    ///
    /// The pipeline identifier is retrieved from the database using the
    /// provided tenant identifier and pipeline name.
    pub(crate) async fn http_streaming_logs_from_pipeline_by_name(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
        mode: FollowMode,
    ) -> Result<HttpResponse, ManagerError> {
        // Perform request to the runner
        let response = self
            .get_logs_from_pipeline(client, tenant_id, pipeline_name, mode)
            .await?;

        // Build the HTTP response with the same status, headers and streaming body
        let mut builder = HttpResponseBuilder::new(response.status());
        for header in response.headers().into_iter() {
            builder.append_header(header);
        }
        // Disable compression to avoid gzip frame buffering that causes clients to block
        builder.insert_header(actix_http::ContentEncoding::Identity);
        Ok(builder.streaming(response))
    }

    /// Retrieves through the runner the desired and current CPU, memory, and storage of each
    /// host of the pipeline.
    pub(crate) async fn get_deployment_from_pipeline(
        &self,
        client: &awc::Client,
        tenant_id: TenantId,
        pipeline_name: &str,
    ) -> Result<HttpResponse, ManagerError> {
        let pipeline = self
            .db
            .get_pipeline_for_monitoring(tenant_id, pipeline_name)
            .await?;
        let url = format!(
            "{}://{}:{}/deployment/{}?tenant_id={}",
            if self.common_config.enable_https {
                "https"
            } else {
                "http"
            },
            self.common_config.runner_host,
            self.common_config.runner_port,
            pipeline.id,
            tenant_id.0,
        );
        deployment_proxy(client, &url, Self::RUNNER_HTTP_REQUEST_TIMEOUT).await
    }

    /// Format HTTP request for logging.
    pub(crate) fn format_request(request: &ClientRequest) -> String {
        format!(
            "{:?} {} {}",
            request.get_version(),
            request.get_method(),
            request.get_uri()
        )
    }
}

/// Forwards `GET /deployment` to the runner at `url` and passes its status, content type, and
/// body through, apart from a missing route.
async fn deployment_proxy(
    client: &awc::Client,
    url: &str,
    timeout: Duration,
) -> Result<HttpResponse, ManagerError> {
    let unreachable = |error: String| RunnerError::RunnerInteractionUnreachable { error };
    let mut response = client
        .request(Method::GET, url)
        .timeout(timeout)
        .send()
        .await
        .map_err(|e| match e {
            SendRequestError::Timeout => {
                unreachable(format_runner_timeout_error_message(timeout, e))
            }
            _ => unreachable(e.to_string()),
        })?;
    let body = response
        .body()
        .await
        .map_err(|e| unreachable(format!("unable to read the runner response: {e}")))?;
    if is_missing_route(response.status(), &body) {
        return Err(unreachable(
            "the runner does not serve /deployment: upgrade it to the version of the API server"
                .to_string(),
        )
        .into());
    }
    let mut builder = HttpResponseBuilder::new(response.status());
    if let Some(content_type) = response.headers().get(header::CONTENT_TYPE) {
        builder.insert_header((header::CONTENT_TYPE, content_type.clone()));
    }
    Ok(builder.body(body))
}

/// True for a 404 without an error body: the route does not exist, as on a runner older than the
/// API server. A 404 for an unknown pipeline has an [`ErrorResponse`] body.
fn is_missing_route(status: actix_web::http::StatusCode, body: &[u8]) -> bool {
    status == actix_web::http::StatusCode::NOT_FOUND
        && serde_json::from_slice::<ErrorResponse>(body).is_err()
}

/// Sends `body` with `send`, and returns what `send` returns. Gives up with `None` when, for
/// `idle`, `send` neither reads from the body nor ends.
///
/// awc reads the body only when it can send more of it to the pipeline, so the time of its
/// last read, the end of the body included, is the time of the last progress.
async fn send_while_it_moves<T: 'static, F: Future>(
    mut body: impl Stream<Item = T> + Unpin + 'static,
    idle: Duration,
    send: impl FnOnce(LocalBoxStream<'static, T>) -> F,
) -> Option<F::Output> {
    let last_read = Rc::new(Cell::new(Instant::now()));
    let body = {
        let last_read = last_read.clone();
        stream::poll_fn(move |cx| {
            let item = body.poll_next_unpin(cx);
            if item.is_ready() {
                last_read.set(Instant::now());
            }
            item
        })
    };
    let mut send = pin!(send(body.boxed_local()));
    loop {
        tokio::select! {
            result = &mut send => return Some(result),
            _ = sleep_until(last_read.get() + idle) => {
                // The body can have moved during the sleep. Then the wait starts again.
                if Instant::now() >= last_read.get() + idle {
                    return None;
                }
            }
        }
    }
}

/// When the API server gives up on a request that it forwards to a pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProxyTimeout {
    /// The pipeline must start its response within this time from the start of the
    /// request. The time includes the upload of the request body.
    Total(Duration),
    /// The request fails when, for this long, the pipeline takes no part of the request
    /// body and does not start its response. An upload of any length passes while its
    /// data moves.
    Idle(Duration),
}

/// How long a response streamed from a pipeline runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamLength {
    /// The pipeline ends the response. If its connection closes first, the response is cut
    /// short and the client must get an error.
    Bounded,
    /// The response runs until the pipeline stops, as egress and the time series stream do.
    UntilPipelineStops,
}

/// Core streaming proxy: forwards `request` + `body` to `url` and streams
/// the response back. Extracted from [`RunnerInteraction`] so it can be
/// unit-tested without a database.
///
/// The client and the pipeline negotiate compression directly: the client's
/// `Accept-Encoding` is forwarded and the pipeline's `Content-Encoding` is
/// relayed unchanged.
pub(crate) async fn streaming_proxy(
    client: &awc::Client,
    url: &str,
    pipeline_name: &str,
    request: &HttpRequest,
    body: Payload,
    timeout: ProxyTimeout,
    length: StreamLength,
) -> Result<HttpResponse, ManagerError> {
    // The timeout of awc counts from the start of the request, so an idle timeout
    // replaces it.
    let (total, idle) = match timeout {
        ProxyTimeout::Total(total) => (total, None),
        ProxyTimeout::Idle(idle) => (Duration::MAX, Some(idle)),
    };
    // `.no_decompress()` suppresses awc's own `Accept-Encoding` header and keeps the
    // pipeline's bytes as they are; the manager never decodes a streamed body.
    let mut new_request = client
        .request(request.method().clone(), url)
        .timeout(total)
        .force_close()
        .no_decompress();

    // `authorization` has already been handled by the API server, and is thus not needed
    // to be forwarded to the pipeline itself.
    for header in request
        .headers()
        .into_iter()
        .filter(|(h, _)| *h != "connection" && *h != "authorization")
    {
        new_request = new_request.append_header(header);
    }

    let new_request = new_request;
    let request_str = RunnerInteraction::format_request(&new_request);

    let response = match idle {
        None => new_request.send_stream(body).await,
        Some(idle) => send_while_it_moves(body, idle, |body| new_request.send_stream(body))
            .await
            .ok_or_else(|| RunnerError::PipelineInteractionUnreachable {
                pipeline_name: pipeline_name.to_string(),
                request: request_str.clone(),
                error: format_idle_timeout_error_message(idle),
            })?,
    }
    .map_err(|e| pipeline_send_error(pipeline_name, &request_str, total, e))?;

    let status = response.status();

    if !status.is_success() {
        info!(
            pipeline = pipeline_name,
            pipeline_id = "N/A",
            "HTTP request to pipeline returned status code {status}. Failed request: {}",
            without_query(&request_str)
        );
    }

    // Build the new HTTP response with the same status, headers and streaming body.
    // Do not copy `Content-Length`: from actix-web 4.12, `streaming()` then sends a
    // sized body instead of a chunked stream.
    let mut builder = HttpResponseBuilder::new(status);
    for header in response
        .headers()
        .into_iter()
        .filter(|(name, _)| **name != header::CONTENT_LENGTH)
    {
        builder.append_header(header);
    }
    // An explicit `Content-Encoding` keeps the `Compress` middleware on the manager's
    // `App` (`api/main.rs`) from encoding the stream, which would buffer a live stream
    // in gzip frames.
    if !response.headers().contains_key(header::CONTENT_ENCODING) {
        builder.insert_header(actix_http::ContentEncoding::Identity);
    }
    // A stopped pipeline closes its connection. Over HTTP, awc ends the body there. Over
    // HTTPS, a killed pipeline cannot send close_notify, and rustls reports the close as
    // an error that aborts the response. That error is the client's only sign of a cut-short
    // response, so swallow it only for a stream that ends when the pipeline stops.
    let pipeline_name = pipeline_name.to_string();
    let body = response.take_while(move |chunk| {
        let is_closed_without_close_notify = matches!(
            chunk,
            Err(PayloadError::Incomplete(Some(e))) if e.kind() == std::io::ErrorKind::UnexpectedEof
        );
        let is_end_of_stream =
            is_closed_without_close_notify && length == StreamLength::UntilPipelineStops;
        if is_end_of_stream {
            info!(
                pipeline = pipeline_name,
                pipeline_id = "N/A",
                "Pipeline closed its connection without TLS close_notify, ending the stream. Request: {}",
                without_query(&request_str)
            );
        }
        std::future::ready(!is_end_of_stream)
    });
    Ok(builder.streaming(body))
}

/// An older runner ignores `no_user_data=true` and sends the full log, so a filtered
/// snapshot must carry the runner's confirmation header.
fn check_log_filter_applied(
    mode: FollowMode,
    status: StatusCode,
    headers: &HeaderMap,
) -> Result<(), RunnerError> {
    if mode == FollowMode::SnapshotNoUserData
        && status.is_success()
        && headers
            .get(feldera_types::constants::NO_USER_DATA_HEADER)
            .is_none_or(|value| value != "true")
    {
        return Err(RunnerError::RunnerInteractionLogFilterUnsupported);
    }
    Ok(())
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use crate::test_server::{test_client, test_server_config, test_timeout};
    use actix_web::body::to_bytes;
    use actix_web::test::TestRequest;
    use actix_web::web::Bytes;
    use feldera_test::{completes, paused_now};
    use feldera_types::error::DetailedError;
    use futures_util::future;
    use wiremock::matchers::{body_string, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A filtered snapshot fails when the runner does not confirm the filter.
    #[test]
    fn log_filter_needs_runner_confirmation() {
        let confirmed = {
            let mut headers = HeaderMap::new();
            headers.insert(
                header::HeaderName::from_static(feldera_types::constants::NO_USER_DATA_HEADER),
                HeaderValue::from_static("true"),
            );
            headers
        };
        let none = HeaderMap::new();
        let unsupported = |mode, status, headers| {
            matches!(
                check_log_filter_applied(mode, status, headers),
                Err(RunnerError::RunnerInteractionLogFilterUnsupported)
            )
        };
        // An older runner answers 200 without the header.
        assert!(unsupported(
            FollowMode::SnapshotNoUserData,
            StatusCode::OK,
            &none
        ));
        assert!(
            check_log_filter_applied(FollowMode::SnapshotNoUserData, StatusCode::OK, &confirmed)
                .is_ok()
        );
        // An error status goes back to the caller as it is.
        assert!(
            check_log_filter_applied(
                FollowMode::SnapshotNoUserData,
                StatusCode::BAD_REQUEST,
                &none
            )
            .is_ok()
        );
        assert!(check_log_filter_applied(FollowMode::Snapshot, StatusCode::OK, &none).is_ok());
    }

    /// Only a failure to open the connection gets the retryable error code.
    #[test]
    fn send_error_connect_failure_is_distinct() {
        let code = |e| {
            pipeline_send_error("p", "POST /ingress/t0", Duration::from_secs(5), e)
                .error_code()
                .into_owned()
        };
        assert_eq!(
            code(SendRequestError::Connect(ConnectError::Timeout)),
            "PipelineInteractionConnectFailed"
        );
        assert_eq!(
            code(SendRequestError::Connect(ConnectError::Disconnected)),
            "PipelineInteractionUnreachable"
        );
        assert_eq!(
            code(SendRequestError::Timeout),
            "PipelineInteractionUnreachable"
        );
    }

    fn setup() {
        crate::ensure_default_crypto_provider();
    }

    /// A refused connection reaches the client as the retryable code.
    #[actix_web::test]
    async fn test_streaming_proxy_connection_refused_is_connect_failed() {
        setup();
        let (req, payload) = test_get_request(&[]);
        let err = streaming_proxy(
            &test_client(None),
            "http://127.0.0.1:1/ingress/t0", // Nothing listens on port 1.
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap_err();
        assert_eq!(err.error_code(), "PipelineInteractionConnectFailed");
    }

    /// A pipeline that accepts the request and then closes the connection may
    /// have applied it, so the client must not get the retryable code.
    #[actix_web::test]
    async fn test_streaming_proxy_close_after_accept_is_unreachable() {
        setup();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            use std::io::Read;
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0u8; 1024]);
            // Dropping the stream closes the connection without a response.
        });
        let url = format!("http://127.0.0.1:{port}/ingress/t0");
        let (req, payload) = test_get_request(&[]);
        let err = streaming_proxy(
            &test_client(None),
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap_err();
        server.join().unwrap();
        assert_eq!(err.error_code(), "PipelineInteractionUnreachable");
    }

    /// Reads up to the end of the request head.
    fn read_request_head(stream: &mut impl std::io::Read) {
        let mut head = Vec::new();
        let mut buf = [0u8; 1024];
        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).unwrap();
            assert!(
                n > 0,
                "connection closed before the end of the request head"
            );
            head.extend_from_slice(&buf[..n]);
        }
    }

    /// How the test pipeline ends its connection mid-response.
    #[derive(Clone, Copy, Debug)]
    enum PipelineClose {
        /// As a killed pipeline does: with TLS, without close_notify.
        Killed,
        /// After bytes that are not a TLS record, so the client reads an error other than EOF.
        Corrupt,
    }

    /// Serves one request with the start of a chunked response, then closes the
    /// connection mid-response when the returned sender says so.
    fn serve_stream_then_close(
        tls: Option<Arc<rustls::ServerConfig>>,
        close: PipelineClose,
    ) -> (
        u16,
        std::sync::mpsc::Sender<()>,
        std::thread::JoinHandle<()>,
    ) {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (close_now, should_close) = std::sync::mpsc::channel();
        let server = std::thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            let response = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n5\r\nhello\r\n";
            match tls {
                None => {
                    read_request_head(&mut tcp);
                    tcp.write_all(response).unwrap();
                }
                Some(config) => {
                    let mut tls_conn = rustls::ServerConnection::new(config).unwrap();
                    let mut stream = rustls::Stream::new(&mut tls_conn, &mut tcp);
                    read_request_head(&mut stream);
                    stream.write_all(response).unwrap();
                    stream.flush().unwrap();
                }
            }
            should_close.recv().unwrap();
            if let PipelineClose::Corrupt = close {
                tcp.write_all(b"not a TLS record").unwrap();
            }
            // A FIN rather than a reset, so the client reads the bytes before the close.
            tcp.shutdown(std::net::Shutdown::Write).unwrap();
            let _ = std::io::copy(&mut tcp, &mut std::io::sink());
        });
        (port, close_now, server)
    }

    /// When a pipeline closes its connection mid-response, a stream that runs until the
    /// pipeline stops ends cleanly. Any other response, or any other error, fails.
    #[actix_web::test]
    async fn test_streaming_proxy_ends_only_streams_that_run_until_the_pipeline_stops() {
        use PipelineClose::{Corrupt, Killed};
        use StreamLength::{Bounded, UntilPipelineStops};
        setup();
        let certified = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).unwrap();
        let cert = certified.cert.der().clone();
        let key =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());
        let server_config = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![cert.clone()], key.into())
                .unwrap(),
        );
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let https_client = test_client(Some(client_config));

        for (scheme, length, close, is_clean_end) in [
            ("http", UntilPipelineStops, Killed, true),
            ("https", UntilPipelineStops, Killed, true),
            ("https", Bounded, Killed, false),
            ("https", UntilPipelineStops, Corrupt, false),
        ] {
            let (client, tls) = match scheme {
                "https" => (https_client.clone(), Some(server_config.clone())),
                _ => (test_client(None), None),
            };
            let (port, close_now, server) = serve_stream_then_close(tls, close);
            let url = format!("{scheme}://127.0.0.1:{port}/egress/v");
            let (req, payload) = test_get_request(&[]);
            let response = streaming_proxy(
                &client,
                &url,
                "test-pipeline",
                &req,
                payload,
                ProxyTimeout::Total(test_timeout()),
                length,
            )
            .await
            .unwrap();
            close_now.send(()).unwrap();
            let body = to_bytes(response.into_body())
                .await
                .map_err(|e| e.to_string());
            server.join().unwrap();
            let case = format!("{scheme} {length:?} {close:?}");
            if is_clean_end {
                assert_eq!(body, Ok("hello".into()), "{case}");
            } else {
                assert!(body.is_err(), "{case}: {body:?}");
            }
        }
    }

    /// An old runner's bare 404 must not read as an unknown pipeline.
    #[test]
    fn a_404_without_an_error_body_is_a_missing_route() {
        use actix_web::http::StatusCode;
        assert!(is_missing_route(StatusCode::NOT_FOUND, b""));
        assert!(is_missing_route(StatusCode::NOT_FOUND, b"<html>"));
        let unknown_pipeline = serde_json::to_vec(&serde_json::json!({
            "message": "Unknown pipeline id",
            "error_code": "UnknownPipeline",
            "details": {}
        }))
        .unwrap();
        assert!(!is_missing_route(StatusCode::NOT_FOUND, &unknown_pipeline));
        assert!(!is_missing_route(StatusCode::OK, b"{}"));
    }

    /// The runner's status, content type, and body reach the client, apart from a missing route.
    #[actix_web::test]
    async fn deployment_proxy_passes_the_runner_response_through() {
        use actix_web::http::StatusCode;
        setup();
        let error =
            br#"{"message":"Unknown pipeline id","error_code":"UnknownPipeline","details":{}}"#;
        for (status, body, content_type) in [
            (200, &br#"{"spec":{}}"#[..], "application/json"),
            (404, &error[..], "application/json"),
            (500, &b"oops"[..], "text/plain"),
        ] {
            let mock_server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/deployment/p"))
                .respond_with(
                    ResponseTemplate::new(status).set_body_raw(body.to_vec(), content_type),
                )
                .expect(1)
                .mount(&mock_server)
                .await;
            let url = format!("{}/deployment/p", mock_server.uri());
            let resp = deployment_proxy(&test_client(None), &url, test_timeout())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::from_u16(status).unwrap());
            assert_eq!(
                resp.headers().get(header::CONTENT_TYPE).unwrap(),
                content_type
            );
            assert_eq!(read_body(resp).await, body);
        }

        // An old runner without the route.
        let mock_server = MockServer::start().await;
        let url = format!("{}/deployment/p", mock_server.uri());
        let error = deployment_proxy(&test_client(None), &url, test_timeout())
            .await
            .unwrap_err();
        assert_eq!(
            actix_web::ResponseError::status_code(&error),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(error.to_string().contains("upgrade"), "{error}");
    }

    /// Build `(HttpRequest, web::Payload)` for a GET with optional headers.
    fn test_get_request(headers: &[(&str, &str)]) -> (HttpRequest, Payload) {
        use actix_web::FromRequest as _;
        let mut builder = TestRequest::get();
        for &(k, v) in headers {
            builder = builder.insert_header((k, v));
        }
        let (req, mut inner_payload) = builder.to_http_parts();
        // web::Payload has a private inner field, so use the FromRequest impl
        // (which is `ready(Ok(Payload(payload.take())))`) to construct it safely.
        let web_payload = Payload::from_request(&req, &mut inner_payload)
            .into_inner()
            .unwrap();
        (req, web_payload)
    }

    /// Read the full body of an HttpResponse returned by `streaming_proxy`.
    /// The query string of a request can hold an ad hoc query. The line that logs the
    /// status code of a failed request does not have it, for both kinds of proxy.
    #[actix_web::test]
    async fn a_failed_request_is_logged_without_its_query() {
        setup();
        let mock_server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/query"))
            .respond_with(ResponseTemplate::new(400).set_body_string("bad query"))
            .mount(&mock_server)
            .await;
        let client = test_client(None);
        let query = "sql=SELECT+'record-2136'";

        let log = crate::test_log_capture::Capture::start();
        let (req, payload) = test_get_request(&[]);
        let resp = streaming_proxy(
            &client,
            &format!("{}/query?{query}", mock_server.uri()),
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);

        let common_config = CommonConfig::test_config();
        let location = mock_server.address().to_string();
        let resp = RunnerInteraction::forward_http_request_to_pipeline(
            &common_config,
            &client,
            "test-pipeline",
            &location,
            Method::GET,
            "query",
            query,
            Some(test_timeout()),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), 400);

        let lines = log.info_and_above();
        assert_eq!(
            lines.matches("returned status code 400").count(),
            2,
            "{lines}"
        );
        assert_eq!(
            lines.matches("/query?[query withheld]").count(),
            2,
            "{lines}"
        );
        assert!(!lines.contains("record-2136"), "{lines}");
        assert!(!log.debug().contains("record-2136"), "{}", log.debug());
    }

    async fn read_body(resp: HttpResponse) -> Vec<u8> {
        to_bytes(resp.into_body()).await.unwrap().to_vec()
    }

    /// A pipeline refuses an `/ingress` request that it did not apply with a 429
    /// and a `Retry-After` header (#8233). Clients decide by these two to send
    /// the request again, so the proxy must relay both, with the error body.
    #[actix_web::test]
    async fn test_streaming_proxy_relays_an_ingress_refusal() {
        use actix_web::FromRequest as _;
        setup();
        let mock_server = MockServer::start().await;

        let error = br#"{"message": "x", "error_code": "IngressPaused", "details": {}}"#;
        Mock::given(method("POST"))
            .and(path("/ingress/t0"))
            .respond_with(
                ResponseTemplate::new(429)
                    .set_body_bytes(error.to_vec())
                    .insert_header("content-type", "application/json")
                    .insert_header("retry-after", "5"),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let url = format!("{}/ingress/t0", mock_server.uri());
        let client = awc::Client::default();
        let (req, mut inner_payload) = TestRequest::post().set_payload("1\n").to_http_parts();
        let payload = Payload::from_request(&req, &mut inner_payload)
            .into_inner()
            .unwrap();
        let resp = streaming_proxy(
            &client,
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap();

        assert_eq!(resp.status(), 429);
        assert_eq!(resp.headers().get("retry-after").unwrap(), "5");
        assert_eq!(read_body(resp).await, error);
    }

    /// A POST request with the parts of `body`.
    fn post_request(body: impl Stream<Item = &'static str> + 'static) -> (HttpRequest, Payload) {
        use actix_web::FromRequest as _;
        let (req, _) = TestRequest::post().to_http_parts();
        let mut inner_payload = actix_web::dev::Payload::Stream {
            payload: body.map(|part| Ok(Bytes::from(part))).boxed_local(),
        };
        let payload = Payload::from_request(&req, &mut inner_payload)
            .into_inner()
            .unwrap();
        (req, payload)
    }

    /// A pipeline that reads the head of one request and then takes no more
    /// data and does not answer. It keeps the connection until `release` drops.
    fn silent_pipeline() -> (String, std::sync::mpsc::Sender<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (release, released) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            read_request_head(&mut stream);
            let _ = released.recv();
        });
        (format!("http://127.0.0.1:{port}/ingress/t0"), release)
    }

    /// An upload of any length passes while its data moves, and ends `idle` after the last read
    /// once it does not.
    #[tokio::test(start_paused = true)]
    async fn an_upload_ends_only_when_it_stands_still() {
        const IDLE: Duration = Duration::from_secs(2);
        const CHUNKS: u32 = 30;
        let gap = IDLE - Duration::from_millis(1);
        let slow_body = move || {
            stream::unfold(0, move |sent| async move {
                #[expect(clippy::disallowed_methods, reason = "the clock is paused")]
                tokio::time::sleep(gap).await;
                (sent < CHUNKS).then_some(((), sent + 1))
            })
            .boxed_local()
        };

        let started = paused_now();
        let sent = send_while_it_moves(slow_body(), IDLE, |body| body.count()).await;
        assert_eq!(sent, Some(CHUNKS as usize));
        assert_eq!(paused_now() - started, gap * (CHUNKS + 1));

        // A pipeline that takes the whole body and does not answer.
        let started = paused_now();
        let sent = send_while_it_moves(slow_body(), IDLE, |body| async move {
            body.count().await;
            future::pending::<()>().await
        })
        .await;
        assert_eq!(sent, None);
        assert_eq!(paused_now() - started, gap * (CHUNKS + 1) + IDLE);
    }

    /// With an idle timeout, the proxy relays a body that arrives in parts, and the answer.
    #[actix_web::test]
    async fn test_streaming_proxy_idle_timeout_passes_an_upload() {
        setup();
        let mock_server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/ingress/t0"))
            .and(body_string("1\n2\n"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&mock_server)
            .await;

        // The channel holds one part, so the client sends part 2 once the proxy took part 1.
        let (parts, receiver) = tokio::sync::mpsc::channel(1);
        let (req, payload) = post_request(stream::unfold(receiver, |mut receiver| async {
            receiver.recv().await.map(|part| (part, receiver))
        }));
        let url = format!("{}/ingress/t0", mock_server.uri());
        let client = test_client(None);
        let proxied = streaming_proxy(
            &client,
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Idle(test_timeout()),
            StreamLength::Bounded,
        );
        let upload = async move {
            for part in ["1\n", "2\n"] {
                parts.send(part).await.unwrap();
            }
        };
        let (resp, ()) = completes("the answer", future::join(proxied, upload)).await;
        assert_eq!(resp.unwrap().status(), 200);
    }

    /// The idle timeout ends a request when the pipeline takes no data and
    /// does not answer: after the end of a short body, and when the client
    /// stops in the middle of the body.
    #[actix_web::test]
    async fn test_streaming_proxy_idle_timeout_ends_a_request_without_progress() {
        setup();
        for stall in [false, true] {
            let (url, _release) = silent_pipeline();
            // With `stall`, the body stays open after its only part.
            let rest = stream::pending().take(usize::from(stall));
            let (req, payload) = post_request(stream::iter(["1\n"]).chain(rest));
            let client = test_client(None);
            let proxied = streaming_proxy(
                &client,
                &url,
                "test-pipeline",
                &req,
                payload,
                ProxyTimeout::Idle(Duration::from_millis(500)),
                StreamLength::Bounded,
            );
            let err = completes("the end of the request", proxied)
                .await
                .unwrap_err();
            assert_eq!(err.error_code(), "PipelineInteractionUnreachable");
            assert!(err.to_string().contains("took no data"), "{err}");
        }
    }

    /// The client's `Accept-Encoding` reaches the pipeline; a response without
    /// `Content-Encoding` is relayed as identity, explicitly, so the manager's
    /// `Compress` middleware (installed on the `App` in `api/main.rs`) leaves the stream alone.
    #[actix_web::test]
    async fn test_streaming_proxy_forwards_accept_encoding_and_defaults_to_identity() {
        setup();
        let mock_server = MockServer::start().await;

        let plain = b"{\"profile\":\"data\"}";
        Mock::given(method("GET"))
            .and(path("/dump_json_profile"))
            .and(header("accept-encoding", "gzip"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(plain.to_vec())
                    .insert_header("content-type", "application/json"),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let url = format!("{}/dump_json_profile", mock_server.uri());
        let client = test_client(None);
        let (req, payload) = test_get_request(&[("accept-encoding", "gzip")]);
        let resp = streaming_proxy(
            &client,
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap();

        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers().get("content-encoding").unwrap(), "identity");
        assert_eq!(read_body(resp).await, plain);
    }

    /// The pipeline's compressed bytes and `Content-Encoding` reach the client
    /// untouched: the manager neither decodes nor relabels them.
    #[actix_web::test]
    async fn test_streaming_proxy_relays_upstream_content_encoding() {
        setup();
        let mock_server = MockServer::start().await;

        let compressed = b"\x1f\x8b not really gzip, but the proxy must not care".to_vec();
        Mock::given(method("GET"))
            .and(path("/dump_json_profile"))
            .and(header("accept-encoding", "gzip"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(compressed.clone())
                    .insert_header("content-type", "application/json")
                    .insert_header("content-encoding", "gzip"),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let url = format!("{}/dump_json_profile", mock_server.uri());
        let client = test_client(None);
        let (req, payload) = test_get_request(&[("accept-encoding", "gzip")]);
        let resp = streaming_proxy(
            &client,
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap();

        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers().get("content-encoding").unwrap(), "gzip");
        assert_eq!(read_body(resp).await, compressed);
    }

    /// An upstream `Content-Length` does not reach the client, so the response
    /// stays a chunked stream, as the buffered proxy path also drops it.
    #[actix_web::test]
    async fn test_streaming_proxy_drops_upstream_content_length() {
        use actix_web::body::MessageBody as _;

        setup();
        let mock_server = MockServer::start().await;

        let zip = b"PK not really a zip, but the proxy must not care".to_vec();
        Mock::given(method("GET"))
            .and(path("/dump_profile"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_bytes(zip.clone())
                    .insert_header("content-type", "application/zip"),
            )
            .expect(1)
            .mount(&mock_server)
            .await;

        let url = format!("{}/dump_profile", mock_server.uri());
        let client = test_client(None);
        let (req, payload) = test_get_request(&[]);
        let resp = streaming_proxy(
            &client,
            &url,
            "test-pipeline",
            &req,
            payload,
            ProxyTimeout::Total(test_timeout()),
            StreamLength::Bounded,
        )
        .await
        .unwrap();

        assert_eq!(resp.status(), 200);
        assert!(resp.headers().get(header::CONTENT_LENGTH).is_none());
        assert_eq!(resp.body().size(), actix_web::body::BodySize::Stream);
        assert_eq!(read_body(resp).await, zip);
    }

    fn selected_protocol(subprotocols: Option<&str>) -> Option<String> {
        let headers: Vec<(&str, &str)> = subprotocols
            .map(|value| vec![(header::SEC_WEBSOCKET_PROTOCOL.as_str(), value)])
            .unwrap_or_default();
        let (req, _payload) = test_get_request(&headers);
        select_ws_subprotocol(&req)
    }

    /// A non-browser client (e.g. `fda`) offers no subprotocol, so the manager
    /// echoes none: `Sec-WebSocket-Protocol` stays absent from the 101.
    #[test]
    fn ws_subprotocol_absent_when_none_offered() {
        assert_eq!(selected_protocol(None), None);
    }

    /// The web console offers the sentinel first; it is echoed back so Chromium
    /// accepts the handshake instead of closing with code 1006.
    #[test]
    fn ws_subprotocol_prefers_sentinel() {
        let offered = format!("{WS_SUBPROTOCOL}, feldera-bearer.QUJD, feldera-tenant.dA");
        // Guard against accidentally echoing the bearer token subprotocol.
        assert_eq!(
            selected_protocol(Some(&offered)).as_deref(),
            Some(WS_SUBPROTOCOL)
        );
    }

    /// The sentinel is honored regardless of the position it is offered in,
    /// since browsers only require the echoed value to be one that was offered.
    #[test]
    fn ws_subprotocol_finds_sentinel_out_of_order() {
        let offered = format!("feldera-bearer.QUJD, {WS_SUBPROTOCOL}");
        assert_eq!(
            selected_protocol(Some(&offered)).as_deref(),
            Some(WS_SUBPROTOCOL)
        );
    }

    /// An older console that offers only the auth subprotocols still gets an
    /// echo (the first offered), so the handshake succeeds rather than 1006.
    #[test]
    fn ws_subprotocol_falls_back_to_first_offered() {
        assert_eq!(
            selected_protocol(Some("feldera-bearer.QUJD, feldera-tenant.dA")).as_deref(),
            Some("feldera-bearer.QUJD")
        );
    }

    /// End-to-end handshake through a real actix server: a client offering
    /// subprotocols gets the sentinel echoed on the 101 (so Chromium keeps the
    /// connection), while a client offering none gets no header back.
    #[actix_web::test]
    async fn ws_handshake_echoes_offered_subprotocol() {
        use actix_web::{App, web};
        setup(); // awc's TLS connector needs a rustls CryptoProvider installed.

        // Mirrors the production handshake: complete the upgrade, then echo.
        async fn handler(
            req: HttpRequest,
            body: web::Payload,
        ) -> Result<HttpResponse, actix_web::Error> {
            let (mut res, _session, _stream) = actix_ws::handle(&req, body)?;
            echo_ws_subprotocol(&mut res, &req);
            Ok(res)
        }

        let srv = actix_test::start_with(test_server_config(), || {
            App::new().route("/query", web::get().to(handler))
        });

        let (with_offer, _framed) = test_client(None)
            .ws(srv.url("/query"))
            .protocols([WS_SUBPROTOCOL, "feldera-bearer.QUJD"])
            .connect()
            .await
            .expect("handshake with offered subprotocols must succeed");
        assert_eq!(
            with_offer
                .headers()
                .get(header::SEC_WEBSOCKET_PROTOCOL)
                .expect("101 must echo a subprotocol"),
            WS_SUBPROTOCOL,
        );

        let (without_offer, _framed) = test_client(None)
            .ws(srv.url("/query"))
            .connect()
            .await
            .expect("handshake without subprotocols must succeed");
        assert!(
            without_offer
                .headers()
                .get(header::SEC_WEBSOCKET_PROTOCOL)
                .is_none(),
            "no subprotocol offered should leave the response header absent"
        );

        srv.stop().await;
    }
}
