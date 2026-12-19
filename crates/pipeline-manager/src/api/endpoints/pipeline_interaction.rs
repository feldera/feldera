// API to read from tables/views and write into tables using HTTP
use crate::api::endpoints::metrics;
use crate::api::error::ApiError;
use crate::api::examples;
use crate::api::main::ServerState;
#[cfg(not(feature = "feldera-enterprise"))]
use crate::common_error::CommonError;
use crate::db::storage::Storage;
use crate::db::types::tenant::TenantId;
use crate::error::ManagerError;
use crate::runner::interaction::{ProxyTimeout, StreamLength};
use actix_http::StatusCode;
use actix_web::{
    HttpRequest, HttpResponse, get,
    http::{Method, header},
    post,
    web::{self, Data as WebData, ReqData},
};
#[allow(unused_imports)]
use feldera_types::checkpoint::RemoteCheckpoint;
use feldera_types::query_params::{
    ApproveParameters, CommitTransactionParams, MetricsFormat, MetricsParameters,
    SamplyProfileGetParams, SamplyProfileParams, StatsParams,
};
use feldera_types::runtime_status::BootstrapConfig;
use feldera_types::transport::http::HTTP_INPUT_MAX_PAUSED_WAIT;
use feldera_types::{program_schema::SqlIdentifier, query_params::ActivateParams};
use std::time::Duration;
use tracing::{debug, info};

pub mod support_bundle;

/// How long the API server waits for an `/ingress` request that makes no progress: the
/// pipeline takes no data of the request and does not answer. The time of the upload does
/// not count, so a large upload passes.
const INGRESS_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

// A pipeline of this version takes no data for at most this wait before it refuses a held
// request. After the wait, it reads the rest of the body, which is progress. If this
// timeout came first, the client would get a 503 for a request that the pipeline refuses.
// A pipeline of a version before this limit can still hold a request for longer.
const _: () = assert!(INGRESS_IDLE_TIMEOUT.as_secs() >= HTTP_INPUT_MAX_PAUSED_WAIT.as_secs() + 10);

/// Insert Data
///
/// Push data to a SQL table.
///
/// The client sends data encoded using the format specified in the `?format=`
/// parameter as a body of the request.  The contents of the data must match
/// the SQL table schema specified in `table_name`
///
/// The pipeline ingests data as it arrives without waiting for the end of
/// the request.  Successful HTTP response indicates that all data has been
/// ingested successfully.
///
/// On success, returns a completion token that can be passed to the
/// '/completion_status' endpoint to check whether the pipeline has fully
/// processed the data.
///
/// Input to the table can be on hold: the pipeline or the HTTP input connector
/// of the table is paused, the pipeline is bootstrapping, or the pipeline
/// cannot keep up with its input.  The pipeline then takes no data of the
/// request.  If input is still on hold after about 20 seconds without data
/// and the pipeline accepted no data from the request, it answers
/// `429 Too Many Requests` with the error code `IngressPaused`.  No part of the request was applied, so it is safe to send
/// it again.  A pipeline that runs an older runtime version holds the request
/// with no limit.
///
/// The time of the upload has no limit.  When the pipeline takes no data of
/// the request and does not answer for 30 seconds, the answer is
/// `503 Service Unavailable` with the error code
/// `PipelineInteractionUnreachable`.  After this answer the outcome is
/// unknown: the pipeline can have applied part or all of the request.
// TODO: implement chunked and batch modes.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path,
            description = "SQL table name. Unquoted SQL names have to be capitalized. Quoted SQL names have to exactly match the case from the SQL program."),
        ("force" = bool, Query, description = "When `true`, push data to the pipeline even if the pipeline is paused. The default value is `false`"),
        ("format" = String, Query, description = "Input data format: `csv`, `json`, `parquet`, `avro`, or `raw`. The default is `csv`."),
        ("array" = Option<bool>, Query, description = "Set to `true` if updates in this stream are packaged into JSON arrays (used in conjunction with `format=json`). The default values is `false`."),
        ("update_format" = Option<JsonUpdateFormat>, Query, description = "JSON data change event format (used in conjunction with `format=json`).  The default value is 'insert_delete'."),
        ("connector_metadata" = Option<String>, Query, description = "Connector metadata for every record of this request, as a JSON object.  `CONNECTOR_METADATA()` returns the object for the records, so a column declared with `DEFAULT CAST(CONNECTOR_METADATA()['name'] AS type)` takes its value from the object's `name` attribute.  Works with every input format."),
    ),
    request_body(
        content = String,
        description = "Input data in the specified format",
        content_type = "text/plain",
    ),
    responses(
        (status = OK
            , description = "Data successfully delivered to the pipeline. The body of the response contains a completion token that can be passed to the '/completion_status' endpoint to check whether the pipeline has fully processed the data."
            , content_type = "application/json"
            , body = CompletionTokenResponse),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline and/or table with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
                // ("Table with that name does not exist" = (value = json!(examples::error_unknown_input_table()))),
            )
        ),
        (status = BAD_REQUEST
            , body = ErrorResponse
            // , examples(
            //     ("Unknown input data format" = (value = json!(examples::error_unknown_input_format()))),
            //     ("Input parse error" = (value = json!(examples::error_parse_errors()))),
            // )
        ),
        (status = TOO_MANY_REQUESTS
            , body = ErrorResponse
            , description = "The pipeline did not accept the request. Error code `IngressPaused`: input to the table is on hold and no part of the request was applied; the `Retry-After` header gives the number of seconds to wait before sending the request again."
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors",
)]
#[post("/pipelines/{pipeline_name}/ingress/{table_name}")]
pub(crate) async fn http_input(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String)>,
    req: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let (pipeline_name, table_name) = path.into_inner();
    debug!("Table name {table_name:?}");

    let endpoint = format!("ingress/{}", urlencoding::encode(&table_name));

    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            &endpoint,
            req,
            body,
            Some(ProxyTimeout::Idle(INGRESS_IDLE_TIMEOUT)),
            StreamLength::Bounded,
        )
        .await
}

/// Subscribe to View
///
/// Subscribe to a stream of updates from a SQL view or table.
///
/// The pipeline responds with a continuous stream of changes to the specified
/// table or view.  The stream is configurable two ways:
///
/// - Simple configuration of the format may be provided using query parameters.
///   Specify `backpressure` to specify behavior when the HTTP client cannot
///   keep up.  Use `format` to specify `csv` or `json` output.  For `json`
///   output format, `update_format` and `json_flavor` may be provided (with the
///   same possible values as in JSON format configuration for connectors).
///
/// - Comprehensive configuration may be provided by providing a connector
///   configuration as a JSON body.  In this case, no query parameters are
///   allowed.
///
/// Updates are split into `Chunk`s.
///
/// The pipeline continues sending updates until the client closes the
/// connection or the pipeline is stopped.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path,
            description = "SQL table name. Unquoted SQL names have to be capitalized. Quoted SQL names have to exactly match the case from the SQL program."),
        ("format" = String, Query, description = "Output data format, either 'csv' or 'json'."),
        ("send_snapshot" = Option<bool>, Query, description = "Set to `true` to send a full snapshot of a materialized view before streaming incremental updates. The default is `false`. Works on a paused pipeline: the snapshot is delivered from the latest cached view state without requiring the pipeline to be running."),
        ("array" = Option<bool>, Query, description = "Set to `true` to group updates in this stream into JSON arrays (used in conjunction with `format=json`). The default value is `false`"),
        ("backpressure" = Option<bool>, Query, description = r#"Apply backpressure on the pipeline when the HTTP client cannot receive data fast enough.
        When this flag is set to false (the default), the HTTP connector drops data chunks if the client is not keeping up with its output.  This prevents a slow HTTP client from slowing down the entire pipeline.
        When the flag is set to true, the connector waits for the client to receive each chunk and blocks the pipeline if the client cannot keep up."#)
    ),
    responses(
        (status = OK
            , description = "Connection to the endpoint successfully established. The body of the response contains a stream of data chunks."
            , content_type = "application/json"
            , body = Chunk),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline and/or table/view with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
                // ("Table or view with that name does not exist" = ...),
            )
        ),
        (status = BAD_REQUEST
            , body = ErrorResponse
            // , examples(
            //    ("Unknown output data format" = ...),
            // )
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Output Connectors"
)]
#[post("/pipelines/{pipeline_name}/egress/{table_name}")]
pub(crate) async fn http_output(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String)>,
    req: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let (pipeline_name, table_name) = path.into_inner();
    let endpoint = format!("egress/{}", urlencoding::encode(&table_name));
    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            &endpoint,
            req,
            body,
            Some(ProxyTimeout::Total(Duration::MAX)),
            StreamLength::UntilPipelineStops,
        )
        .await
}

/// Control Input Connector
///
/// Start (resume) or pause the input connector.
///
/// The following values of the `action` argument are accepted: `start` and `pause`.
///
/// Input connectors can be in either the `Running` or `Paused` state. By default,
/// connectors are initialized in the `Running` state when a pipeline is deployed.
/// In this state, the connector actively fetches data from its configured data
/// source and forwards it to the pipeline. If needed, a connector can be created
/// in the `Paused` state by setting its
/// [`paused`](https://docs.feldera.com/connectors/#generic-attributes) property
/// to `true`. When paused, the connector remains idle until reactivated using the
/// `start` command. Conversely, a connector in the `Running` state can be paused
/// at any time by issuing the `pause` command.
///
/// The current connector state can be retrieved via the
/// `GET /v0/pipelines/{pipeline_name}/stats` endpoint.
///
/// Note that only if both the pipeline *and* the connector state is `Running`,
/// is the input connector active.
/// ```text
/// Pipeline state    Connector state    Connector is active?
/// --------------    ---------------    --------------------
/// Paused            Paused             No
/// Paused            Running            No
/// Running           Paused             No
/// Running           Running            Yes
/// ```
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path, description = "SQL table name"),
        ("connector_name" = String, Path, description = "Input connector name"),
    ),
    responses(
        (status = OK
            , description = "Action has been processed"),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, table and/or input connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
                // ("Table with that name does not exist" = ...),
                // ("Input connector with that name does not exist" = ...),
            )
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors"
)]
#[post("/pipelines/{pipeline_name}/tables/{table_name}/connectors/{connector_name}/{action}")]
pub(crate) async fn post_pipeline_input_connector_action(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String, String)>,
) -> Result<HttpResponse, ManagerError> {
    // Parse the URL path parameters
    let (pipeline_name, table_name, connector_name, action) = path.into_inner();

    // Validate action
    let verb = match action.as_str() {
        "start" => "starting",
        "pause" => "pausing",
        _ => {
            return Err(ApiError::InvalidConnectorAction { action }.into());
        }
    };

    // The table name provided by the user is interpreted as
    // a SQL identifier to account for case (in-)sensitivity
    let actual_table_name = SqlIdentifier::from(&table_name).name();
    let endpoint_name = format!("{actual_table_name}.{connector_name}");

    // URL encode endpoint name to account for special characters
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            &format!("input_endpoints/{encoded_endpoint_name}/{action}"),
            "",
            None,
            None,
        )
        .await?;

    // Log only if the response indicates success
    if response.status() == StatusCode::OK {
        info!(
            pipeline = %pipeline_name,
            pipeline_id = "N/A",
            tenant = %tenant_id.0,
            "Connector action: {verb} on table '{table_name}' on connector '{connector_name}'"
        );
    }
    Ok(response)
}

/// How long the API server waits for the answer to an input connector
/// command.
///
/// A command can wait in the pipeline: `set_target_version` of the Delta Lake
/// connector returns when the connector is in a transaction, and a multihost
/// pipeline sends the command to its hosts in two rounds.
const INPUT_CONNECTOR_COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

/// Send Command to Input Connector
///
/// Send a command to an input connector. The request body is a JSON document
/// that the connector interprets, and the response is the result of the
/// command. The documentation of each connector lists the commands that it
/// supports.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path, description = "SQL table name"),
        ("connector_name" = String, Path, description = "Input connector name"),
    ),
    request_body(
        content = Object,
        content_type = "application/json",
        description = "Command to send to the input connector"),
    responses(
        (status = OK
            , body = Object
            , description = "Command has been processed. Response contains the result of the command."),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , description = "The connector does not support the command, or the command is not valid"),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, table and/or input connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
            )
        ),
        (status = CONFLICT
            , body = ErrorResponse
            , description = "The connector cannot execute the command in its current state"),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , description = "The pipeline is not available, or the connector did not complete the command in time"
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors"
)]
#[post("/pipelines/{pipeline_name}/tables/{table_name}/connectors/{connector_name}/command")]
pub(crate) async fn post_pipeline_input_connector_command(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String)>,
    req: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let (pipeline_name, table_name, connector_name) = path.into_inner();

    // The table name provided by the user is interpreted as
    // a SQL identifier to account for case (in-)sensitivity
    let actual_table_name = SqlIdentifier::from(&table_name).name();
    let endpoint_name = format!("{actual_table_name}.{connector_name}");
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            &format!("input_endpoints/{encoded_endpoint_name}/command"),
            req,
            body,
            Some(ProxyTimeout::Total(INPUT_CONNECTOR_COMMAND_TIMEOUT)),
            StreamLength::Bounded,
        )
        .await
}

/// Get Input Status
///
/// Retrieve the status of an input connector.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path, description = "Unique table name"),
        ("connector_name" = String, Path, description = "Unique input connector name")
    ),
    responses(
        (status = OK
            , description = "Input connector status retrieved successfully"
            , content_type = "application/json"
            , body = InputEndpointStatus),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, table and/or input connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
                // ("Table with that name does not exist" = ...),
                // ("Input connector with that name does not exist" = ...),
            )
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors"
)]
#[get("/pipelines/{pipeline_name}/tables/{table_name}/connectors/{connector_name}/stats")]
pub(crate) async fn get_pipeline_input_connector_status(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String)>,
) -> Result<HttpResponse, ManagerError> {
    // Parse the URL path parameters
    let (pipeline_name, table_name, connector_name) = path.into_inner();

    // The table name provided by the user is interpreted as
    // a SQL identifier to account for case (in-)sensitivity
    let actual_table_name = SqlIdentifier::from(&table_name).name();
    let endpoint_name = format!("{actual_table_name}.{connector_name}");

    // URL encode endpoint name to account for special characters
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            &format!("input_endpoints/{encoded_endpoint_name}/stats"),
            "",
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Get Output Status
///
/// Retrieve the status of an output connector.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("view_name" = String, Path, description = "SQL view name"),
        ("connector_name" = String, Path, description = "Output connector name"),
    ),
    responses(
        (status = OK
            , description = "Output connector status retrieved successfully"
            , content_type = "application/json"
            , body = OutputEndpointStatus),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, view and/or output connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
                // ("View with that name does not exist" = ...),
                // ("Output connector with that name does not exist" = ...),
            )
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Output Connectors"
)]
#[get("/pipelines/{pipeline_name}/views/{view_name}/connectors/{connector_name}/stats")]
pub(crate) async fn get_pipeline_output_connector_status(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String)>,
) -> Result<HttpResponse, ManagerError> {
    // Parse the URL path parameters
    let (pipeline_name, view_name, connector_name) = path.into_inner();

    // The view name provided by the user is interpreted as
    // a SQL identifier to account for case (in-)sensitivity
    let actual_view_name = SqlIdentifier::from(&view_name).name();
    let endpoint_name = format!("{actual_view_name}.{connector_name}");

    // URL encode endpoint name to account for special characters
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            &format!("output_endpoints/{encoded_endpoint_name}/stats"),
            "",
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Control Output Connector
///
/// Start (resume) or pause the output connector.
///
/// The following values of the `action` argument are accepted: `start` and `pause`.
///
/// Output connectors can be in either the `Running` or `Paused` state. By default,
/// connectors are initialized in the `Running` state when a pipeline is deployed.
/// In this state, the connector forwards the output of its view to the configured
/// sink. A connector can be created in the `Paused` state by setting its
/// [`paused`](https://docs.feldera.com/connectors/#generic-attributes) property
/// to `true`.
///
/// A paused output connector discards the output it receives instead of sending
/// it to its sink; output produced while the connector is paused is gone for
/// good.  The `start` command resumes the connector with the output the
/// pipeline produces from that point on.
///
/// The current connector state can be retrieved via the
/// `GET /v0/pipelines/{pipeline_name}/stats` endpoint.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("view_name" = String, Path, description = "SQL view name"),
        ("connector_name" = String, Path, description = "Output connector name"),
    ),
    responses(
        (status = OK
            , description = "Action has been processed"),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, view and/or output connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
            )
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Output Connectors"
)]
#[post("/pipelines/{pipeline_name}/views/{view_name}/connectors/{connector_name}/{action}")]
pub(crate) async fn post_pipeline_output_connector_action(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String, String)>,
) -> Result<HttpResponse, ManagerError> {
    // Parse the URL path parameters
    let (pipeline_name, view_name, connector_name, action) = path.into_inner();

    // Validate action
    let verb = match action.as_str() {
        "start" => "starting",
        "pause" => "pausing",
        _ => {
            return Err(ApiError::InvalidConnectorAction { action }.into());
        }
    };

    // The view name provided by the user is interpreted as
    // a SQL identifier to account for case (in-)sensitivity
    let actual_view_name = SqlIdentifier::from(&view_name).name();
    let endpoint_name = format!("{actual_view_name}.{connector_name}");

    // URL encode endpoint name to account for special characters
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            &format!("output_endpoints/{encoded_endpoint_name}/{action}"),
            "",
            None,
            None,
        )
        .await?;

    // Log only if the response indicates success
    if response.status() == StatusCode::OK {
        info!(
            pipeline = %pipeline_name,
            pipeline_id = "N/A",
            tenant = %tenant_id.0,
            "Connector action: {verb} on view '{view_name}' on connector '{connector_name}'"
        );
    }
    Ok(response)
}

/// Send command to an output connector.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("view_name" = String, Path, description = "SQL view name"),
        ("connector_name" = String, Path, description = "Output connector name"),
    ),
    request_body(
        content = Object,
        content_type = "application/json",
        description = "Command to send to the output connector"),
    responses(
        (status = OK
            , body = Object
            , description = "Command has been processed. Response contains the result of the command."),
        (status = NOT_FOUND
            , body = ErrorResponse
            , description = "Pipeline, view and/or output connector with that name does not exist"
            , examples(
                ("Pipeline with that name does not exist" = (value = json!(examples::error_unknown_pipeline_name()))),
            )
        ),
        (status = BAD_REQUEST
            , body = ErrorResponse
            , description = "Command is not supported by the output connector or the connector failed to execute the command"),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Output Connectors"
)]
#[post("/pipelines/{pipeline_name}/views/{view_name}/connectors/{connector_name}/command")]
pub(crate) async fn post_pipeline_output_connector_command(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String)>,
    req: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let (pipeline_name, view_name, connector_name) = path.into_inner();

    let actual_view_name = SqlIdentifier::from(&view_name).name();
    let endpoint_name = format!("{actual_view_name}.{connector_name}");
    let encoded_endpoint_name = urlencoding::encode(&endpoint_name).to_string();

    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            &format!("output_endpoints/{encoded_endpoint_name}/command"),
            req,
            body,
            None,
            StreamLength::Bounded,
        )
        .await
}

/// Get Pipeline Stats
///
/// Retrieve statistics (e.g., performance counters) of a running or paused pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        StatsParams,
    ),
    responses(
        (status = OK
            , description = "Pipeline statistics retrieved successfully"
            , body = ControllerStatus),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/stats")]
pub(crate) async fn get_pipeline_stats(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "stats",
            request.query_string(),
            None,
            None,
        )
        .await
}

/// Get Pipeline Metrics
///
/// Retrieve the metrics of a pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        MetricsParameters,
    ),
    responses(
        (status = OK
            , description = "Pipeline circuit metrics retrieved successfully"
            , body = Vec<u8>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/metrics")]
pub(crate) async fn get_pipeline_metrics(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<MetricsParameters>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    let pipeline = state
        .db
        .get_pipeline_for_monitoring(*tenant_id, &pipeline_name)
        .await?;
    let pipelines = std::slice::from_ref(&pipeline);

    let from_pipeline =
        metrics::fetch_pipeline_metrics(&state, client.as_ref(), &pipeline, request.query_string())
            .await;

    match query.format {
        MetricsFormat::Prometheus => {
            let mut body = metrics::status_metrics(pipelines).into_bytes();
            if let Some(bytes) = from_pipeline {
                body.extend(bytes);
                body.push(b'\n');
            }
            Ok(HttpResponse::Ok().content_type("text/plain").body(body))
        }
        MetricsFormat::Json => {
            let mut families = metrics::status_metrics_json(pipelines);
            if let Some(bytes) = from_pipeline {
                match serde_json::from_slice::<Vec<serde_json::Value>>(&bytes) {
                    Ok(from_pipeline) => families.extend(from_pipeline),
                    Err(error) => {
                        debug!("Pipeline {pipeline_name} returned invalid JSON metrics: {error}")
                    }
                }
            }
            Ok(HttpResponse::Ok().json(families))
        }
    }
}

/// Get Time Series Stats
///
/// Retrieve time series for statistics of a running or paused pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Pipeline time series retrieved successfully"
            , body = TimeSeries),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/time_series")]
pub(crate) async fn get_pipeline_time_series(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "time_series",
            request.query_string(),
            None,
            None,
        )
        .await
}

/// Stream Time Series
///
/// Stream time series for statistics of a running or paused pipeline.
///
/// Returns a snapshot of all existing time series data followed by a continuous stream of
/// new time series data points as they become available. The response is in newline-delimited
/// JSON format (NDJSON) where each line is a JSON object representing a single time series
/// data point.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Pipeline time series stream established successfully"
            , content_type = "application/x-ndjson"
            , body = String),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/time_series_stream")]
pub(crate) async fn get_pipeline_time_series_stream(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            "time_series_stream",
            request,
            body,
            Some(ProxyTimeout::Total(Duration::MAX)),
            StreamLength::UntilPipelineStops,
        )
        .await
}

/// Performance Profile JSON
///
/// Retrieve the circuit performance profile in JSON format of a running or paused pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Circuit performance profile in JSON format"
            , content_type = "application/json"
            , body = Object),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/circuit_json_profile")]
pub(crate) async fn get_pipeline_circuit_json_profile(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            "dump_json_profile",
            request,
            body,
            Some(ProxyTimeout::Total(Duration::from_secs(120))),
            StreamLength::Bounded,
        )
        .await
}

/// Shared helper function to extract dataflow graph from a pipeline's program_info.
///
/// This function encapsulates the common logic for retrieving and validating
/// the dataflow graph from a pipeline's compiled program information.
pub(crate) async fn extract_pipeline_dataflow_graph(
    state: &ServerState,
    tenant_id: TenantId,
    pipeline_name: &str,
) -> Result<feldera_ir::Dataflow, ManagerError> {
    // Get pipeline from database
    let pipeline = state.db.get_pipeline(tenant_id, pipeline_name).await?;

    // Extract dataflow from program_info
    if let Some(program_info_value) = &pipeline.program_info {
        // Parse program_info JSON to extract dataflow field
        match serde_json::from_value::<crate::db::types::program::ProgramInfo>(
            program_info_value.clone(),
        ) {
            Ok(program_info) => {
                if let Some(dataflow) = program_info.dataflow {
                    Ok(dataflow)
                } else {
                    Err(ApiError::ProgramInfoMissesDataflow {
                        pipeline_name: pipeline_name.to_string(),
                    }
                    .into())
                }
            }
            Err(e) => Err(ApiError::InvalidProgramInfo {
                error: e.to_string(),
            }
            .into()),
        }
    } else {
        Err(ApiError::ProgramNotCompiled {
            pipeline_name: pipeline_name.to_string(),
        }
        .into())
    }
}

/// Get Dataflow Graph
///
/// Retrieve the dataflow graph of a pipeline.
/// The dataflow graph is generated during SQL compilation and shows the structure
/// of the compiled SQL program including the Calcite plan and MIR nodes.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Dataflow graph retrieved successfully"
            , content_type = "application/json"
            , body = Object),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist or dataflow graph is not available"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/dataflow_graph")]
pub(crate) async fn get_pipeline_dataflow_graph(
    state: WebData<ServerState>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let dataflow = extract_pipeline_dataflow_graph(&state, *tenant_id, &pipeline_name).await?;
    Ok(HttpResponse::Ok().json(dataflow))
}

/// Initiate rebalancing.
///
/// Initiate immediate rebalancing of the pipeline. Normally rebalancing is initiated automatically
/// when the drift in the size of joined relations exceeds a threshold. This endpoint forces the balancer
/// to reevaluate and apply an optimal partitioning policy regardless of the threshold.
///
/// This operation is a no-op unless the `adaptive_joins` feature is enabled in `dev_tweaks`.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Rebalancing started successfully"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/rebalance")]
pub(crate) async fn post_pipeline_rebalance(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::POST,
            "rebalance",
            "",
            Some(Duration::from_secs(120)),
            None,
        )
        .await
}

/// Initiate compaction.
///
/// Initiate immediate compaction of the pipeline's state.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Compaction started successfully"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/start_compaction")]
pub(crate) async fn post_pipeline_start_compaction(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::POST,
            "start_compaction",
            "",
            Some(Duration::from_secs(120)),
            None,
        )
        .await
}

/// Sync Checkpoints To S3
///
/// Syncs latest checkpoints to the object store configured in pipeline config.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = ACCEPTED
            , description = "Checkpoint sync to object store initiated"
            , body = CheckpointSyncResponse),
        (status = NOT_FOUND
            , description = "No checkpoints found"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/checkpoint/sync")]
pub(crate) async fn sync_checkpoint(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    #[cfg(not(feature = "feldera-enterprise"))]
    {
        let _ = (state, tenant_id, path.into_inner(), request);
        Err(CommonError::EnterpriseFeature {
            feature: "checkpoint".to_string(),
        }
        .into())
    }

    #[cfg(feature = "feldera-enterprise")]
    {
        let pipeline_name = path.into_inner();
        state
            .runner
            .forward_http_request_to_pipeline_by_name(
                _client.as_ref(),
                *tenant_id,
                &pipeline_name,
                Method::POST,
                "checkpoint/sync",
                request.query_string(),
                Some(Duration::from_secs(120)),
                None,
            )
            .await
    }
}

/// Checkpoint Now
///
/// Initiates checkpoint for a running or paused pipeline.
///
/// Returns a checkpoint sequence number that can be used with `/checkpoint_status` to
/// determine when the checkpoint has completed.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Checkpoint initiated"
            , body = CheckpointResponse),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/checkpoint")]
pub(crate) async fn checkpoint_pipeline(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    #[cfg(not(feature = "feldera-enterprise"))]
    {
        let _ = (state, tenant_id, path.into_inner(), request);
        Err(CommonError::EnterpriseFeature {
            feature: "checkpoint".to_string(),
        }
        .into())
    }

    #[cfg(feature = "feldera-enterprise")]
    {
        let pipeline_name = path.into_inner();
        state
            .runner
            .forward_http_request_to_pipeline_by_name(
                _client.as_ref(),
                *tenant_id,
                &pipeline_name,
                Method::POST,
                "checkpoint",
                request.query_string(),
                Some(Duration::from_secs(120)),
                None,
            )
            .await
    }
}

/// Get Checkpoint Status
///
/// Retrieve status of checkpoint activity in a pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("incarnation_uuid" = Option<Uuid>, Query, description = "Incarnation UUID returned by the `POST checkpoint` request this status check is for. If given and it does not match the pipeline's current incarnation, the pipeline process has restarted since the checkpoint was requested and the response is a 400 error rather than a status."),
    ),
    responses(
        (status = OK
         , description = "Checkpoint status retrieved successfully"
         , content_type = "application/json"
         , body = CheckpointStatus),
        (status = BAD_REQUEST
            , description = "The given `incarnation_uuid` does not match the pipeline's \
                              current incarnation (error code `IncarnationUuidMismatch`): \
                              the pipeline process has restarted since the checkpoint was \
                              requested"
            , body = ErrorResponse),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/checkpoint_status")]
pub(crate) async fn get_checkpoint_status(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let result = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "checkpoint_status",
            request.query_string(),
            None,
            None,
        )
        .await;
    state
        .db
        .increment_notify_counter(*tenant_id, &pipeline_name)
        .await?;
    result
}

/// Get Checkpoint Sync Status
///
/// Retrieve status of checkpoint sync activity in a pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("incarnation_uuid" = Option<Uuid>, Query, description = "Incarnation UUID returned by the `POST checkpoint/sync` request this status check is for. If given and it does not match the pipeline's current incarnation, the pipeline process has restarted since the sync was requested and the response is a 400 error rather than a status."),
    ),
    responses(
        (status = OK
         , description = "Checkpoint sync status retrieved successfully"
         , content_type = "application/json"
         , body = CheckpointSyncStatus),
        (status = BAD_REQUEST
            , description = "The given `incarnation_uuid` does not match the pipeline's \
                              current incarnation (error code `IncarnationUuidMismatch`): \
                              the pipeline process has restarted since the sync was requested"
            , body = ErrorResponse),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/checkpoint/sync_status")]
pub(crate) async fn get_checkpoint_sync_status(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "checkpoint/sync_status",
            request.query_string(),
            None,
            None,
        )
        .await
}

/// Get the checkpoints for a pipeline
///
/// Retrieve the current checkpoints made by a pipeline.
///
/// **Stability note**: for multihost pipelines, this endpoint returns the
/// combined checkpoint list from all hosts.  The shape of this response may
/// change in a future release.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
         , description = "Checkpoints retrieved successfully. \
                          For multihost pipelines the list contains entries \
                          from all hosts; the shape of this response may \
                          change in a future release."
         , content_type = "application/json"
         , body = Vec<CheckpointMetadata>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/checkpoints")]
pub(crate) async fn get_checkpoints(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let result = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "checkpoints",
            request.query_string(),
            None,
            None,
        )
        .await;
    state
        .db
        .increment_notify_counter(*tenant_id, &pipeline_name)
        .await?;
    result
}

/// List checkpoints in remote object storage
///
/// Retrieve the list of checkpoints available in the configured remote object
/// storage (e.g., S3).  Requires the pipeline to be running with a sync
/// storage configuration.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
         , description = "Remote checkpoints retrieved successfully."
         , content_type = "application/json"
         , body = Vec<RemoteCheckpoint>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/checkpoints/remote")]
pub(crate) async fn get_remote_checkpoints(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "checkpoints/remote",
            request.query_string(),
            None,
            None,
        )
        .await
}

/// Start a Samply profile
///
/// Profile the pipeline using the Samply profiler for the next `duration_secs` seconds.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        SamplyProfileParams,
    ),
    responses(
        (status = ACCEPTED, description = "Started profiling the pipeline with the Samply tool"),
        (status = BAD_REQUEST
            , description = "`duration_secs` is not from 1 to 300 (error code `InvalidParam`)"
            , body = ErrorResponse),
        (status = CONFLICT
            , description = "Samply profile collection is already in progress"
            , body = ErrorResponse),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[post("/pipelines/{pipeline_name}/samply_profile")]
pub(crate) async fn start_samply_profile(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    _query: web::Query<SamplyProfileParams>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_http_request_to_pipeline_by_name(
            _client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::POST,
            "samply_profile",
            request.query_string(),
            None,
            None,
        )
        .await
}

/// Get Samply Profile
///
/// Retrieve the last samply profile of a pipeline, regardless of whether profiling is currently in progress.
/// If ?latest parameter is specified and Samply profile collection is in progress, returns HTTP 204 with Retry-After header.
/// If ?latest parameter is specified and no Samply profile was collected, returns HTTP 204 without Retry-After header.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        SamplyProfileGetParams,
    ),
    responses(
        // Note: This endpoint may also return 204 No Content when latest=true and
        // there is no profile to download yet, but progenitor can only handle
        // one success response type, so it's not documented here.
        (status = OK
            , description = "Samply profile as a gzip containing the profile that can be inspected by the samply tool. Note: if latest=true, may return 204 No Content: with Retry-After header if profiling is in progress, without it if no profile was collected."
            , content_type = "application/gzip"
            , body = Vec<u8>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "No samply profile exists for the pipeline, create one by calling `POST /pipelines/{pipeline_name}/samply_profile?duration_secs=30`"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/samply_profile")]
pub(crate) async fn get_pipeline_samply_profile(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    body: web::Payload,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            "samply_profile",
            request,
            body,
            Some(ProxyTimeout::Total(Duration::MAX)),
            StreamLength::Bounded,
        )
        .await
}

/// Get Heap Profile
///
/// Retrieve the heap profile of a running or paused pipeline.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Heap usage profile as a gzipped protobuf that can be inspected by the pprof tool"
            , content_type = "application/protobuf"
            , body = Vec<u8>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Getting a heap profile is not supported on this platform"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[get("/pipelines/{pipeline_name}/heap_profile")]
pub(crate) async fn get_pipeline_heap_profile(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    // Streamed, like the circuit profiles
    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            "heap_profile",
            request,
            body,
            Some(ProxyTimeout::Total(Duration::from_secs(120))),
            StreamLength::Bounded,
        )
        .await
}

/// Pause Pipeline
///
/// Requests the pipeline to pause, which it will do asynchronously.
///
/// Progress should be monitored by polling the pipeline `GET` endpoints.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = ACCEPTED
            , description = "Action is accepted and is being performed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse
            , example = json!(examples::error_illegal_pipeline_action())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/pause")]
pub(crate) async fn post_pipeline_pause(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "pause",
            "",
            None,
            None,
        )
        .await?;
    state
        .db
        .increment_notify_counter(*tenant_id, &pipeline_name)
        .await?;

    if response.status() == StatusCode::ACCEPTED {
        info!(
            pipeline = %pipeline_name,
            pipeline_id = "N/A",
            tenant = %tenant_id.0,
            "Accepted action: pausing pipeline"
        );
    }
    Ok(response)
}

/// Resume Pipeline
///
/// Requests the pipeline to resume, which it will do asynchronously.
///
/// Progress should be monitored by polling the pipeline `GET` endpoints.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name")
    ),
    responses(
        (status = ACCEPTED
            , description = "Action is accepted and is being performed"),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Action could not be performed"
            , body = ErrorResponse
            , example = json!(examples::error_illegal_pipeline_action())),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/resume")]
pub(crate) async fn post_pipeline_resume(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "start", // For backward compatibility this is not changed
            "",
            None,
            None,
        )
        .await?;
    state
        .db
        .increment_notify_counter(*tenant_id, &pipeline_name)
        .await?;

    if response.status() == StatusCode::ACCEPTED {
        info!(
            pipeline = %pipeline_name,
            pipeline_id = "N/A",
            tenant = %tenant_id.0,
            "Accepted action: resuming pipeline"
        );
    }
    Ok(response)
}

/// Activate Standby Pipeline
///
/// Requests the pipeline to activate if it is currently in standby mode, which it will do
/// asynchronously.
///
/// Progress should be monitored by polling the pipeline `GET` endpoints.
///
/// This endpoint is only applicable when the pipeline is configured to start
/// from object store and started as standby.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ActivateParams,
    ),
    responses(
        (status = ACCEPTED
            , description = "Pipeline activation initiated"
            , content_type = "application/json"
            , body = String),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/activate")]
pub(crate) async fn post_pipeline_activate(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    _query: web::Query<ActivateParams>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    #[cfg(not(feature = "feldera-enterprise"))]
    {
        let _ = (state, tenant_id, path.into_inner(), request);
        Err(CommonError::EnterpriseFeature {
            feature: "start from object store (S3)".to_string(),
        }
        .into())
    }

    #[cfg(feature = "feldera-enterprise")]
    {
        let pipeline_name = path.into_inner();
        let response = state
            .runner
            .forward_http_request_to_pipeline_by_name(
                _client.as_ref(),
                *tenant_id,
                &pipeline_name,
                Method::POST,
                "activate",
                request.query_string(),
                None,
                None,
            )
            .await?;
        state
            .db
            .increment_notify_counter(*tenant_id, &pipeline_name)
            .await?;

        if response.status() == StatusCode::ACCEPTED {
            info!(
                pipeline = %pipeline_name,
                pipeline_id = "N/A",
                tenant = %tenant_id.0,
                "Accepted action: activating pipeline"
            );
        }
        Ok(response)
    }
}

/// Approve Bootstrap
///
/// Approves the pipeline to proceed with bootstrapping.
///
/// This endpoint is used when a pipeline has been started with
/// `bootstrap_policy=await_approval`, it is resuming from an existing checkpoint,
/// but the pipeline has been modified since the checkpoint was made and is
/// currently in the `AwaitingApproval` state awaiting user approval to proceed
/// with bootstrapping.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ApproveParameters,
    ),
    responses(
        (status = OK
            , description = "Bootstrap approved"
            , content_type = "application/json"
            , body = String),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Bootstrap options are mutually inconsistent"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/approve")]
pub(crate) async fn post_pipeline_approve(
    state: WebData<ServerState>,
    _client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    query: web::Query<ApproveParameters>,
) -> Result<HttpResponse, ManagerError> {
    {
        let pipeline_name = path.into_inner();
        let ApproveParameters {
            silent_bootstrap,
            concurrent_bootstrap,
        } = query.into_inner();
        BootstrapConfig {
            bootstrap_policy: None,
            silent_bootstrap,
            concurrent_bootstrap,
        }
        .validate()
        .map_err(|reason| ApiError::InvalidBootstrapConfig { reason })?;
        let mut approve_query = Vec::new();
        if silent_bootstrap {
            approve_query.push("silent_bootstrap=true");
        }
        if concurrent_bootstrap {
            approve_query.push("concurrent_bootstrap=true");
        }
        let approve_query = approve_query.join("&");
        let response = state
            .runner
            .forward_http_request_to_pipeline_by_name(
                _client.as_ref(),
                *tenant_id,
                &pipeline_name,
                Method::POST,
                "approve",
                &approve_query,
                None,
                None,
            )
            .await?;
        state
            .db
            .increment_notify_counter(*tenant_id, &pipeline_name)
            .await?;

        if response.status() == StatusCode::ACCEPTED {
            info!(
                pipeline = %pipeline_name,
                pipeline_id = "N/A",
                tenant = %tenant_id.0,
                "Accepted action: approved pipeline bootstrapping"
            );
        }
        Ok(response)
    }
}

/// Check if the request is a WebSocket upgrade request.
fn request_is_websocket(request: &HttpRequest) -> bool {
    request
        .headers()
        .get(header::CONNECTION)
        .and_then(|val| val.to_str().ok())
        .is_some_and(|conn| conn.to_ascii_lowercase().contains("upgrade"))
        && request
            .headers()
            .get(header::UPGRADE)
            .and_then(|val| val.to_str().ok())
            .is_some_and(|upgrade| upgrade.eq_ignore_ascii_case("websocket"))
}

/// Execute Ad-hoc SQL
///
/// Execute ad-hoc SQL in a running or paused pipeline.
///
/// The evaluation is not incremental.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("sql" = String, Query, description = "SQL query to execute"),
        ("format" = AdHocResultFormat, Query, description = "Input data format, e.g., 'text', 'json' or 'parquet'"),
    ),
    responses(
        (status = OK
            , description = "Ad-hoc SQL query result"
            , content_type = "text/plain"
            , body = Vec<u8>),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "Invalid SQL query"
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[get("/pipelines/{pipeline_name}/query")]
pub(crate) async fn pipeline_adhoc_sql(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();
    if request_is_websocket(&request) {
        state
            .runner
            .forward_websocket_request_to_pipeline_by_name(
                client.as_ref(),
                *tenant_id,
                &pipeline_name,
                "query",
                request,
                body,
            )
            .await
    } else {
        state
            .runner
            .forward_streaming_http_request_to_pipeline_by_name(
                client.as_ref(),
                *tenant_id,
                &pipeline_name,
                "query",
                request,
                body,
                Some(ProxyTimeout::Total(Duration::MAX)),
                StreamLength::Bounded,
            )
            .await
    }
}

/// Get Completion Token
///
/// Generate a completion token for an input connector.
///
/// Returns a token that can be passed to the `/completion_status` endpoint
/// to check whether the pipeline has finished processing all inputs received from the
/// connector before the token was generated.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("table_name" = String, Path,
            description = "SQL table name. Unquoted SQL names have to be capitalized. Quoted SQL names have to exactly match the case from the SQL program."),
        ("connector_name" = String, Path, description = "Unique input connector name")
    ),
    responses(
        (status = OK
            , description = "Completion token that can be passed to the '/completion_status' endpoint."
            , content_type = "application/json"
            , body = CompletionTokenResponse),
        (status = NOT_FOUND
            , description = "Specified pipeline, table, or connector does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors"
)]
#[get(
    "/pipelines/{pipeline_name}/tables/{table_name}/connectors/{connector_name}/completion_token"
)]
pub(crate) async fn completion_token(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<(String, String, String)>,
) -> Result<HttpResponse, ManagerError> {
    // Parse the URL path parameters
    let (pipeline_name, table_name, connector_name) = path.into_inner();

    let actual_table_name = SqlIdentifier::from(&table_name).name();
    let endpoint_name = format!("{actual_table_name}.{connector_name}");
    let encoded_endpoint_name: String = urlencoding::encode(&endpoint_name).to_string();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            &format!("input_endpoints/{encoded_endpoint_name}/completion_token"),
            "",
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Check Completion Status
///
/// Check the status of a completion token returned by the `/ingress` or `/completion_token`
/// endpoint.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        ("token" = String, Query, description = "Completion token returned by the '/ingress' or '/completion_status' endpoint."),
    ),
    responses(
        (status = OK
            , description = "The pipeline has finished processing inputs associated with the provided completion token."
            , content_type = "application/json"
            , body = CompletionStatusResponse),
        (status = ACCEPTED
            , description = "The pipeline is still processing inputs associated with the provided completion token."
            , content_type = "application/json"
            , body = CompletionStatusResponse),
        (status = GONE
            , description = "Completion token was created by a previous incarnation of the pipeline and is not valid for the current incarnation. This indicates that the pipeline was suspended and resumed from a checkpoint or restarted after a failure."
            , body = ErrorResponse,
        ),
        (status = NOT_FOUND
            , description = "Pipeline with that name does not exist"
            , body = ErrorResponse
            , example = json!(examples::error_unknown_pipeline_name())),
        (status = BAD_REQUEST
            , description = "An invalid completion token was provided"
            , body = ErrorResponse,
        ),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Input Connectors"
)]
#[get("/pipelines/{pipeline_name}/completion_status")]
pub(crate) async fn completion_status(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::GET,
            "completion_status",
            request.query_string(),
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Begin Transaction
///
/// Start a new transaction.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    responses(
        (status = OK
            , description = "Transaction successfully started."
            , content_type = "application/json"
            , body = StartTransactionResponse),
        (status = CONFLICT
            , description = "Another transaction is already in progress."
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/start_transaction")]
pub(crate) async fn start_transaction(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::POST,
            "start_transaction",
            request.query_string(),
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Commit Transaction
///
/// Commit the current transaction.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
        CommitTransactionParams,
    ),
    responses(
        (status = OK
            , description = "Commit operation initiated."
            , content_type = "application/json"),
        (status = BAD_REQUEST
            , description = "The given `incarnation_uuid` does not match the pipeline's \
                              current incarnation (error code `IncarnationUuidMismatch`): \
                              the pipeline process has restarted since the transaction started"
            , body = ErrorResponse),
        (status = CONFLICT
            , description = "Another transaction is already in progress, or `transaction_id` is not the transaction that the API started."
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , body = ErrorResponse
            , examples(
                ("Pipeline is not deployed" = (value = json!(examples::error_pipeline_interaction_not_deployed()))),
                ("Pipeline is currently unavailable" = (value = json!(examples::error_pipeline_interaction_currently_unavailable()))),
                ("Disconnected during response" = (value = json!(examples::error_pipeline_interaction_disconnected()))),
                ("Connection failed" = (value = json!(examples::error_pipeline_interaction_connect_failed()))),
                ("Response timeout" = (value = json!(examples::error_pipeline_interaction_timeout())))
            )
        ),
        (status = INTERNAL_SERVER_ERROR, body = ErrorResponse),
    ),
    tag = "Pipeline Lifecycle"
)]
#[post("/pipelines/{pipeline_name}/commit_transaction")]
pub(crate) async fn commit_transaction(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    // Forward the action request to the pipeline
    let response = state
        .runner
        .forward_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            Method::POST,
            "commit_transaction",
            request.query_string(),
            None,
            None,
        )
        .await?;

    Ok(response)
}

/// Advance Clock
///
/// Moves `NOW()` forward by a specified amount. Returns the
/// current clock time of the circuit.
///
/// Requires `dev_tweaks.now_http_driven = true` on the pipeline.
///
/// Forward-only: `delta_ms` is `u64`, so negative bodies are rejected at
/// JSON parse time.  `delta_ms = null` or omitted advances by one
/// `clock_resolution`.  Non-zero values round up to the next
/// `clock_resolution` boundary, so a sub-resolution delta still moves
/// the clock by one full tick.
///
/// The returned `now_ms` is the value the worker will emit on its next
/// pipeline step; queries against materialized views may observe the
/// previous `NOW()` until that step completes.  Callers that need
/// read-after-write semantics should poll the view.
#[utoipa::path(
    context_path = "/v0",
    security(("JSON web token (JWT) or API key" = [])),
    params(
        ("pipeline_name" = String, Path, description = "Unique pipeline name"),
    ),
    request_body(
        content = ClockAdvanceRequest,
        content_type = "application/json",
        description = "Milliseconds to add to NOW(); zero reads the current value, null/omitted: advance by one clock_resolution."),
    responses(
        (status = OK
            , description = "Clock advanced successfully; body contains the new NOW()."
            , content_type = "application/json"
            , body = ClockAdvanceResponse),
        (status = BAD_REQUEST
            , description = "Clock not in http-driven mode, or malformed body."
            , body = ErrorResponse),
        (status = SERVICE_UNAVAILABLE
            , description = "Pipeline is not running."
            , body = ErrorResponse),
    ),
    tag = "Metrics & Debugging"
)]
#[post("/pipelines/{pipeline_name}/clock/advance")]
pub(crate) async fn clock_advance(
    state: WebData<ServerState>,
    client: WebData<awc::Client>,
    tenant_id: ReqData<TenantId>,
    path: web::Path<String>,
    request: HttpRequest,
    body: web::Payload,
) -> Result<HttpResponse, ManagerError> {
    let pipeline_name = path.into_inner();

    state
        .runner
        .forward_streaming_http_request_to_pipeline_by_name(
            client.as_ref(),
            *tenant_id,
            &pipeline_name,
            "clock/advance",
            request,
            body,
            None,
            StreamLength::Bounded,
        )
        .await
}
