use crate::controller::ConsistentSnapshot;
use crate::{Controller, PipelineError};
use actix_web::{HttpRequest, HttpResponse, http::header, web::Payload};
use actix_ws::{
    AggregatedMessage, AggregatedMessageStream, CloseCode, CloseReason, Closed,
    Session as WsSession,
};
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::{DFSchema, ParamValues};
use datafusion::execution::SessionState;
use datafusion::logical_expr::{EmptyRelation, Execute, LogicalPlan, Prepare, Statement};
use datafusion::prelude::*;
use datafusion::sql::parser::{DFParserBuilder, Statement as DFStatement};
use datafusion::sql::sqlparser::dialect::dialect_from_str;
use executor::{
    execute_adhoc_stream, hash_query_result, infallible_from_bytestring, stream_arrow_query,
    stream_json_query, stream_parquet_query, stream_text_query,
};
use feldera_types::query::{AdHocResultFormat, AdhocQueryArgs, MAX_WS_FRAME_SIZE};
use futures_util::StreamExt;
use serde_json::json;
use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Instant;
use tracing::{debug, info, warn};

mod executor;
mod format;
pub(crate) mod table;

/// Helper for for closing the websocket session
///
/// Note that adding a `description` to the `CloseReason` is currently
/// buggy <https://github.com/actix/actix-extras/issues/508>
///
/// (It's actually very bad to add it because
/// websocket packets will be corrupted, don't.)
async fn ws_close(ws_session: WsSession, code: CloseCode) {
    let _r = ws_session
        .close(Some(CloseReason {
            code,
            description: None, // Must be None for now!
        }))
        .await;
}

/// Runs the query and sends its result. Returns whether the query ran without an error.
async fn adhoc_query_handler(
    df: DataFrame,
    mut ws_session: WsSession,
    args: AdhocQueryArgs,
) -> Result<bool, Closed> {
    // Set up execution before encoding. Planning and execute-time-setup
    // errors (e.g. selecting from a non-materialized source) surface here;
    // report them on the websocket and close, matching the per-format error
    // handling below.
    let (record_stream, schema) = match execute_adhoc_stream(df).await {
        Ok(stream_and_schema) => stream_and_schema,
        Err(e) => {
            ws_session
                .text(serde_json::to_string(&e).unwrap_or_else(|_| e.to_string()))
                .await?;
            ws_close(ws_session, CloseCode::Error).await;
            return Ok(false);
        }
    };

    match args.format {
        AdHocResultFormat::Text => {
            let mut stream = Box::pin(stream_text_query(record_stream, schema));
            while let Some(res) = stream.next().await {
                match res {
                    Ok(text) => {
                        ws_session.text(text).await?;
                    }
                    Err(e) => {
                        ws_session.text(format!("ERROR: {}", e)).await?;
                        ws_close(ws_session, CloseCode::Error).await;
                        return Ok(false);
                    }
                }
            }
        }
        AdHocResultFormat::Json => {
            let mut stream = Box::pin(stream_json_query(record_stream));
            while let Some(res) = stream.next().await {
                match res {
                    Ok(byte_string) => {
                        ws_session.text(byte_string).await?;
                    }
                    Err(json_err) => {
                        ws_session
                            .text(serde_json::to_string(&json_err).unwrap())
                            .await?;
                        ws_close(ws_session, CloseCode::Error).await;
                        return Ok(false);
                    }
                }
            }
        }
        AdHocResultFormat::ArrowIpc => {
            let mut stream = Box::pin(stream_arrow_query(record_stream, schema));
            while let Some(res) = stream.next().await {
                match res {
                    Ok(bytes) => {
                        ws_session.binary(bytes).await?;
                    }
                    Err(err) => {
                        ws_session
                            .text(
                                serde_json::to_string(&PipelineError::AdHocQueryError {
                                    error: err.to_string(),
                                    df: Some(Box::new(err)),
                                })
                                .unwrap(),
                            )
                            .await?;
                        ws_close(ws_session, CloseCode::Error).await;
                        return Ok(false);
                    }
                }
            }
        }
        AdHocResultFormat::Parquet => {
            let mut stream = Box::pin(stream_parquet_query(record_stream, schema));
            while let Some(res) = stream.next().await {
                match res {
                    Ok(bytes) => ws_session.binary(bytes).await?,
                    Err(err) => {
                        ws_session
                            .text(
                                serde_json::to_string(&PipelineError::AdHocQueryError {
                                    error: err.to_string(),
                                    df: Some(Box::new(err)),
                                })
                                .unwrap(),
                            )
                            .await?;
                        ws_close(ws_session, CloseCode::Error).await;
                        return Ok(false);
                    }
                }
            }
        }
        AdHocResultFormat::Hash => {
            let hash_result = hash_query_result(record_stream, schema).await;
            match hash_result {
                Ok(hash) => {
                    ws_session.text(hash).await?;
                }
                Err(e) => {
                    ws_session
                        .text(serde_json::to_string(&e).unwrap_or(e.to_string()))
                        .await?;
                    ws_close(ws_session, CloseCode::Error).await;
                    return Ok(false);
                }
            }
        }
    }

    Ok(true)
}

/// Reads client messages while a query runs, and answers pings. Returns when the
/// client closes the connection.
async fn wait_for_client_close(stream: &mut AggregatedMessageStream, mut ws_session: WsSession) {
    while let Some(msg) = stream.next().await {
        match msg {
            Ok(AggregatedMessage::Ping(msg)) => {
                if ws_session.pong(&msg).await.is_err() {
                    return;
                }
            }
            Ok(AggregatedMessage::Close(_)) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

pub async fn adhoc_websocket(
    controller: Controller,
    req: HttpRequest,
    stream: Payload,
) -> Result<HttpResponse, PipelineError> {
    let (res, mut ws_session, stream) =
        actix_ws::handle(&req, stream).map_err(|e| PipelineError::AdHocQueryError {
            error: format!("Unable to intialize websocket connection: {}", e),
            df: None,
        })?;
    let mut stream = stream
        .max_frame_size(MAX_WS_FRAME_SIZE)
        .aggregate_continuations()
        .max_continuation_size(4 * MAX_WS_FRAME_SIZE);

    actix_web::rt::spawn(async move {
        while let Some(msg) = stream.next().await {
            match msg {
                Ok(AggregatedMessage::Text(text)) => {
                    let sql_request = text.to_string();
                    let maybe_args = serde_json_path_to_error::from_str::<AdhocQueryArgs>(
                        &sql_request,
                    )
                    .map_err(|e| PipelineError::AdHocQueryError {
                        error: format!("Unable to parse adhoc query from the provided JSON: {}", e),
                        df: None,
                    });

                    match maybe_args {
                        Ok(args) => {
                            let start = Instant::now();
                            // The SQL can hold user data, so only the debug log shows it.
                            info!("ad-hoc query started ({} bytes of SQL)", args.sql.len());
                            debug!("ad-hoc query SQL: {:?}", args.sql);
                            let df = execute_sql(&controller, &args.sql).await;
                            match df {
                                Ok(df) => {
                                    // Run the query and read the socket at the same time. If the
                                    // client closes the socket first, the query future is dropped,
                                    // which cancels the query.
                                    let result = tokio::select! {
                                        result = adhoc_query_handler(df, ws_session.clone(), args) => result,
                                        () = wait_for_client_close(&mut stream, ws_session.clone()) => Err(Closed),
                                    };
                                    let outcome = match result {
                                        Ok(true) => "completed",
                                        Ok(false) => "failed",
                                        Err(Closed) => "stopped, the client closed the connection",
                                    };
                                    info!(
                                        "ad-hoc query {outcome} after {:.3}s",
                                        start.elapsed().as_secs_f64()
                                    );
                                    // Also replies to a close from the client, so the client
                                    // does not wait for the close handshake to time out.
                                    ws_close(ws_session, CloseCode::Normal).await;
                                    return;
                                }
                                Err(e) => {
                                    info!(
                                        "ad-hoc query failed after {:.3}s",
                                        start.elapsed().as_secs_f64()
                                    );
                                    let _r = ws_session
                                        .text(serde_json::to_string(&e).unwrap_or(e.to_string()))
                                        .await;
                                    ws_close(ws_session, CloseCode::Error).await;
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            let _r = ws_session
                                .text(serde_json::to_string(&e).unwrap_or(e.to_string()))
                                .await;
                            ws_close(ws_session, CloseCode::Error).await;
                            return;
                        }
                    }
                }
                Ok(AggregatedMessage::Binary(_)) => {
                    let _r = ws_session
                        .text(json!({
                            "error": "Binary requests are not supported. Please use text messages."
                        }).to_string())
                        .await;
                    ws_close(ws_session, CloseCode::Error).await;
                    break;
                }
                // Keep the pong as an explicit statement: folding a side-effecting
                // `.await` into a match guard ties it to arm order.
                #[allow(clippy::collapsible_match)]
                Ok(AggregatedMessage::Ping(msg)) => {
                    if ws_session.pong(&msg).await.is_err() {
                        break;
                    }
                }
                _ => {}
            }
        }
    });

    Ok(res)
}

pub(crate) fn set_snapshot(session_state: &mut SessionState, snapshot: ConsistentSnapshot) {
    session_state.config_mut().set_extension(snapshot);
}

pub(crate) async fn execute_sql(
    controller: &Controller,
    sql: &str,
) -> Result<DataFrame, PipelineError> {
    let mut state = controller.session_context()?.state();
    set_snapshot(
        &mut state,
        controller
            .latest_consistent_snapshot()
            .await
            .ok_or_else(|| PipelineError::Initializing)?,
    );
    execute_sql_with_state(state, sql).await
}

/// Plan and translate `sql` against `state`, applying `PREPARE`/`EXECUTE`
/// substitution within the scope of a single ad-hoc request.
///
/// Only the final statement returns rows. Earlier statements may be
/// `PREPARE`s or any non-result-producing statement (e.g. `INSERT`),
/// executed for their side effect.
async fn execute_sql_with_state(
    state: SessionState,
    sql: &str,
) -> Result<DataFrame, PipelineError> {
    let mut statements = parse_sql_statements(&state, sql)?;
    if statements.is_empty() {
        return Err(PipelineError::AdHocQueryError {
            error: "no SQL statements were provided".to_string(),
            df: None,
        });
    }

    // Per-request prepared-statement cache. PREPARE/EXECUTE pairs only live
    // for the duration of a single ad-hoc query request, matching the way
    // clients submit them over a single HTTP or WebSocket call.
    let mut prepared: HashMap<String, LogicalPlan> = HashMap::new();
    let sql_options = SQLOptions::new().with_allow_ddl(false);
    let validate_plan = |plan: &LogicalPlan| validate_plan(&sql_options, plan);

    while statements.len() > 1 {
        let stmt = statements.pop_front().unwrap();
        let plan = state.statement_to_plan(stmt).await?;
        match plan {
            LogicalPlan::Statement(Statement::Prepare(Prepare { name, input, .. })) => {
                validate_plan(&input)?;
                prepared.insert(name, (*input).clone());
            }
            LogicalPlan::Statement(Statement::Execute(Execute { name, parameters })) => {
                // `EXECUTE` of a previously-prepared statement, used here
                // for its side effects (e.g. a prepared INSERT).
                let prepared_plan =
                    prepared
                        .remove(&name)
                        .ok_or_else(|| PipelineError::AdHocQueryError {
                            error: format!(
                                "prepared statement '{name}' is not defined in this request"
                            ),
                            df: None,
                        })?;
                let values = execute_parameters_to_scalars(&parameters)?;
                let bound = prepared_plan.replace_params_with_values(&ParamValues::List(values))?;
                validate_plan(&bound)?;
                drain_intermediate_plan(&state, bound).await?;
            }
            other if is_result_producing_plan(&other) => {
                validate_plan(&other)?;
                return Err(PipelineError::AdHocQueryError {
                    error: "only the final statement in a multi-statement \
                            ad-hoc query may return a result set; \
                            move SELECTs to the end or split into \
                            separate requests"
                        .to_string(),
                    df: None,
                });
            }
            other => {
                // Non-result-producing intermediate statement (INSERT,
                // UPDATE, DELETE, EXPLAIN, ...). Execute it for its side
                // effects and discard the per-statement count row.
                validate_plan(&other)?;
                drain_intermediate_plan(&state, other).await?;
            }
        }
    }

    let stmt = statements.pop_front().unwrap();
    let plan = state.statement_to_plan(stmt).await?;

    let final_plan = match plan {
        LogicalPlan::Statement(Statement::Execute(Execute { name, parameters })) => {
            let prepared_plan =
                prepared
                    .remove(&name)
                    .ok_or_else(|| PipelineError::AdHocQueryError {
                        error: format!(
                            "prepared statement '{name}' is not defined in this request, use `prepare stmt; select stmt;` to write the query"
                        ),
                        df: None,
                    })?;
            let values = execute_parameters_to_scalars(&parameters)?;
            prepared_plan.replace_params_with_values(&ParamValues::List(values))?
        }
        LogicalPlan::Statement(Statement::Prepare(Prepare { input, .. })) => {
            // PREPARE with no matching EXECUTE in the same request has no
            // persistent effect. Validate the inner plan for DDL and return
            // an empty result to the client.
            warn!(
                "PREPARE with no matching EXECUTE in the same request has no persistent effect, returning an empty set"
            );
            validate_plan(&input)?;
            LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::empty()),
            })
        }
        other => other,
    };

    validate_plan(&final_plan)?;
    Ok(DataFrame::new(state, final_plan))
}

/// Rejects plans that ad-hoc queries may not run: DDL, and `COPY ... TO`,
/// which writes files on the pipeline host.  `COPY` can also hide inside
/// `EXPLAIN ANALYZE`, so the whole plan tree is searched.
fn validate_plan(sql_options: &SQLOptions, plan: &LogicalPlan) -> Result<(), PipelineError> {
    sql_options.verify_plan(plan)?;
    if plan.exists(|node| Ok(matches!(node, LogicalPlan::Copy(_))))? {
        return Err(PipelineError::AdHocQueryError {
            error: "COPY is not supported in ad-hoc queries".to_string(),
            df: None,
        });
    }
    Ok(())
}

/// True if executing this plan would surface rows to the caller. Used to
/// reject queries like `SELECT; INSERT` where the early `SELECT` would
/// otherwise be silently dropped.
fn is_result_producing_plan(plan: &LogicalPlan) -> bool {
    !matches!(plan, LogicalPlan::Dml(_) | LogicalPlan::Statement(_))
}

/// Execute an intermediate statement for its side effects and drop the
/// resulting batches. INSERTs produce a one-row count; we keep that
/// count out of the response stream so only the request's final
/// statement contributes rows.
async fn drain_intermediate_plan(
    state: &SessionState,
    plan: LogicalPlan,
) -> Result<(), PipelineError> {
    let df = DataFrame::new(state.clone(), plan);
    let _ = df.collect().await?;
    Ok(())
}

/// Convert `EXECUTE` positional parameters to DataFusion's `ScalarAndMetadata`
/// list, rejecting anything that is not a literal value.
fn execute_parameters_to_scalars(params: &[Expr]) -> Result<Vec<ScalarAndMetadata>, PipelineError> {
    params
        .iter()
        .map(|expr| match expr {
            Expr::Literal(value, metadata) => {
                Ok(ScalarAndMetadata::new(value.clone(), metadata.clone()))
            }
            other => Err(PipelineError::AdHocQueryError {
                error: format!(
                    "EXECUTE parameters only support literal values: got {other} instead"
                ),
                df: None,
            }),
        })
        .collect()
}

fn parse_sql_statements(
    state: &SessionState,
    sql: &str,
) -> Result<VecDeque<DFStatement>, PipelineError> {
    let options = state.config_options();
    let dialect_name = &options.sql_parser.dialect;
    let recursion_limit = options.sql_parser.recursion_limit;
    let dialect = dialect_from_str(dialect_name).ok_or_else(|| PipelineError::AdHocQueryError {
        error: format!("unsupported SQL dialect: {dialect_name}"),
        df: None,
    })?;
    let statements = DFParserBuilder::new(sql)
        .with_dialect(dialect.as_ref())
        .with_recursion_limit(recursion_limit.get())
        .build()?
        .parse_statements()
        .map_err(format_parser_error)?;
    Ok(statements)
}

/// Convert a DataFusion error coming out of the SQL parser into a
/// `PipelineError` whose message is the parser's `Display`, not its
/// `Debug` form. The parser already appends the location ("at Line: X,
/// Column: Y") to its messages; preserving that string gives the user
/// something like
///   `sql parser error: Expected: end of statement, found: in at Line: 1, Column: 30`
/// instead of the wrapped
///   `SQL error: ParserError("Expected: ... at Line: 1, Column: 30")`.
///
/// The DataFusion parser may wrap its `DataFusionError::SQL` in a
/// `DataFusionError::Diagnostic`; unwrap that here so the inner parser
/// message reaches the user.
fn format_parser_error(error: datafusion::error::DataFusionError) -> PipelineError {
    use datafusion::error::DataFusionError;
    let inner = match error {
        DataFusionError::Diagnostic(_, inner) => *inner,
        other => other,
    };
    match inner {
        DataFusionError::SQL(parser_err, _) => PipelineError::AdHocQueryError {
            error: parser_err.to_string(),
            df: None,
        },
        other => PipelineError::from(other),
    }
}

/// Stream the result of an ad-hoc query using a HTTP streaming response.
pub(crate) async fn stream_adhoc_result(
    controller: &Controller,
    args: &AdhocQueryArgs,
) -> Result<HttpResponse, PipelineError> {
    let df = execute_sql(controller, &args.sql).await?;

    // Set up execution before committing a response status. Planning and
    // execute-time-setup errors — e.g. selecting from a non-materialized source —
    // surface here and are returned as a regular `PipelineError` (HTTP 400),
    // so the client sees the message rather than a truncated `200 OK` body.
    let (record_stream, schema) = execute_adhoc_stream(df).await?;

    // Once we hand a stream to `.streaming(...)` the `200 OK` status is
    // already yielded, so an error raised *mid-stream* (e.g. "select
    // 1/0;" failing on a later row) can no longer change the status. For
    // text and json we fold such errors into the response body; for arrow
    // and parquet the body is simply terminated (and the manager surfaces a 500).
    match args.format {
        AdHocResultFormat::Text => Ok(HttpResponse::Ok()
            .content_type(mime::TEXT_PLAIN)
            .streaming::<_, Infallible>(infallible_from_bytestring(
                stream_text_query(record_stream, schema),
                |e| format!("ERROR: {}", e).into(),
            ))),
        AdHocResultFormat::Json => Ok(HttpResponse::Ok()
            .content_type(mime::APPLICATION_JSON)
            .streaming::<_, Infallible>(infallible_from_bytestring(
            stream_json_query(record_stream),
            |e| serde_json::to_string(&e).unwrap().into(),
        ))),
        AdHocResultFormat::ArrowIpc => Ok(HttpResponse::Ok()
            .content_type(mime::APPLICATION_OCTET_STREAM)
            .streaming(stream_arrow_query(record_stream, schema))),
        AdHocResultFormat::Parquet => {
            let file_name = format!(
                "results_{}.parquet",
                chrono::Utc::now().format("%Y%m%d_%H%M%S")
            );
            Ok(HttpResponse::Ok()
                .insert_header(header::ContentDisposition::attachment(file_name))
                .content_type(mime::APPLICATION_OCTET_STREAM)
                .streaming(stream_parquet_query(record_stream, schema)))
        }
        AdHocResultFormat::Hash => Ok(HttpResponse::Ok()
            .content_type(mime::TEXT_PLAIN)
            .body(hash_query_result(record_stream, schema).await?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::ScalarValue;
    use datafusion::execution::SessionStateBuilder;

    fn test_state() -> SessionState {
        SessionStateBuilder::new().with_default_features().build()
    }

    #[test]
    fn parses_single_statement() {
        let state = test_state();
        let stmts = parse_sql_statements(&state, "SELECT 1").unwrap();
        assert_eq!(stmts.len(), 1);
    }

    #[test]
    fn trailing_semicolon_parses_as_one_statement() {
        let state = test_state();
        let stmts = parse_sql_statements(&state, "SELECT 1;").unwrap();
        assert_eq!(stmts.len(), 1);
    }

    #[test]
    fn parses_multiple_statements() {
        let state = test_state();
        let stmts = parse_sql_statements(&state, "PREPARE p AS SELECT 1; EXECUTE p").unwrap();
        assert_eq!(stmts.len(), 2);
    }

    #[test]
    fn empty_input_yields_no_statements() {
        let state = test_state();
        let stmts = parse_sql_statements(&state, "   ").unwrap();
        assert!(stmts.is_empty());
    }

    #[test]
    fn invalid_sql_returns_error() {
        let state = test_state();
        assert!(parse_sql_statements(&state, "SELECT * FROM").is_err());
    }

    /// Parser errors must include the line/column of the offending token so
    /// the user can locate the typo without re-reading the query in their
    /// head.
    #[test]
    fn parse_error_message_carries_location() {
        let state = test_state();
        // 'in' is not a valid statement starter here; the parser stops on the
        // token after the column reference, which is at line 1 / column 30.
        let err = parse_sql_statements(&state, "select * from foo where bar = in baz")
            .expect_err("expected a parser error");
        let msg = format!("{err}");
        assert!(
            msg.contains("Line: 1"),
            "missing line number in error message: {msg}"
        );
        assert!(
            msg.contains("Column:"),
            "missing column number in error message: {msg}"
        );
        // The `Debug`-formatted `ParserError("...")` wrapper from earlier
        // versions of the message should be gone.
        assert!(
            !msg.contains("ParserError(\""),
            "raw Debug wrapper leaked into error message: {msg}"
        );
    }

    #[test]
    fn execute_parameters_to_scalars_rejects_non_literal() {
        let expr = Expr::Column(datafusion::common::Column::new_unqualified("foo"));
        assert!(execute_parameters_to_scalars(&[expr]).is_err());
    }

    #[test]
    fn execute_parameters_to_scalars_accepts_literal() {
        let expr = Expr::Literal(ScalarValue::Int64(Some(42)), None);
        let result = execute_parameters_to_scalars(&[expr]).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].value, ScalarValue::Int64(Some(42)));
    }

    /// A helper that executes a query and returns results.
    async fn collect_rows(state: SessionState, sql: &str) -> Vec<RecordBatch> {
        execute_sql_with_state(state, sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn prepare_then_execute_binds_parameter() {
        let state = test_state();
        let batches = collect_rows(state, "PREPARE p AS SELECT $1 AS x; EXECUTE p(42)").await;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("int64 column");
        assert_eq!(col.value(0), 42);
    }

    #[tokio::test]
    async fn execute_without_prepare_errors() {
        let state = test_state();
        let err = execute_sql_with_state(state, "EXECUTE missing(1)")
            .await
            .unwrap_err();
        assert!(
            format!("{err:?}").contains("not defined"),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn bare_prepare_returns_empty_relation() {
        let state = test_state();
        let batches = collect_rows(state, "PREPARE p AS SELECT 1").await;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
    }

    /// `COPY ... TO` writes a file on the pipeline host, so it is rejected
    /// in every position, including inside `EXPLAIN ANALYZE`, and the file
    /// is never written.
    #[tokio::test]
    async fn copy_to_is_rejected() {
        let tempdir = tempfile::TempDir::new().unwrap();
        let path = tempdir.path().join("out.csv");
        let copy = format!("COPY (SELECT 1 AS c) TO '{}' STORED AS CSV", path.display());
        for sql in [
            copy.clone(),
            format!("{copy}; SELECT 1"),
            format!("EXPLAIN ANALYZE {copy}"),
        ] {
            let result = match execute_sql_with_state(test_state(), &sql).await {
                Ok(df) => df.collect().await.map(|_| ()).map_err(PipelineError::from),
                Err(error) => Err(error),
            };
            let error = result.expect_err(&format!("{sql} was accepted"));
            assert!(
                error.to_string().contains("COPY is not supported"),
                "{sql}: {error}"
            );
            assert!(!path.exists(), "{sql} wrote {}", path.display());
        }
    }

    /// An intermediate `SELECT` (or any other result-producing statement)
    /// must be rejected: only one result set comes back per request, so
    /// executing the earlier SELECT silently would discard its rows.
    #[tokio::test]
    async fn intermediate_select_is_rejected() {
        let state = test_state();
        let err = execute_sql_with_state(state, "SELECT 1; SELECT 2")
            .await
            .unwrap_err();
        let msg = format!("{err}");
        assert!(msg.contains("final statement"), "unexpected error: {msg}");
    }

    /// Multiple `INSERT`s followed by a `SELECT` must execute in order,
    /// committing each insert's side effect, and only surface the final
    /// `SELECT`'s rows.
    #[tokio::test]
    async fn intermediate_inserts_run_and_final_select_returns_rows() {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use std::sync::Arc;

        // Register a writable in-memory table so DML executes for real.
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mem = MemTable::try_new(schema.clone(), vec![vec![]]).unwrap();
        let ctx = SessionContext::new_with_state(test_state());
        ctx.register_table("t", Arc::new(mem)).unwrap();
        let state = ctx.state();

        let batches = collect_rows(
            state,
            "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2); \
             SELECT SUM(x) AS s FROM t",
        )
        .await;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
        let col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 column");
        assert_eq!(col.value(0), 3);
    }

    /// A trailing `INSERT` (no final SELECT) must still execute, and
    /// the final statement's count row is surfaced as today.
    #[tokio::test]
    async fn final_insert_returns_count() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let mem = MemTable::try_new(schema.clone(), vec![vec![]]).unwrap();
        let ctx = SessionContext::new_with_state(test_state());
        ctx.register_table("t", Arc::new(mem)).unwrap();
        let state = ctx.state();

        let batches = collect_rows(
            state,
            "INSERT INTO t VALUES (10); INSERT INTO t VALUES (20)",
        )
        .await;
        // The final INSERT yields a single-row count batch; check only
        // that one row came back.
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1);
    }

    /// Ad-hoc queries can take apart VARIANT columns with the JSON function
    /// family from `datafusion-functions-json`. VARIANT values reach
    /// DataFusion as JSON-encoded Utf8 strings; the in-memory table below
    /// stands in for a materialized table with a VARIANT column.
    ///
    /// The state must come from `create_session_context`, which registers
    /// the functions; the plain `test_state()` used elsewhere in this
    /// module does not have them.
    #[tokio::test]
    async fn json_functions_work_in_adhoc_queries() {
        use datafusion::arrow::array::{Array, Int64Array, StringArray};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use feldera_adapterlib::utils::datafusion::{create_runtime_env, create_session_context};
        use feldera_types::config::{PipelineConfig, RuntimeConfig};

        // Tripwire: stock DataFusion does not know these functions; they
        // must come from the registration in `create_session_context`. If
        // this starts failing, DataFusion gained native JSON functions and
        // the `datafusion-functions-json` dependency may be redundant.
        let err = execute_sql_with_state(test_state(), "SELECT json_get_str('{}', 'a')")
            .await
            .expect_err("stock DataFusion should not provide json_get_str");
        assert!(
            format!("{err}").contains("json_get_str"),
            "unexpected error: {err}"
        );

        let config = PipelineConfig {
            global: RuntimeConfig {
                workers: 1,
                ..Default::default()
            },
            multihost: None,
            name: None,
            given_name: None,
            storage_config: None,
            secrets_dir: None,
            inputs: Default::default(),
            outputs: Default::default(),
            program_ir: None,
        };
        let runtime_env = create_runtime_env(&config).unwrap();
        let ctx = create_session_context(&config, runtime_env);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    Some(r#"{"name":"Bob","scores":[8,10],"active":true}"#),
                    Some(r#"{"name":"Ann","scores":[3],"extra":{"x":5}}"#),
                    None,
                ])),
            ],
        )
        .unwrap();
        let mem = MemTable::try_new(schema, vec![vec![batch]]).unwrap();
        ctx.register_table("t", Arc::new(mem)).unwrap();

        // Typed getters in the projection. A missing key ('scores' has one
        // element in row 2; indexes are 0-based) and a NULL document both
        // yield NULL.
        let batches = collect_rows(
            ctx.state(),
            "SELECT json_get_str(val, 'name') AS name, \
             json_get_int(val, 'scores', 1) AS second_score \
             FROM t ORDER BY id",
        )
        .await;
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        assert_eq!(names.value(0), "Bob");
        assert_eq!(names.value(1), "Ann");
        assert!(names.is_null(2));
        let scores = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 column");
        assert_eq!(scores.value(0), 10);
        assert!(scores.is_null(1));
        assert!(scores.is_null(2));

        // JSON predicates filter on document contents.
        for (query, expected_id) in [
            ("SELECT id FROM t WHERE json_contains(val, 'extra')", 2),
            (
                "SELECT id FROM t WHERE json_get_bool(val, 'active') = TRUE",
                1,
            ),
        ] {
            let batches = collect_rows(ctx.state(), query).await;
            let ids = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("int64 column");
            assert_eq!(ids.len(), 1, "query: {query}");
            assert_eq!(ids.value(0), expected_id, "query: {query}");
        }

        // The `->>` operator and casting `json_get` to a concrete type.
        let batches = collect_rows(
            ctx.state(),
            "SELECT val->>'name' AS name, \
             CAST(json_get(val, 'scores', 0) AS BIGINT) AS first_score \
             FROM t WHERE json_get_str(val, 'name') = 'Bob'",
        )
        .await;
        let names = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("string column");
        assert_eq!(names.value(0), "Bob");
        let scores = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 column");
        assert_eq!(scores.value(0), 8);
    }

    /// Selecting from a non-materialized source fails during *physical
    /// planning* — when the scan node is built — not during scan execution.
    /// `execute_adhoc_stream` must surface that as an `Err`, letting the HTTP
    /// handler return a non-2xx status before committing a `200 OK` whose body
    /// would otherwise be silently truncated. This is what gives the HTTP
    /// transport the same up-front error visibility the WebSocket transport
    /// already has.
    ///
    /// The check deliberately lives in `TableProvider::scan` rather than in
    /// `ExecutionPlan::execute`: a scan node is executed lazily, and only
    /// runs at stream-setup time when it sits near the plan root. `SELECT *`
    /// executes its scan eagerly, but a query that wraps the scan — e.g.
    /// `SELECT COUNT(*)` — defers the leaf's `execute` to the first poll,
    /// long after the response status is committed. Both shapes are covered
    /// below.
    #[tokio::test]
    async fn non_materialized_select_surfaces_error_before_streaming() {
        use crate::adhoc::table::AdHocTable;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use feldera_types::program_schema::SqlIdentifier;
        use std::collections::BTreeMap;
        use std::sync::Weak;

        // `SELECT *` puts the scan at the plan root; `SELECT COUNT(*)` wraps it
        // in an aggregate that defers the leaf scan's execution. Both must fail
        // up front, during planning, before any result stream is produced.
        for query in ["SELECT * FROM v", "SELECT COUNT(*) AS c FROM v"] {
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
            let ctx = SessionContext::new_with_state(test_state());

            // A view (no input handle) that is *not* materialized.
            let table = Arc::new(AdHocTable::new(
                false, // materialized
                false, // indexed
                Weak::new(),
                None, // input_handle: view, not a base table
                SqlIdentifier::new("v", false),
                schema,
            ));
            ctx.register_table("v", table).unwrap();

            // The scan reads a consistent snapshot from the session config; an
            // empty one suffices because planning fails the materialization
            // check before touching any data.
            let mut state = ctx.state();
            set_snapshot(&mut state, Arc::new(BTreeMap::new()));

            // Logical planning succeeds: the materialization check lives in
            // physical planning (`scan`), reached only by `execute_adhoc_stream`.
            let df = execute_sql_with_state(state, query)
                .await
                .unwrap_or_else(|e| panic!("logical planning `{query}` should succeed: {e}"));

            // The error must surface here, before any response status is set.
            let msg = match execute_adhoc_stream(df).await {
                Ok(_) => panic!("`{query}` over a non-materialized source must fail at setup"),
                Err(e) => format!("{e}"),
            };
            assert!(
                msg.contains("non-materialized"),
                "unexpected error for `{query}`: {msg}"
            );
        }
    }
}
