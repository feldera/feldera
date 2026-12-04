//! ClickHouse output connector.
//!
//! Writes each change to an indexed view as one row of a `ReplacingMergeTree`
//! table, through `INSERT ... FORMAT ArrowStream` (or `JSONEachRow`) on the
//! ClickHouse HTTP interface. An insert or upsert writes the new row with the
//! delete flag 0; a delete writes the old row with the delete flag 1. All rows
//! of one output batch share one version, which is higher than the version of
//! the batch before it, so ClickHouse keeps the latest row for each key.
//!
//! A batch with many rows becomes several INSERTs. Up to `threads` threads
//! each encode one range of the batch's keys, of at least
//! `max_rows_per_insert` rows, and up to `max_concurrent_inserts`
//! INSERTs of each thread run while it encodes the next one. This is safe
//! because a batch has at most one row per key. The connector waits for all
//! INSERTs of a batch before the batch ends.

use std::io::Write as _;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result as AnyResult, anyhow, bail};
use arrow::array::{ArrayRef, RecordBatch, UInt8Array, UInt64Array};
use arrow::datatypes::{DataType, Field as ArrowField, Schema, SchemaRef};
use arrow::ipc::writer::StreamWriter;
use bytes::Bytes;
use feldera_adapterlib::transport::{OutputBatchType, OutputEndpointCallbacks, Step};
use feldera_storage::tokio::TOKIO;
use feldera_types::format::json::JsonFlavor;
use feldera_types::program_schema::{Relation, SqlIdentifier};
use feldera_types::transport::clickhouse::{ClickHouseInsertFormat, ClickHouseWriterConfig};
use reqwest::{StatusCode, Url};
use serde::Deserialize;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info_span, warn};

use crate::catalog::{ArrowRowSink, RecordFormat, SerBatchReader, SerCursor, SerKeyRange};
use crate::controller::{ControllerInner, EndpointId};
use crate::format::parquet::{
    ArrowSchemaOptions, default_arrow_serde_config, relation_to_arrow_fields,
};
use crate::format::{Encoder, OutputConsumer};
use crate::transport::OutputEndpoint;
use crate::util::{IndexedOperationType, indexed_operation_type};
use crate::{ControllerError, ensure_default_crypto_provider};

use super::{qualified_table, quote_identifier, with_credentials};

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// Settings that every INSERT sends. `best_effort` parses the timestamp
/// formats that Feldera writes, with or without a time zone offset.
const INSERT_SETTINGS: &[(&str, &str)] = &[("date_time_input_format", "best_effort")];

/// Version for a new batch: the current time in nanoseconds, or one more than
/// the previous version if the clock has not moved forward.
pub(super) fn next_version(previous: u64) -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos() as u64);
    now.max(previous + 1)
}

/// ClickHouse HTTP client for one table.
struct ClickHouseClient {
    config: ClickHouseWriterConfig,
    client: reqwest::Client,
    base_url: Url,
    shutdown: CancellationToken,
}

#[derive(Deserialize)]
struct ColumnRow {
    name: String,
    #[serde(rename = "type")]
    column_type: String,
}

#[derive(Deserialize)]
struct EngineRow {
    engine: String,
}

/// Outcome of one HTTP request to ClickHouse.
enum RequestError {
    /// The request may succeed if sent again.
    Transient(anyhow::Error),
    /// The request will fail again.
    Permanent(anyhow::Error),
}

impl ClickHouseClient {
    fn new(config: &ClickHouseWriterConfig, shutdown: CancellationToken) -> AnyResult<Self> {
        ensure_default_crypto_provider();
        let base_url =
            Url::parse(&config.url).with_context(|| format!("invalid url '{}'", config.url))?;
        let client = reqwest::Client::builder()
            .build()
            .context("failed to create HTTP client")?;
        Ok(Self {
            config: config.clone(),
            client,
            base_url,
            shutdown,
        })
    }

    fn qualified_table(&self) -> String {
        qualified_table(&self.config.database, &self.config.table)
    }

    /// Sends `query` with `params` as URL parameters. A request with a `body`
    /// is a POST; one without is a GET, which ClickHouse runs read-only.
    async fn request(
        &self,
        query: &str,
        params: &[(&str, &str)],
        body: Option<Bytes>,
    ) -> Result<String, RequestError> {
        let mut url = self.base_url.clone();
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("query", query);
            for (k, v) in params {
                pairs.append_pair(k, v);
            }
        }
        let request = match body {
            Some(body) => self.client.post(url).body(body),
            None => self.client.get(url),
        };
        let request = with_credentials(request, &self.config.user, self.config.password.as_deref());

        let response = request
            .send()
            .await
            .map_err(|e| RequestError::Transient(anyhow!(e).context("HTTP request failed")))?;
        let status = response.status();
        let text = response
            .text()
            .await
            .map_err(|e| RequestError::Transient(anyhow!(e).context("failed to read response")))?;
        if status.is_success() {
            Ok(text)
        } else {
            let error = anyhow!("ClickHouse returned {status}: {}", text.trim());
            if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
                Err(RequestError::Transient(error))
            } else {
                Err(RequestError::Permanent(error))
            }
        }
    }

    /// Sends a request, and retries a transient failure up to
    /// `config.max_retries` times. Returns the response body and the number
    /// of retries.
    async fn request_with_retries(
        &self,
        query: &str,
        params: &[(&str, &str)],
        body: Option<Bytes>,
    ) -> AnyResult<(String, u64)> {
        let mut backoff = INITIAL_BACKOFF;
        let mut retries = 0u64;
        loop {
            match self.request(query, params, body.clone()).await {
                Ok(text) => return Ok((text, retries)),
                Err(RequestError::Permanent(e)) => return Err(e),
                Err(RequestError::Transient(e)) => {
                    if self
                        .config
                        .max_retries
                        .is_some_and(|max| retries >= max as u64)
                    {
                        return Err(e.context(format!("giving up after {retries} retries")));
                    }
                    warn!(
                        table = %self.config.table,
                        "clickhouse: request failed, retrying in {backoff:?}: {e:#}"
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = self.shutdown.cancelled() => {
                            return Err(e.context("pipeline is shutting down"));
                        }
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    retries += 1;
                }
            }
        }
    }

    /// Checks that the table exists and has every column the connector writes,
    /// and warns if its engine does not apply versions and deletes.
    async fn validate_table(&self, value_schema: &Relation) -> AnyResult<()> {
        let params = [
            ("param_database", self.config.database.as_str()),
            ("param_table", self.config.table.as_str()),
        ];
        let (text, _) = self
            .request_with_retries(
                "SELECT engine FROM system.tables \
                 WHERE database = {database:String} AND name = {table:String} \
                 FORMAT JSONEachRow",
                &params,
                None,
            )
            .await?;
        let Some(line) = text.lines().next() else {
            bail!("table {} does not exist", self.qualified_table());
        };
        let engine: EngineRow = serde_json::from_str(line)?;
        if !engine.engine.ends_with("ReplacingMergeTree") {
            warn!(
                table = %self.config.table,
                "clickhouse: table {} uses engine {}, which ignores '{}' and '{}'; \
                 use ReplacingMergeTree({}, {}) to apply updates and deletes",
                self.qualified_table(),
                engine.engine,
                self.config.version_column,
                self.config.is_deleted_column,
                self.config.version_column,
                self.config.is_deleted_column,
            );
        }

        let (text, _) = self
            .request_with_retries(
                "SELECT name, type FROM system.columns \
                 WHERE database = {database:String} AND table = {table:String} \
                 FORMAT JSONEachRow",
                &params,
                None,
            )
            .await?;
        let columns = text
            .lines()
            .map(serde_json::from_str::<ColumnRow>)
            .collect::<Result<Vec<_>, _>>()?;
        let column_type = |name: &str| {
            columns
                .iter()
                .find(|c| c.name == name)
                .map(|c| c.column_type.as_str())
        };

        let missing = value_schema
            .fields
            .iter()
            .map(|f| f.name.name())
            .filter(|name| column_type(name).is_none())
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            bail!(
                "table {} has no column for view column(s) {}",
                self.qualified_table(),
                missing.join(", ")
            );
        }

        for (option, name, allowed) in [
            (
                "version_column",
                &self.config.version_column,
                &["UInt64", "UInt128", "UInt256"][..],
            ),
            (
                "is_deleted_column",
                &self.config.is_deleted_column,
                &["UInt8"][..],
            ),
        ] {
            match column_type(name) {
                None => bail!(
                    "table {} has no column '{name}' ({option})",
                    self.qualified_table()
                ),
                Some(t) if !allowed.contains(&t) => bail!(
                    "column '{name}' ({option}) of table {} has type {t}; expected {}",
                    self.qualified_table(),
                    allowed.join(" or ")
                ),
                Some(_) => {}
            }
        }
        Ok(())
    }
}

/// Rows of the INSERT being encoded.
enum Chunk {
    /// JSONEachRow lines, each with the version and the delete flag.
    Json(Vec<u8>),
    /// Rows in the view's Arrow schema, and the delete flag of each row.
    Arrow {
        rows: Box<dyn ArrowRowSink>,
        is_deleted: Vec<u8>,
    },
}

pub struct ClickHouseOutputEndpoint {
    endpoint_id: EndpointId,
    endpoint_name: String,
    config: ClickHouseWriterConfig,
    controller: Weak<ControllerInner>,
    client: Arc<ClickHouseClient>,
    key_schema: Relation,
    value_schema: Relation,
    /// `INSERT INTO <table> (<columns>) FORMAT <format>`.
    insert_query: Arc<str>,
    insert_params: Arc<Vec<(String, String)>>,
    /// Arrow schema of the view's columns, and of an INSERT body: the view's
    /// columns, the version, and the delete flag.
    row_schema: SchemaRef,
    insert_schema: SchemaRef,
    /// Version of the rows in the current batch.
    version: u64,
    /// First INSERT of the current batch that failed.
    pub(super) error: Option<anyhow::Error>,
    /// Rows and bytes written in the current batch.
    pub(super) batch_rows: usize,
    batch_bytes: usize,
    records_written: Arc<AtomicU64>,
}

impl ClickHouseOutputEndpoint {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &ClickHouseWriterConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        shutdown: CancellationToken,
        is_index: bool,
    ) -> Result<Self, ControllerError> {
        let invalid_config = |e: &dyn std::fmt::Display| {
            ControllerError::invalid_transport_configuration(endpoint_name, &e.to_string())
        };
        config.validate().map_err(|e| invalid_config(&e))?;

        if !is_index || key_schema.is_none() {
            return Err(ControllerError::not_supported(
                "ClickHouse output connector requires the view to have a unique key. Please specify the `index` property in the connector configuration. For more details, see: https://docs.feldera.com/connectors/unique_keys",
            ));
        }

        for name in [&config.version_column, &config.is_deleted_column] {
            if value_schema.fields.iter().any(|f| &f.name.name() == name) {
                return Err(invalid_config(&format!(
                    "view {} has a column named '{name}', which the connector uses for its \
                     version or delete flag; set 'version_column' or 'is_deleted_column' to \
                     a different name",
                    value_schema.name.sql_name()
                )));
            }
        }

        let client = ClickHouseClient::new(config, shutdown).map_err(|e| invalid_config(&e))?;
        TOKIO
            .block_on(client.validate_table(value_schema))
            .map_err(|e| ControllerError::output_transport_error(endpoint_name, true, e))?;

        let columns = value_schema
            .fields
            .iter()
            .map(|f| f.name.name())
            .chain([
                config.version_column.clone(),
                config.is_deleted_column.clone(),
            ])
            .map(|name| quote_identifier(&name))
            .collect::<Vec<_>>()
            .join(", ");
        let format = match config.format {
            ClickHouseInsertFormat::Arrow => "ArrowStream",
            ClickHouseInsertFormat::Json => "JSONEachRow",
        };
        let insert_query = format!(
            "INSERT INTO {} ({columns}) FORMAT {format}",
            client.qualified_table()
        );
        let insert_params = INSERT_SETTINGS
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .chain(config.settings.clone())
            .collect();

        let row_schema = Arc::new(Schema::new(relation_to_arrow_fields(
            &value_schema.fields,
            ArrowSchemaOptions::new(false),
        )));
        let mut insert_fields = row_schema.fields().to_vec();
        insert_fields.push(Arc::new(ArrowField::new(
            &config.version_column,
            DataType::UInt64,
            false,
        )));
        insert_fields.push(Arc::new(ArrowField::new(
            &config.is_deleted_column,
            DataType::UInt8,
            false,
        )));

        let records_written = Arc::new(AtomicU64::new(0));
        if let Some(controller) = controller.upgrade() {
            controller
                .status
                .register_batch_progress_counter(&endpoint_id, records_written.clone());
        }

        Ok(Self {
            endpoint_id,
            endpoint_name: endpoint_name.to_string(),
            config: config.clone(),
            controller,
            client: Arc::new(client),
            key_schema: key_schema.clone().unwrap(),
            value_schema: value_schema.clone(),
            insert_query: insert_query.into(),
            insert_params: Arc::new(insert_params),
            row_schema,
            insert_schema: Arc::new(Schema::new(insert_fields)),
            version: 0,
            error: None,
            batch_rows: 0,
            batch_bytes: 0,
            records_written,
        })
    }

    fn view_name(&self) -> &SqlIdentifier {
        &self.value_schema.name
    }

    fn index_name(&self) -> &SqlIdentifier {
        &self.key_schema.name
    }

    fn report_error(&self, fatal: bool, error: anyhow::Error) {
        if let Some(controller) = self.controller.upgrade() {
            controller.output_transport_error(
                self.endpoint_id,
                &self.endpoint_name,
                fatal,
                error,
                None,
            );
        } else {
            warn!(endpoint = %self.endpoint_name, "clickhouse: {error:#}");
        }
    }
}

/// Encodes one range of the keys of a batch on one thread, and runs the
/// INSERTs of the range.
struct RangeWriter<'a> {
    endpoint: &'a ClickHouseOutputEndpoint,
    /// Rows in the chunk being encoded.
    chunk_rows: usize,
    /// INSERTs that have not finished.
    inserts: JoinSet<AnyResult<(usize, usize)>>,
    /// Rows and bytes written.
    rows: usize,
    bytes: usize,
    /// First INSERT that failed.
    insert_error: Option<anyhow::Error>,
}

impl<'a> RangeWriter<'a> {
    fn new(endpoint: &'a ClickHouseOutputEndpoint) -> Self {
        Self {
            endpoint,
            chunk_rows: 0,
            inserts: JoinSet::new(),
            rows: 0,
            bytes: 0,
            insert_error: None,
        }
    }

    /// Encodes the rows of `range`, and waits for all of its INSERTs. Returns
    /// the error that stopped the encoding, if any.
    fn write(&mut self, range: &dyn SerKeyRange) -> AnyResult<()> {
        let _span = info_span!(
            "clickhouse_output",
            endpoint = &*self.endpoint.endpoint_name,
            table = &*self.endpoint.config.table,
        )
        .entered();
        let result = self.encode(range);
        while !self.inserts.is_empty() {
            self.join_next();
        }
        result
    }

    fn encode(&mut self, range: &dyn SerKeyRange) -> AnyResult<()> {
        let mut cursor = range.cursor()?;
        let mut chunk = match self.endpoint.config.format {
            ClickHouseInsertFormat::Arrow => Chunk::Arrow {
                rows: cursor.arrow_sink(self.endpoint.row_schema.clone())?,
                is_deleted: Vec::new(),
            },
            ClickHouseInsertFormat::Json => Chunk::Json(Vec::new()),
        };
        // A range that fails part way does not send the rest of its rows.
        self.encode_cursor(cursor.as_mut(), &mut chunk)?;
        self.send(&mut chunk)
    }

    /// Appends the row under the cursor, with the version and delete flag, and
    /// sends the chunk when it is full.
    fn push_row(
        &mut self,
        cursor: &mut dyn SerCursor,
        chunk: &mut Chunk,
        is_deleted: bool,
    ) -> AnyResult<()> {
        let full = match chunk {
            Chunk::Json(buffer) => {
                let start = buffer.len();
                cursor.serialize_val(buffer)?;
                if buffer.pop() != Some(b'}') {
                    bail!("serialized row does not end in '}}'");
                }
                if buffer.len() > start + 1 {
                    buffer.push(b',');
                }
                writeln!(
                    buffer,
                    "{}:{},{}:{}}}",
                    serde_json::to_string(&self.endpoint.config.version_column)?,
                    self.endpoint.version,
                    serde_json::to_string(&self.endpoint.config.is_deleted_column)?,
                    is_deleted as u8
                )?;
                buffer.len() >= self.endpoint.config.max_buffer_size_bytes
            }
            Chunk::Arrow {
                rows,
                is_deleted: flags,
            } => {
                cursor.append_val_to_arrow(rows.as_mut())?;
                flags.push(is_deleted as u8);
                false
            }
        };
        self.chunk_rows += 1;
        if full || self.chunk_rows >= self.endpoint.config.max_rows_per_insert {
            self.send(chunk)?;
        }
        Ok(())
    }

    fn encode_cursor(&mut self, cursor: &mut dyn SerCursor, chunk: &mut Chunk) -> AnyResult<()> {
        while cursor.key_valid() {
            let op = match indexed_operation_type(
                self.endpoint.view_name(),
                self.endpoint.index_name(),
                cursor,
            ) {
                Ok(op) => op,
                Err(e) => {
                    if let Some(controller) = self.endpoint.controller.upgrade() {
                        controller.output_transport_error(
                            self.endpoint.endpoint_id,
                            &self.endpoint.endpoint_name,
                            false,
                            e,
                            Some("clickhouse_uniqueness_violation"),
                        );
                    }
                    None
                }
            };

            if let Some(op) = op {
                cursor.rewind_vals();
                match op {
                    IndexedOperationType::Insert => self.push_row(cursor, chunk, false)?,
                    // The old row, so that every column of the deleted row has
                    // its value, including the columns ClickHouse sorts by.
                    IndexedOperationType::Delete => self.push_row(cursor, chunk, true)?,
                    IndexedOperationType::Upsert => {
                        if cursor.weight() < 0 {
                            cursor.step_val();
                        }
                        self.push_row(cursor, chunk, false)?;
                    }
                }
            }
            cursor.step_key()?;
        }
        Ok(())
    }

    /// Starts an INSERT of the rows in `chunk`, and leaves `chunk` empty.
    /// Waits first if `max_concurrent_inserts` INSERTs of this range are
    /// running.
    fn send(&mut self, chunk: &mut Chunk) -> AnyResult<()> {
        let rows = std::mem::take(&mut self.chunk_rows);
        if rows == 0 {
            return Ok(());
        }
        let body = match chunk {
            Chunk::Json(buffer) => Bytes::from(std::mem::take(buffer)),
            Chunk::Arrow {
                rows: sink,
                is_deleted,
            } => {
                let mut columns = sink.finish()?.columns().to_vec();
                columns.push(
                    Arc::new(UInt64Array::from(vec![self.endpoint.version; rows])) as ArrayRef,
                );
                columns.push(Arc::new(UInt8Array::from(std::mem::take(is_deleted))) as ArrayRef);
                let batch = RecordBatch::try_new(self.endpoint.insert_schema.clone(), columns)?;
                let mut buffer = Vec::new();
                let mut writer = StreamWriter::try_new(&mut buffer, &self.endpoint.insert_schema)?;
                writer.write(&batch)?;
                writer.finish()?;
                drop(writer);
                Bytes::from(buffer)
            }
        };

        while self.inserts.len() >= self.endpoint.config.max_concurrent_inserts {
            self.join_next();
        }
        let client = self.endpoint.client.clone();
        let query = self.endpoint.insert_query.clone();
        let params = self.endpoint.insert_params.clone();
        let records_written = self.endpoint.records_written.clone();
        let endpoint_name = self.endpoint.endpoint_name.clone();
        self.inserts.spawn_on(
            async move {
                let params = params
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect::<Vec<_>>();
                let bytes = body.len();
                let start = Instant::now();
                let (_, retries) = client
                    .request_with_retries(&query, &params, Some(body))
                    .await?;
                debug!(
                    endpoint = %endpoint_name,
                    rows,
                    bytes,
                    retries,
                    elapsed_ms = start.elapsed().as_millis(),
                    "clickhouse: inserted rows",
                );
                records_written.fetch_add(rows as u64, Ordering::Relaxed);
                Ok((rows, bytes))
            },
            TOKIO.handle(),
        );
        Ok(())
    }

    /// Waits for one running INSERT of this range to finish.
    fn join_next(&mut self) {
        let Some(result) = TOKIO.block_on(self.inserts.join_next()) else {
            return;
        };
        match result.map_err(anyhow::Error::from).and_then(|r| r) {
            Ok((rows, bytes)) => {
                self.rows += rows;
                self.bytes += bytes;
            }
            Err(error) => {
                self.insert_error.get_or_insert(error);
            }
        }
    }
}

impl OutputConsumer for ClickHouseOutputEndpoint {
    fn max_buffer_size_bytes(&self) -> usize {
        self.config.max_buffer_size_bytes
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {
        self.version = next_version(self.version);
        self.error = None;
        self.batch_rows = 0;
        self.batch_bytes = 0;
        self.records_written.store(0, Ordering::Relaxed);
    }

    fn push_buffer(&mut self, _buffer: &[u8], _num_records: usize) {
        unreachable!("clickhouse integrated endpoint encodes batches via encode(), not push_buffer")
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
        _num_records: usize,
    ) {
        unreachable!("clickhouse integrated endpoint encodes batches via encode(), not push_key")
    }

    fn batch_end(&mut self) {
        // A failed INSERT has exhausted its retries; its rows are not written.
        if let Some(error) = self.error.take() {
            self.report_error(false, error.context("failed to write to ClickHouse"));
        }
        if let Some(controller) = self.controller.upgrade() {
            controller
                .status
                .output_buffer(self.endpoint_id, self.batch_bytes, self.batch_rows);
        }
        self.records_written.store(0, Ordering::Relaxed);
    }
}

impl Encoder for ClickHouseOutputEndpoint {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self
    }

    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let format = match self.config.format {
            ClickHouseInsertFormat::Arrow => {
                RecordFormat::Parquet(default_arrow_serde_config().clone())
            }
            ClickHouseInsertFormat::Json => RecordFormat::Json(JsonFlavor::Default),
        };
        // A range of fewer than `max_rows_per_insert` rows would only make the
        // INSERTs smaller.
        let num_ranges = batch
            .len()
            .div_ceil(self.config.max_rows_per_insert)
            .clamp(1, self.config.threads);
        let ranges = batch.split(num_ranges, format)?;
        let endpoint = &*self;
        let results = std::thread::scope(|scope| {
            let mut writers = ranges.iter().map(|range| {
                move || {
                    let mut writer = RangeWriter::new(endpoint);
                    let result = writer.write(range.as_ref());
                    (result, writer.rows, writer.bytes, writer.insert_error)
                }
            });
            // The first range runs on this thread.
            let first = writers.next();
            let others = writers
                .map(|writer| scope.spawn(writer))
                .collect::<Vec<_>>();
            first
                .map(|writer| writer())
                .into_iter()
                .chain(others.into_iter().map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                }))
                .collect::<Vec<_>>()
        });
        let mut error = Ok(());
        for (result, rows, bytes, insert_error) in results {
            self.batch_rows += rows;
            self.batch_bytes += bytes;
            if let Some(insert_error) = insert_error {
                self.error.get_or_insert(insert_error);
            }
            if error.is_ok() {
                error = result;
            }
        }
        error
    }
}

impl OutputEndpoint for ClickHouseOutputEndpoint {
    fn connect(&mut self, _: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        unreachable!("ClickHouse is an integrated endpoint; connect() is never called")
    }

    fn max_buffer_size_bytes(&self) -> usize {
        self.config.max_buffer_size_bytes
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> AnyResult<()> {
        unreachable!("clickhouse integrated endpoint does not use OutputEndpoint::push_buffer")
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        unreachable!("clickhouse integrated endpoint does not use OutputEndpoint::push_key")
    }

    fn is_fault_tolerant(&self) -> bool {
        false
    }
}
