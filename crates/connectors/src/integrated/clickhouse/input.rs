//! ClickHouse input connector.
//!
//! Reads a snapshot of a ClickHouse table once, with
//! `SELECT <columns> FROM <table> [WHERE <filter>] FORMAT ArrowStream` on the
//! ClickHouse HTTP interface, and then ends its input. The query names the
//! columns of the Feldera table, converts the types that ClickHouse cannot
//! send as Arrow, and the connector casts each Arrow column to the type that
//! Feldera's Arrow parser reads. `num_parsers` threads parse the batches into
//! the table.
//!
//! The connector is fault tolerant (at least once): a checkpoint waits until
//! the snapshot is read, and a pipeline that resumes from it does not read
//! the snapshot again.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver as BatchReceiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;

use anyhow::{Context, Result as AnyResult, anyhow, bail};
use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::compute::cast;
use arrow::datatypes::{Schema, SchemaRef};
use arrow::ipc::reader::StreamDecoder;
use chrono::Utc;
use feldera_adapterlib::catalog::{ArrowStream, InputCollectionHandle};
use feldera_adapterlib::format::{BufferSize, ParseError};
use feldera_adapterlib::utils::arrow_layout::order_columns;
use feldera_storage::tokio::TOKIO;
use feldera_types::config::FtModel;
use feldera_types::program_schema::{Field, Relation, SqlType};
use feldera_types::serde_with_context::serde_config::DecimalFormat;
use feldera_types::serde_with_context::{DateFormat, SqlSerdeConfig};
use feldera_types::transport::clickhouse::ClickHouseReaderConfig;
use reqwest::Url;
use serde_json::{Value as JsonValue, json};
use tokio::sync::watch::{Receiver, Sender, channel};
use tracing::{debug, info};

use super::{qualified_table, quote_identifier, with_credentials};
use crate::format::parquet::{
    ArrowSchemaOptions, default_arrow_serde_config, relation_to_arrow_fields,
};
use crate::transport::{
    InputEndpoint, InputQueue, InputQueueEntry, InputReaderCommand, IntegratedInputEndpoint,
    NonFtInputReaderCommand, Resume,
};
use crate::{
    ControllerError, InputConsumer, InputReader, PipelineState, ensure_default_crypto_provider,
};

/// Settings of the query, which `settings` in the config can override.
/// ClickHouse sends a `String` as Arrow `binary`, because it can hold bytes
/// that are not UTF-8, such as a `VARBINARY` column; the cast to the table's
/// type checks UTF-8 for string columns.
const QUERY_SETTINGS: [(&str, &str); 1] = [("output_format_arrow_string_as_string", "0")];

/// Integrated input connector that reads a snapshot of a ClickHouse table.
pub struct ClickHouseInputEndpoint {
    inner: Arc<Inner>,
}

impl ClickHouseInputEndpoint {
    pub fn new(
        endpoint_name: &str,
        config: &ClickHouseReaderConfig,
        consumer: Box<dyn InputConsumer>,
    ) -> Result<Self, ControllerError> {
        config
            .validate()
            .map_err(|e| ControllerError::invalid_transport_configuration(endpoint_name, &e))?;
        Ok(Self {
            inner: Arc::new(Inner {
                endpoint_name: endpoint_name.to_string(),
                config: config.clone(),
                queue: InputQueue::new(consumer.clone()),
                consumer,
                done: AtomicBool::new(false),
                flushed: AtomicBool::new(false),
                final_reported: AtomicBool::new(false),
                failed: AtomicBool::new(false),
            }),
        })
    }
}

impl InputEndpoint for ClickHouseInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::AtLeastOnce)
    }
}

/// The checkpointed position: whether the snapshot was read.
fn resume_done(resume_info: Option<&JsonValue>) -> bool {
    resume_info
        .and_then(|info| info.get("done"))
        .and_then(JsonValue::as_bool)
        .unwrap_or(false)
}

impl IntegratedInputEndpoint for ClickHouseInputEndpoint {
    fn open(
        self: Box<Self>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<serde_json::Value>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let stream = input_handle
            .handle
            .configure_arrow_deserializer(clickhouse_serde_config())?;
        let query = Query::new(&self.inner.config, &input_handle.schema);
        let (sender, receiver) = channel(PipelineState::Paused);
        let inner = self.inner.clone();
        let resumed_done = resume_done(resume_info.as_ref());
        // Before the first step, so that it does not report the start of the
        // snapshot as the resume position.
        inner.done.store(resumed_done, Ordering::Release);
        thread::Builder::new()
            .name("clickhouse-input".to_string())
            .spawn(move || {
                let result = if resumed_done {
                    inner.skip(receiver)
                } else {
                    inner.read(query, stream, receiver)
                };
                if let Err(e) = result {
                    inner.failed.store(true, Ordering::Release);
                    inner.consumer.error(
                        true,
                        e.context(format!(
                            "error reading from ClickHouse table {}",
                            inner.table()
                        )),
                        None,
                    );
                }
            })
            .context("failed to start the ClickHouse input thread")?;
        Ok(Box::new(ClickHouseInputReader {
            sender,
            inner: self.inner,
        }))
    }
}

struct ClickHouseInputReader {
    sender: Sender<PipelineState>,
    inner: Arc<Inner>,
}

impl InputReader for ClickHouseInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn request(&self, command: InputReaderCommand) {
        match command {
            // The connector never reports a step that it can replay.
            InputReaderCommand::Replay { .. } => {
                self.inner.consumer.replayed(BufferSize::empty(), 0)
            }
            InputReaderCommand::Queue { .. } => self.inner.flush(),
            command => match command.as_nonft().unwrap() {
                NonFtInputReaderCommand::Queue => self.inner.flush(),
                NonFtInputReaderCommand::Transition(state) => drop(self.sender.send_replace(state)),
            },
        }
    }

    fn is_closed(&self) -> bool {
        // As in the Postgres input connector: [Self::request] answers
        // `Queue` itself, so the reader may report closed after its thread
        // exits. It stays open until it reports the step after the snapshot,
        // which clears the checkpoint barrier.
        self.inner.queue.is_empty()
            && self.sender.is_closed()
            && (self.inner.final_reported.load(Ordering::Acquire)
                || self.inner.failed.load(Ordering::Acquire))
    }
}

impl Drop for ClickHouseInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

struct Inner {
    endpoint_name: String,
    config: ClickHouseReaderConfig,
    consumer: Box<dyn InputConsumer>,
    queue: InputQueue,
    /// The whole snapshot is in `queue` (or was flushed from it).
    done: AtomicBool,
    /// Some of the snapshot was flushed to the circuit.
    flushed: AtomicBool,
    /// A step reported the end of the snapshot as the resume position.
    final_reported: AtomicBool,
    failed: AtomicBool,
}

/// Reads dates as days and decimals as significands, not through strings.
/// `order_columns` gives a decimal as its significand when the scale matches.
fn clickhouse_serde_config() -> SqlSerdeConfig {
    default_arrow_serde_config()
        .clone()
        .with_date_format(DateFormat::DaysSinceEpoch)
        .with_decimal_format(DecimalFormat::I128)
}

/// The snapshot query, and the Arrow schema that Feldera's parser reads.
struct Query {
    sql: String,
    schema: SchemaRef,
    fields: Arc<[Field]>,
}

impl Query {
    fn new(config: &ClickHouseReaderConfig, relation: &Relation) -> Self {
        let columns = relation
            .fields
            .iter()
            .map(|field| {
                format!(
                    "{} AS {}",
                    column_expression(field),
                    quote_identifier(&field.name.name())
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let mut sql = format!(
            "SELECT {columns} FROM {}",
            qualified_table(&config.database, &config.table)
        );
        if let Some(filter) = &config.filter {
            sql += &format!(" WHERE {filter}");
        }
        sql += " FORMAT ArrowStream";
        let schema = Arc::new(Schema::new(relation_to_arrow_fields(
            &relation.fields,
            ArrowSchemaOptions::new(false),
        )));
        Self {
            sql,
            schema,
            fields: relation.fields.clone().into(),
        }
    }
}

/// Reads `field`, converting the ClickHouse types that the Arrow format sends
/// as integers (`Date`, `DateTime`) or cannot send (`UUID`).
fn column_expression(field: &Field) -> String {
    let column = quote_identifier(&field.name.name());
    match field.columntype.typ {
        SqlType::Date => format!("toDate32({column})"),
        SqlType::Timestamp | SqlType::TimestampTz => format!("toDateTime64({column}, 6)"),
        SqlType::Uuid => format!("toString({column})"),
        _ => column,
    }
}

/// Casts each column of `batch` to its type in `schema`, which has the same
/// columns in the same order.
fn conform(batch: &RecordBatch, schema: &SchemaRef) -> AnyResult<RecordBatch> {
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| {
            cast(column, field.data_type()).with_context(|| {
                format!(
                    "cannot convert column '{}' from {} to {}",
                    field.name(),
                    column.data_type(),
                    field.data_type()
                )
            })
        })
        .collect::<AnyResult<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

/// Converts a ClickHouse batch for the parser, with its columns in SQL order
/// so that the parser reads them by position, not by name.
fn prepare(batch: &RecordBatch, schema: &SchemaRef, fields: &[Field]) -> AnyResult<RecordBatch> {
    let (batch, by_name) = order_columns(conform(batch, schema)?, fields);
    if let Some(reason) = by_name {
        debug!("reading the records of a batch by field name: {reason}");
    }
    Ok(batch)
}

impl Inner {
    fn table(&self) -> String {
        qualified_table(&self.config.database, &self.config.table)
    }

    /// Flushes queued records. The step is a checkpoint barrier from the
    /// first flushed record until the whole snapshot is flushed; then its
    /// resume position says that the snapshot was read.
    fn flush(&self) {
        self.queue.queue_with_resume(|flushed| {
            if !flushed.is_empty() {
                self.flushed.store(true, Ordering::Release);
            }
            // Read `done` after this flush took its records, then check the
            // queue: once `done` is set, every record is queued.
            let done = self.done.load(Ordering::Acquire);
            Some(if done && self.queue.is_empty() {
                self.final_reported.store(true, Ordering::Release);
                Resume::new_metadata_only(json!({"done": true}), None)
            } else if !self.flushed.load(Ordering::Acquire) {
                Resume::new_metadata_only(json!({"done": false}), None)
            } else {
                Resume::Barrier
            })
        });
    }

    /// Ends the input after the whole snapshot is queued.
    fn finish(&self) {
        // Before the commit, so that the flush that takes the commit reports
        // the end: the connector is not polled again in that transaction.
        self.done.store(true, Ordering::Release);
        if self.config.transaction {
            self.queue.push_entry(
                InputQueueEntry::new_with_aux(Utc::now(), ()).with_commit_transaction(true),
                Vec::new(),
            );
        }
        self.consumer.eoi();
        // A flush before `done` reported a barrier, and a pending checkpoint
        // does not step on its own: ask for the step that reports the end.
        self.consumer.request_step();
    }

    /// Resumes after a checkpoint that has the whole snapshot: ends the input
    /// without reading.
    fn skip(&self, mut state: Receiver<PipelineState>) -> AnyResult<()> {
        if !TOKIO.block_on(wait_running(&mut state)) {
            return Ok(());
        }
        info!(
            "clickhouse {}: {} was read before the checkpoint",
            self.endpoint_name,
            self.table()
        );
        self.done.store(true, Ordering::Release);
        self.consumer.eoi();
        Ok(())
    }

    /// Reads the snapshot, then ends the input.
    fn read(
        self: &Arc<Self>,
        query: Query,
        stream: Box<dyn ArrowStream>,
        mut state: Receiver<PipelineState>,
    ) -> AnyResult<()> {
        if !TOKIO.block_on(wait_running(&mut state)) {
            return Ok(());
        }
        info!(
            "clickhouse {}: reading {}",
            self.endpoint_name,
            self.table()
        );
        if self.config.transaction {
            self.queue.push_entry(
                InputQueueEntry::new_with_aux(Utc::now(), ()).with_start_transaction(Some(Some(
                    format!("clickhouse-{}", self.endpoint_name),
                ))),
                Vec::new(),
            );
        }

        // Parser threads take batches from a bounded channel, so that the
        // download waits for them.
        let (batches, receiver) = sync_channel::<RecordBatch>(self.config.num_parsers * 2);
        let receiver = Arc::new(Mutex::new(receiver));
        let parsers = (0..self.config.num_parsers)
            .map(|i| {
                let inner = self.clone();
                let stream = stream.fork();
                let receiver = receiver.clone();
                let schema = query.schema.clone();
                let fields = query.fields.clone();
                thread::Builder::new()
                    .name(format!("clickhouse-parser-{i}"))
                    .spawn(move || inner.parse(stream, &receiver, &schema, &fields))
            })
            .collect::<Result<Vec<_>, _>>()
            .context("failed to start a parser thread")?;

        let result = TOKIO.block_on(self.download(&query.sql, &batches, &mut state));
        drop(batches);
        for parser in parsers {
            let _ = parser.join();
        }
        let rows = result?;
        info!(
            "clickhouse {}: read {rows} rows from {}",
            self.endpoint_name,
            self.table()
        );
        self.finish();
        Ok(())
    }

    /// Sends the query and passes each Arrow batch of the response to the
    /// parsers. Holds back while the pipeline is paused. Returns the number of
    /// rows.
    async fn download(
        &self,
        sql: &str,
        batches: &SyncSender<RecordBatch>,
        state: &mut Receiver<PipelineState>,
    ) -> AnyResult<u64> {
        ensure_default_crypto_provider();
        let mut url = Url::parse(&self.config.url)
            .with_context(|| format!("invalid url '{}'", self.config.url))?;
        let mut settings =
            BTreeMap::from(QUERY_SETTINGS.map(|(k, v)| (k.to_string(), v.to_string())));
        settings.extend(self.config.settings.clone());
        url.query_pairs_mut().extend_pairs(settings);
        let request = with_credentials(
            reqwest::Client::new().post(url).body(sql.to_string()),
            &self.config.user,
            self.config.password.as_deref(),
        );
        debug!("clickhouse {}: {sql}", self.endpoint_name);
        let mut response = request.send().await.context("HTTP request failed")?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().await.unwrap_or_default();
            bail!("ClickHouse returned {status}: {}", text.trim());
        }

        let mut decoder = StreamDecoder::new();
        let mut rows = 0u64;
        // The connector stops reading while the pipeline is busy or paused.
        // ClickHouse ends the response if it cannot write for `http_send_timeout`.
        while let Some(chunk) = response.chunk().await.context(
            "failed to read the response; if the pipeline held back the connector for longer \
             than ClickHouse's http_send_timeout (30 s by default), set a larger \
             http_send_timeout in the settings profile of the ClickHouse user",
        )? {
            // A query that fails after it started to send data ends the
            // response with ClickHouse's message instead of Arrow data.
            let text = chunk.clone();
            let mut buffer = Buffer::from(chunk);
            while !buffer.is_empty() {
                let batch = decoder.decode(&mut buffer).map_err(|e| {
                    let text = String::from_utf8_lossy(&text);
                    match text.rfind("Code: ") {
                        Some(start) => anyhow!("ClickHouse: {}", text[start..].trim()),
                        None => anyhow!("invalid Arrow data: {e}"),
                    }
                })?;
                let Some(batch) = batch else { continue };
                if !wait_running(state).await {
                    return Ok(rows);
                }
                rows += batch.num_rows() as u64;
                if batches.send(batch).is_err() {
                    bail!("a parser thread stopped");
                }
            }
        }
        decoder.finish().context("the Arrow stream ended early")?;
        Ok(rows)
    }

    /// Parses batches from `receiver` into the table until the download ends.
    fn parse(
        &self,
        mut stream: Box<dyn ArrowStream>,
        receiver: &Mutex<BatchReceiver<RecordBatch>>,
        schema: &SchemaRef,
        fields: &[Field],
    ) {
        loop {
            let Ok(batch) = receiver.lock().unwrap().recv() else {
                return;
            };
            let timestamp = Utc::now();
            let errors = match prepare(&batch, schema, fields)
                .and_then(|batch| stream.insert(&batch, &None))
            {
                Ok(()) => Vec::new(),
                Err(e) => vec![ParseError::bin_envelope_error(
                    format!("error converting rows from ClickHouse: {e:#}"),
                    &[],
                    None,
                )],
            };
            self.queue.push((stream.take_all(), errors), timestamp);
        }
    }
}

/// Waits until the pipeline runs. Returns `false` if it terminated.
async fn wait_running(state: &mut Receiver<PipelineState>) -> bool {
    state
        .wait_for(|state| matches!(state, PipelineState::Running | PipelineState::Terminated))
        .await
        .is_ok_and(|state| *state == PipelineState::Running)
}

#[cfg(test)]
mod tests {
    use feldera_types::program_schema::{ColumnType, Field};

    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::column_expression;
    use super::{ClickHouseReaderConfig, Inner, Query, prepare};
    use crate::transport::{InputQueue, InputQueueEntry};
    use arrow::array::RecordBatch;
    use chrono::Utc;
    use feldera_adapterlib::test::MockInputConsumer;
    use feldera_adapterlib::utils::arrow_layout::has_positional_fields;

    /// A snapshot connector for table `t` whose earlier steps flushed records.
    fn reading(transaction: bool) -> (Inner, MockInputConsumer) {
        let config = serde_json::from_value(serde_json::json!({
            "url": "http://localhost:8123", "table": "t", "transaction": transaction
        }))
        .unwrap();
        let consumer = MockInputConsumer::new();
        let inner = Inner {
            endpoint_name: "t.snapshot".to_string(),
            config,
            consumer: Box::new(consumer.clone()),
            queue: InputQueue::new(Box::new(consumer.clone())),
            done: AtomicBool::new(false),
            flushed: AtomicBool::new(true),
            final_reported: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        };
        (inner, consumer)
    }

    fn reported_barrier(consumer: &MockInputConsumer) -> bool {
        consumer.state().last_resume.as_ref().unwrap().is_barrier()
    }

    /// A step that flushed the last records before the snapshot ended
    /// reports a barrier; the connector asks for the step that reports the
    /// end, which a pending checkpoint waits for.
    #[test]
    fn asks_for_a_step_to_report_the_end() {
        let (inner, consumer) = reading(false);
        inner.flush();
        assert!(reported_barrier(&consumer));

        inner.finish();
        assert_eq!(consumer.state().n_step_requests, 1);
        inner.flush();
        assert!(!reported_barrier(&consumer));
        assert!(inner.final_reported.load(Ordering::Acquire));
    }

    /// The snapshot ends while a step flushes its last records: that step
    /// takes the commit and reports the end, because the controller does not
    /// poll the connector again in that transaction.
    #[test]
    fn commit_step_reports_the_end() {
        let (inner, consumer) = reading(true);
        let inner = Arc::new(inner);
        inner.queue.push_entry(
            InputQueueEntry::new_with_aux(Utc::now(), ())
                .with_start_transaction(Some(Some("t".to_string()))),
            Vec::new(),
        );
        inner.flush();
        assert!(consumer.state().transaction_in_progress);
        assert!(reported_barrier(&consumer));

        let finishing = inner.clone();
        consumer.state().on_flush = Some(Box::new(move || finishing.finish()));
        inner.flush();
        assert!(!consumer.state().transaction_in_progress);
        assert!(!reported_barrier(&consumer));
    }

    /// The parser reads a snapshot batch by position.
    #[test]
    fn snapshot_batches_are_read_by_position() {
        let relation = crate::test::relations::every_type("t");
        let config: ClickHouseReaderConfig = serde_json::from_value(
            serde_json::json!({"url": "http://localhost:8123", "table": "t"}),
        )
        .unwrap();
        let query = Query::new(&config, &relation);
        let empty = RecordBatch::new_empty(query.schema.clone());
        let batch = prepare(&empty, &query.schema, &query.fields).unwrap();
        assert!(has_positional_fields(batch.schema_ref()));
    }

    #[test]
    fn converts_types_arrow_cannot_send() {
        let expression = |columntype| column_expression(&Field::new("c".into(), columntype));
        assert_eq!(expression(ColumnType::date(false)), "toDate32(`c`)");
        assert_eq!(
            expression(ColumnType::timestamp(true)),
            "toDateTime64(`c`, 6)"
        );
        assert_eq!(expression(ColumnType::uuid(false)), "toString(`c`)");
        assert_eq!(expression(ColumnType::bigint(false)), "`c`");
    }
}
