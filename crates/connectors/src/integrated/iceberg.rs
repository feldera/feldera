//! Iceberg output connector: one snapshot of CDC rows per output batch.

use crate::catalog::{SerBatchReader, SerKeyRange};
use crate::controller::{ControllerInner, EndpointId};
use crate::integrated::change_log::{ChangeLog, FillError};
use crate::transport::Step;
use crate::{
    ControllerError, Encoder, OutputConsumer, OutputEndpoint, OutputEndpointCallbacks, RecordFormat,
};
use anyhow::{Result as AnyResult, anyhow};
use chrono::Utc;
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_adapterlib::transport::OutputBatchType;
use feldera_iceberg::{
    DataFile, IcebergSink, Layout, PendingCommit, SinkError, iceberg_output_serde_config,
};
use feldera_storage::tokio::TOKIO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::error::debug_detail;
use feldera_types::program_schema::Relation;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::transport::iceberg::IcebergWriterConfig;
use std::cmp::min;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use tokio::task::JoinSet;
use tokio::time::{Duration, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, info, info_span, warn};

/// Rows that each thread encodes at a time.
const CHUNK_SIZE: usize = 100_000;

/// Open retries, and time, when `max_retries` is unset. Bounded: connector health is not
/// visible while the pipeline initializes.
const DEFAULT_OPEN_RETRIES: u32 = 10;
const DEFAULT_OPEN_TIME: Duration = Duration::from_secs(5 * 60);

const MAX_BACKOFF: Duration = Duration::from_secs(10);

struct Inner {
    redactor: Arc<SecretRedactor>,
    endpoint_id: EndpointId,
    endpoint_name: String,
    config: IcebergWriterConfig,
    sink: IcebergSink,
    key_schema: Option<Relation>,
    value_schema: Relation,
    is_index: bool,
    controller: Weak<ControllerInner>,
    /// Progress metric: rows written in the current batch.
    records_written: Arc<AtomicU64>,
    /// Cancels writes, commits, and retry waits.
    shutdown: CancellationToken,
    /// Uniqueness violations reported, for tests.
    #[cfg(any(test, feature = "testing"))]
    violations: AtomicU64,
    /// Every health reported, for tests.
    #[cfg(any(test, feature = "testing"))]
    health_log: std::sync::Mutex<Vec<ConnectorHealth>>,
}

pub struct IcebergOutputEndpoint {
    inner: Arc<Inner>,
    threads: usize,
}

impl IcebergOutputEndpoint {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &IcebergWriterConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        shutdown: CancellationToken,
        continue_previous_state: bool,
        is_index: bool,
        output_buffered: bool,
        redactor: Arc<SecretRedactor>,
    ) -> Result<Self, ControllerError> {
        Self::check_config(endpoint_name, config, is_index, &redactor)?;
        if !output_buffered {
            warn!(
                "iceberg {endpoint_name}: without 'enable_output_buffer', each step with output \
                 adds a snapshot, and a table with many snapshots is slow to read and to commit \
                 to. See https://docs.feldera.com/connectors#configuring-the-output-buffer"
            );
        }
        // iceberg-rust never renews `rest.token`, even with `rest.credential`.
        if config.rest_catalog_config.token.is_some() {
            warn!(
                "iceberg {endpoint_name}: 'rest.token' is never renewed, so the connector stops \
                 writing when it expires. Use 'rest.credential' without 'rest.token' instead"
            );
        }

        // Panic safety: block_on() panics if called from a tokio async context.
        // new() is called from sync controller code (connect_output), so this is fine.
        let sink = TOKIO
            .block_on(open(
                endpoint_name,
                config,
                value_schema,
                continue_previous_state,
                &shutdown,
            ))
            .map_err(|e| {
                ControllerError::output_transport_error(
                    endpoint_name,
                    true,
                    anyhow::Error::new(ConnectorDiagnostic::from_anyhow(
                        anyhow!(
                            "error creating or opening Iceberg table '{}': {e:#}",
                            config.table_name
                        ),
                        &redactor,
                    )),
                )
            })?;

        Ok(Self::with_sink(
            endpoint_id,
            endpoint_name,
            config,
            key_schema,
            value_schema,
            controller,
            shutdown,
            is_index,
            sink,
            redactor,
        ))
    }

    fn check_config(
        endpoint_name: &str,
        config: &IcebergWriterConfig,
        is_index: bool,
        redactor: &SecretRedactor,
    ) -> Result<(), ControllerError> {
        config.validate().map_err(|e| {
            ControllerError::invalid_transport_configuration(
                endpoint_name,
                ConnectorDiagnostic::from_anyhow(anyhow!(e), redactor).message(),
            )
        })?;
        if config.threads.unwrap_or(1) > 1 && !is_index {
            return Err(ControllerError::invalid_transport_configuration(
                endpoint_name,
                ConnectorDiagnostic::fixed(
                    "Parallel writes (threads > 1) require the view to have a unique key to \
                 ensure correct ordering of inserts and deletes. Please specify the `index` \
                 property in the connector configuration. For more details, see: \
                 https://docs.feldera.com/connectors/unique_keys",
                )
                .message(),
            ));
        }
        Ok(())
    }

    /// Endpoint over an open `sink`.
    #[allow(clippy::too_many_arguments)]
    fn with_sink(
        endpoint_id: EndpointId,
        endpoint_name: &str,
        config: &IcebergWriterConfig,
        key_schema: &Option<Relation>,
        value_schema: &Relation,
        controller: Weak<ControllerInner>,
        shutdown: CancellationToken,
        is_index: bool,
        sink: IcebergSink,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        let inner = Arc::new(Inner {
            redactor,
            endpoint_id,
            endpoint_name: endpoint_name.to_string(),
            config: config.clone(),
            sink,
            key_schema: key_schema.clone(),
            value_schema: value_schema.clone(),
            is_index,
            controller,
            records_written: Arc::new(AtomicU64::new(0)),
            shutdown,
            #[cfg(any(test, feature = "testing"))]
            violations: AtomicU64::new(0),
            #[cfg(any(test, feature = "testing"))]
            health_log: Default::default(),
        });
        // add_output() has already been called, so the metrics slot exists.
        if let Some(controller) = inner.controller.upgrade() {
            controller
                .status
                .register_batch_progress_counter(&inner.endpoint_id, inner.records_written.clone());
        }
        Self {
            threads: config.threads.unwrap_or(1),
            inner,
        }
    }
}

/// Opens or creates the table, retrying transient errors.
async fn open(
    endpoint_name: &str,
    config: &IcebergWriterConfig,
    relation: &Relation,
    resume: bool,
    shutdown: &CancellationToken,
) -> AnyResult<IcebergSink> {
    let max_retries = config.max_retries.unwrap_or(DEFAULT_OPEN_RETRIES);
    let mut retries = 0;
    let mut last_error = None;
    // One id for all attempts, so that an attempt finds a table that an earlier one created.
    let create_id = uuid::Uuid::new_v4().to_string();
    let attempts = async {
        let mut backoff = Duration::from_secs(1);
        loop {
            match IcebergSink::open(config, relation, resume, &create_id).await {
                Ok(sink) => {
                    info!(
                        "iceberg {endpoint_name}: opened Iceberg table '{}'",
                        config.table_name
                    );
                    return Ok(sink);
                }
                Err(SinkError::Transient(e)) if retries < max_retries => {
                    retries += 1;
                    // The catalog can name the object it failed to read: `debug` only.
                    warn!(
                        "iceberg {endpoint_name}: error creating or opening Iceberg table '{}' \
                         (attempt {retries}, retrying in {backoff:?}); the error text is in the \
                         log at the debug level",
                        config.table_name
                    );
                    debug!(
                        "iceberg {endpoint_name}: {}",
                        debug_detail(&format!("{e:#}"))
                    );
                    last_error = Some(e);
                    sleep(backoff).await;
                    backoff = min(backoff * 2, MAX_BACKOFF);
                }
                Err(e) => return Err(e.into_inner()),
            }
        }
    };
    // An attempt that the catalog never answers takes the full catalog request timeout.
    let bounded = async {
        match config.max_retries {
            Some(_) => Ok(attempts.await),
            None => timeout(DEFAULT_OPEN_TIME, attempts).await,
        }
    };
    match shutdown.run_until_cancelled(bounded).await {
        None => Err(anyhow!("the pipeline is shutting down")),
        Some(Ok(result)) => result,
        Some(Err(_)) => Err(anyhow!(
            "the table did not open in {DEFAULT_OPEN_TIME:?}: {:#}",
            last_error.unwrap_or_else(|| anyhow!("the catalog did not answer"))
        )),
    }
}

impl Inner {
    fn set_health(&self, health: ConnectorHealth) {
        #[cfg(any(test, feature = "testing"))]
        {
            self.health_log.lock().unwrap().push(health.clone());
        }
        if let Some(controller) = self.controller.upgrade() {
            controller.update_output_connector_health(self.endpoint_id, health);
        }
    }

    /// The health when the connector does not retry: after a batch commits, and after it gives
    /// up a batch, which is an error.
    fn health(&self) -> ConnectorHealth {
        ConnectorHealth::healthy()
    }

    /// Unhealthy with `message`, while the connector retries.
    fn retry_health(&self, message: &str) -> ConnectorHealth {
        ConnectorHealth::unhealthy(message)
    }

    /// The error for a batch given up.  It loses the batch, so the caller reports it as an
    /// error, and the health does not change.
    fn give_up(&self, e: SinkError) -> anyhow::Error {
        anyhow!("gave up the batch: {:#}", e.into_inner())
    }

    /// Retries transient errors, up to `max_retries`. The connector is unhealthy meanwhile, and
    /// healthy again when it stops retrying, whether or not the operation succeeded.
    async fn retry<T>(
        &self,
        description: &str,
        mut operation: impl AsyncFnMut() -> Result<T, SinkError>,
    ) -> Result<T, SinkError> {
        let mut retries = 0;
        let mut backoff = Duration::from_secs(1);
        loop {
            match operation().await {
                Ok(result) => {
                    if retries > 0 {
                        self.set_health(self.health());
                        info!(
                            "iceberg {}: {description} succeeded after {retries} retries",
                            self.endpoint_name
                        );
                    }
                    return Ok(result);
                }
                Err(SinkError::Transient(e))
                    if self.config.max_retries.is_none_or(|max| retries < max) =>
                {
                    retries += 1;
                    let message = format!(
                        "{description} failed (attempt {retries}, retrying in {backoff:?}): {e:#}"
                    );
                    self.set_health(self.retry_health(&message));
                    // The error text can quote a data file path, so it goes to `debug`.
                    warn!(
                        "iceberg {}: {description} failed (attempt {retries}, retrying in \
                         {backoff:?}); the error text is in the log at the debug level",
                        self.endpoint_name
                    );
                    debug!(
                        "iceberg {}: {}",
                        self.endpoint_name,
                        debug_detail(&self.redactor.redact(&message))
                    );
                    sleep(backoff).await;
                    backoff = min(backoff * 2, MAX_BACKOFF);
                }
                Err(e) => {
                    if retries > 0 {
                        // The connector no longer retries.  The caller reports the lost
                        // batch as an error.
                        self.set_health(self.health());
                    }
                    return Err(match e {
                        SinkError::Transient(e) => SinkError::Transient(anyhow!(
                            "{description} failed after {retries} retries: {e:#}"
                        )),
                        e => e,
                    });
                }
            }
        }
    }

    /// Writes and commits `batch`. The caller owns `tasks`, to stop them on shutdown.
    async fn write_and_commit(
        self: &Arc<Self>,
        tasks: &mut RangeTasks,
        batch: Arc<dyn SerBatchReader>,
        threads: usize,
        micros: i64,
    ) -> AnyResult<()> {
        let mut earlier: Option<PendingCommit> = None;
        let mut rewrites = 0;
        // Report uniqueness violations until a write of the batch completes. A write that
        // failed part way can report one twice, but none is lost.
        let mut reported = false;
        loop {
            let written = self
                .retry("writing Iceberg data files", async || {
                    let written = self.write(tasks, &batch, threads, micros, !reported).await;
                    reported |= written.is_ok();
                    written
                })
                .await
                .map_err(|e| self.give_up(e))?;
            let Some((layout, files, num_rows)) = written else {
                return Ok(());
            };
            let mut pending = match earlier.take() {
                Some(earlier) => earlier.rewritten(&layout, files),
                None => self.sink.prepare(&layout, files),
            };
            let num_bytes = pending.num_bytes() as usize;

            let committed = self
                .retry("committing to the Iceberg table", async || {
                    self.sink.commit(&mut pending).await
                })
                .await;
            match committed {
                Ok(()) => {
                    self.set_health(self.health());
                    if let Some(controller) = self.controller.upgrade() {
                        controller
                            .status
                            .output_buffer(self.endpoint_id, num_bytes, num_rows);
                    }
                    return Ok(());
                }
                // This attempt's files are orphans. A rewrite counts as a retry.
                Err(SinkError::TableChanged(e))
                    if self.config.max_retries.is_none_or(|max| rewrites < max) =>
                {
                    rewrites += 1;
                    // The conflict can name a data file, so the error text goes to `debug`.
                    warn!(
                        "iceberg {}: the table changed during the commit (rewrite {rewrites}); \
                         writing the batch again. The error text is in the log at the debug level",
                        self.endpoint_name,
                    );
                    debug!(
                        "iceberg {}: {}",
                        self.endpoint_name,
                        debug_detail(&self.redactor.redact(&format!("{e:#}")))
                    );
                    earlier = Some(pending);
                }
                // Out of retries. An earlier attempt can still land.
                Err(e) => {
                    let e = self.give_up(e);
                    if let Some(controller) = self.controller.upgrade() {
                        controller.output_transport_error(
                            self.endpoint_id,
                            &self.endpoint_name,
                            false,
                            anyhow::Error::new(ConnectorDiagnostic::from_anyhow(e, &self.redactor)),
                            Some("iceberg_commit"),
                        );
                    }
                    return Ok(());
                }
            }
        }
    }

    /// Writes `batch` for the table as it is now. `None` if the batch has no rows.
    async fn write(
        self: &Arc<Self>,
        tasks: &mut RangeTasks,
        batch: &Arc<dyn SerBatchReader>,
        threads: usize,
        micros: i64,
        report: bool,
    ) -> Result<Option<(Arc<Layout>, Vec<DataFile>, usize)>, SinkError> {
        // A retry writes every row again.
        self.records_written.store(0, Ordering::Relaxed);
        let ranges = batch
            .clone()
            .split(
                threads,
                RecordFormat::Parquet(iceberg_output_serde_config()),
            )
            .map_err(SinkError::Permanent)?;
        if ranges.is_empty() {
            return Ok(None);
        }

        // The table's owner can make the table fit the view.
        let layout = self.sink.begin().await.map_err(|e| match e {
            SinkError::Unfit(e) => SinkError::Transient(e),
            e => e,
        })?;

        for range in ranges {
            let task = write_range(range, self.clone(), layout.clone(), micros, report);
            tasks.spawn(task.in_current_span());
        }
        let mut files = Vec::new();
        let mut num_rows = 0;
        while let Some(result) = tasks.join_next().await {
            let result = result
                .unwrap_or_else(|e| Err(SinkError::Permanent(anyhow!("write task panicked: {e}"))));
            match result {
                Ok((mut range_files, range_rows)) => {
                    files.append(&mut range_files);
                    num_rows += range_rows;
                }
                Err(e) => {
                    // Stop the other ranges before the retry. Their files are orphans.
                    tasks.shutdown().await;
                    return Err(e);
                }
            }
        }
        if files.is_empty() {
            return Ok(None);
        }
        Ok(Some((layout, files, num_rows)))
    }
}

/// Tasks that write the key ranges of one batch.
type RangeTasks = JoinSet<Result<(Vec<DataFile>, usize), SinkError>>;

/// Writes one key range. `report` reports uniqueness violations.
async fn write_range(
    range: Box<dyn SerKeyRange>,
    inner: Arc<Inner>,
    layout: Arc<Layout>,
    micros: i64,
    report: bool,
) -> Result<(Vec<DataFile>, usize), SinkError> {
    let mut writer = layout.writer().await?;
    let cursor = range.cursor().map_err(SinkError::Transient)?;
    let mut rows = cursor
        .arrow_sink(layout.row_schema())
        .map_err(SinkError::Permanent)?;
    let mut change_log = ChangeLog::new(
        cursor,
        &inner.value_schema.name,
        inner.key_schema.as_ref(),
        inner.is_index,
    );
    let mut report_violation = |e| {
        if !report {
            return;
        }
        #[cfg(any(test, feature = "testing"))]
        inner.violations.fetch_add(1, Ordering::Relaxed);
        if let Some(controller) = inner.controller.upgrade() {
            controller.output_transport_error(
                inner.endpoint_id,
                &inner.endpoint_name,
                false,
                anyhow::Error::new(ConnectorDiagnostic::from_anyhow(e, &inner.redactor)),
                Some("iceberg_uniqueness_violation"),
            );
        }
    };
    let mut ops = Vec::new();
    let mut num_rows = 0;

    loop {
        let more = change_log
            .fill(rows.as_mut(), &mut ops, CHUNK_SIZE, &mut report_violation)
            .map_err(|e| match e {
                FillError::Rows(e) => SinkError::Permanent(e),
                FillError::Read(e) => SinkError::Transient(e),
            })?;
        if !ops.is_empty() {
            let batch = rows
                .finish()
                .map_err(|e| SinkError::Permanent(anyhow!("error generating arrow arrays: {e}")))?;
            writer.write(&batch, &ops, micros).await?;
            num_rows += ops.len();
            inner
                .records_written
                .fetch_add(ops.len() as u64, Ordering::Relaxed);
            ops.clear();
        }
        if !more {
            break;
        }
    }
    Ok((writer.close().await?, num_rows))
}

impl Encoder for IcebergOutputEndpoint {
    fn consumer(&mut self) -> &mut dyn OutputConsumer {
        self
    }

    /// Commits here, not in `batch_end`: a table change needs the batch to write it again.
    fn encode(&mut self, batch: Arc<dyn SerBatchReader>) -> AnyResult<()> {
        let inner = &self.inner;
        let span = info_span!(
            "iceberg_output",
            endpoint = &*inner.endpoint_name,
            table = &*inner.config.table_name,
        );
        let micros = Utc::now().timestamp_micros();
        let mut tasks = RangeTasks::new();
        // Panic safety: block_on() panics if called from a tokio async context.
        // encode() is called from the dedicated output thread (output_thread_func).
        TOKIO
            .block_on(async {
                let work = inner
                    .write_and_commit(&mut tasks, batch, self.threads, micros)
                    .instrument(span);
                let result = inner.shutdown.run_until_cancelled(work).await;
                // A shutdown can leave range tasks running.
                tasks.shutdown().await;
                result
            })
            .unwrap_or_else(|| {
                Err(anyhow!(
                    "writing to the Iceberg table was aborted: the pipeline is shutting down"
                ))
            })
            .map_err(|e| anyhow::Error::new(ConnectorDiagnostic::from_anyhow(e, &inner.redactor)))
    }
}

impl OutputConsumer for IcebergOutputEndpoint {
    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn batch_start(&mut self, _step: Step, _batch_type: OutputBatchType) {
        self.inner.records_written.store(0, Ordering::Relaxed);
    }

    fn push_buffer(&mut self, _buffer: &[u8], _num_records: usize) {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
        _num_records: usize,
    ) {
        unreachable!()
    }

    fn batch_end(&mut self) {
        // As in Delta, the progress count lasts until the batch ends.
        self.inner.records_written.store(0, Ordering::Relaxed);
    }
}

impl OutputEndpoint for IcebergOutputEndpoint {
    fn connect(&mut self, _callbacks: Arc<dyn OutputEndpointCallbacks>) -> AnyResult<()> {
        unreachable!()
    }

    fn max_buffer_size_bytes(&self) -> usize {
        usize::MAX
    }

    fn push_buffer(&mut self, _buffer: &[u8]) -> AnyResult<()> {
        unreachable!()
    }

    fn push_key(
        &mut self,
        _key: Option<&[u8]>,
        _val: Option<&[u8]>,
        _headers: &[(&str, Option<&[u8]>)],
    ) -> AnyResult<()> {
        unreachable!()
    }

    fn is_fault_tolerant(&self) -> bool {
        // A restart writes the steps since the checkpoint again.
        false
    }
}

/// Tests on a memory catalog over a temporary directory.
#[cfg(any(test, feature = "testing"))]
pub mod tests {
    use super::*;
    use crate::test::{engine_test, published_schema, relations, rows};
    use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array};
    use arrow::compute::{cast, concat_batches, sort_to_indices, take_record_batch};
    use arrow::datatypes::Int64Type;
    use feldera_adapterlib::test::{ConnectorTestEngine, Updates};
    use feldera_iceberg::test_support::{
        ErrorKind, Failure, Faults, FlakyCatalog, PrimitiveType, TestWarehouse,
    };
    use feldera_iceberg::{OP_COLUMN, TS_COLUMN};
    use feldera_types::adapter_stats::ConnectorHealthStatus;
    use feldera_types::program_schema::{ColumnType, Field};
    use proptest::strategy::{Strategy, ValueTree};
    use proptest::test_runner::TestRunner;
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::time::Instant;

    /// View with a column of every SQL type.
    pub fn value_relation() -> Relation {
        relations::every_type("iceberg_output")
    }

    /// The output constructor reports an invalid table_name with its endpoint reference.
    #[test]
    fn iceberg_output_redacts_table_name() {
        let value = "invalid-table-literal";
        let reference = "${secret:kubernetes:iceberg/table_name}";
        let transport = json!({"name": "iceberg_output", "config": {"catalog_type": "rest", "table_name": value}});
        assert_eq!(
            crate::integrated::tests::output_open_error(transport, reference, value),
            format!(
                r#"invalid controller configuration: invalid transport configuration for endpoint 'test_output': invalid 'table_name' '{reference}': expected the "namespace.table" format"#
            )
        );
    }

    /// A snapshot read reports the filter through the endpoint redactor after its data file disappears.
    #[engine_test]
    pub fn iceberg_input_redacts_snapshot_filter(engine: &dyn ConnectorTestEngine) {
        use feldera_adapterlib::{test::MockInputConsumer, utils::datafusion::create_runtime_env};

        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = basic_relation();
        let (mut writer, _) = endpoint_for(
            &relation,
            &warehouse,
            1,
            false,
            Some(0),
            Faults::default(),
            CancellationToken::new(),
        );
        let rows = Updates::from_json(
            published_schema(&relation),
            &[(
                1,
                r#"{"id": 1, "b": true, "i": null, "s": "private-iceberg-row"}"#,
            )],
        )
        .unwrap();
        encode(
            &mut writer,
            engine.output_batch(&relation, rows.rows(), &[1]).unwrap(),
        )
        .unwrap();
        let table = TOKIO.block_on(warehouse.table("t"));
        let filter = "s = 'private-iceberg-row'";
        let reference = "${secret:kubernetes:iceberg/filter}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, filter);
        let consumer = MockInputConsumer::new();
        let (send, receive) = std::sync::mpsc::channel();
        consumer.on_error(Some(Box::new(move |fatal, error| {
            send.send((fatal, error.to_string())).unwrap();
        })));
        let config = serde_json::from_value(json!({"transport": {"name": "iceberg_input",
            "config": {"metadata_location": table.metadata_location().unwrap(), "mode": "snapshot",
                "snapshot_filter": filter, "max_retries": 0}
        }}))
        .unwrap();
        let pipeline = serde_json::from_value(json!({"workers": 1})).unwrap();
        let endpoint = crate::integrated::create_integrated_input_endpoint(
            "test_input",
            &config,
            &pipeline,
            create_runtime_env(&pipeline).unwrap(),
            Box::new(consumer),
            None,
            redactor,
        )
        .unwrap();
        let collection = engine
            .input_collection(&relation, &Default::default())
            .unwrap();
        let reader = endpoint.open(&collection.input_handle(), None).unwrap();
        std::fs::remove_dir_all(TOKIO.block_on(warehouse.data_dir("t"))).unwrap();
        reader.extend();
        let (fatal, text) = receive.recv_timeout(Duration::from_secs(30)).unwrap();
        assert!(
            fatal && text.contains("error retrieving initial snapshot"),
            "{text}"
        );
        assert!(text.contains(reference) && !text.contains(filter), "{text}");
    }

    /// The values of a table (a bound of the timestamp column, a literal of the snapshot
    /// filter) do not reach a log line at the `info` level and above, from any thread and
    /// any crate. The `debug` level of the connector has them.
    ///
    /// The case runs again in a process of its own, with the default log filter of a
    /// pipeline and the connector at `debug`, so that the log of each thread is in the check.
    #[engine_test]
    pub fn no_table_value_in_the_log(engine: &dyn ConnectorTestEngine) {
        use feldera_adapterlib::{test::MockInputConsumer, utils::datafusion::create_runtime_env};
        use tracing_subscriber::{EnvFilter, layer::SubscriberExt, util::SubscriberInitExt};

        // Each value of the `ts` column starts with the marker.
        const MARKER: &str = "2136-01-01";
        const CHILD: &str = "FELDERA_ICEBERG_LOG_CHILD";

        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .env(
                    "FELDERA_ENGINE_TEST_CASE",
                    "integrated::iceberg::tests::no_table_value_in_the_log",
                )
                .env(CHILD, "1")
                .env_remove("RUST_LOG")
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            let log = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(output.status.success(), "{stderr}\n{log}");

            // A line without a level continues the line before it.
            let mut level = "";
            let mut debug_markers = 0;
            for line in log.lines() {
                if let Some(first) = line.split_whitespace().next()
                    && ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"].contains(&first)
                {
                    level = first;
                }
                if line.contains(MARKER) {
                    assert!(
                        level == "DEBUG",
                        "a value of the table is in a log line at {level}: {line}"
                    );
                    debug_markers += 1;
                }
            }
            assert!(
                log.contains(
                    "reading table snapshot in ranges of 'ts' (bounds withheld, see the debug level)"
                ),
                "{log}"
            );
            assert!(
                log.contains(
                    "groups with the snapshot filter (filter withheld, see the debug level)"
                ),
                "{log}"
            );
            assert!(
                log.contains("after a saved data file task (file withheld, see the debug level)"),
                "{log}"
            );
            // The range and the query of the range.
            assert!(debug_markers >= 2, "the debug level has no detail: {log}");
            assert!(!stderr.contains(MARKER), "{stderr}");
            return;
        }

        // The child: a global log writer for all threads.
        tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .without_time()
                    .with_writer(std::io::stdout),
            )
            .with(
                EnvFilter::try_new(format!(
                    "{},dbsp_connectors=debug,feldera_iceberg=debug",
                    crate::server::DEFAULT_LOG_FILTER
                ))
                .unwrap(),
            )
            .init();

        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = crate::test::iceberg::relation();
        let (mut writer, _) = endpoint_for(
            &relation,
            &warehouse,
            1,
            false,
            Some(0),
            Faults::default(),
            CancellationToken::new(),
        );
        let records: Vec<String> = crate::test::iceberg::data(2)
            .into_iter()
            .enumerate()
            .map(|(i, mut record)| {
                record["ts"] = json!(format!("2136-01-01 00:00:0{i}"));
                // This reader takes binary values as hexadecimal text.
                record["fixed"] = json!("0000000000");
                record["varbin"] = json!("0000000000");
                record.to_string()
            })
            .collect();
        let rows = Updates::from_json(
            published_schema(&relation),
            &[(1, records[0].as_str()), (1, records[1].as_str())],
        )
        .unwrap();
        encode(
            &mut writer,
            engine
                .output_batch(&relation, rows.rows(), &[1, 1])
                .unwrap(),
        )
        .unwrap();
        let table = TOKIO.block_on(warehouse.table("t"));

        // A `timestamp_column` needs a lateness.
        let input_relation = crate::test::iceberg::lateness_relation();
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new(|_, error| panic!("{error}"))));
        let config = serde_json::from_value(json!({"transport": {"name": "iceberg_input",
            "config": {"metadata_location": table.metadata_location().unwrap(), "mode": "snapshot",
                "timestamp_column": "ts", "snapshot_filter": "ts >= '2136-01-01 00:00:00'",
                "max_retries": 0}
        }}))
        .unwrap();
        let pipeline = serde_json::from_value(json!({"workers": 1})).unwrap();
        let endpoint = crate::integrated::create_integrated_input_endpoint(
            "test_input",
            &config,
            &pipeline,
            create_runtime_env(&pipeline).unwrap(),
            Box::new(consumer.clone()),
            None,
            Arc::new(SecretRedactor::new()),
        )
        .unwrap();
        let collection = engine
            .input_collection(&input_relation, &Default::default())
            .unwrap();
        let reader = endpoint.open(&collection.input_handle(), None).unwrap();
        reader.extend();
        let start = Instant::now();
        while !consumer.state().eoi {
            assert!(start.elapsed() < Duration::from_secs(60), "no end of input");
            std::thread::sleep(Duration::from_millis(20));
        }

        // The same filter in a read in groups of data files.
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new(|_, error| panic!("{error}"))));
        let config = serde_json::from_value(json!({"transport": {"name": "iceberg_input",
            "config": {"metadata_location": table.metadata_location().unwrap(), "mode": "snapshot",
                "snapshot_filter": "ts >= '2136-01-01 00:00:00'", "snapshot_chunk_size": "1",
                "max_retries": 0}
        }}))
        .unwrap();
        let endpoint = crate::integrated::create_integrated_input_endpoint(
            "test_input",
            &config,
            &pipeline,
            create_runtime_env(&pipeline).unwrap(),
            Box::new(consumer.clone()),
            None,
            Arc::new(SecretRedactor::new()),
        )
        .unwrap();
        let collection = engine
            .input_collection(&relation, &Default::default())
            .unwrap();
        let reader = endpoint.open(&collection.input_handle(), None).unwrap();
        reader.extend();
        let start = Instant::now();
        while !consumer.state().eoi {
            assert!(start.elapsed() < Duration::from_secs(60), "no end of input");
            std::thread::sleep(Duration::from_millis(20));
        }

        // A resume after a group: the saved data file path can hold a partition value.
        let consumer = MockInputConsumer::new();
        consumer.on_error(Some(Box::new(|_, error| panic!("{error}"))));
        let config = serde_json::from_value(json!({"transport": {"name": "iceberg_input",
            "config": {"metadata_location": table.metadata_location().unwrap(), "mode": "snapshot",
                "snapshot_chunk_size": "1", "max_retries": 0}
        }}))
        .unwrap();
        let endpoint = crate::integrated::create_integrated_input_endpoint(
            "test_input",
            &config,
            &pipeline,
            create_runtime_env(&pipeline).unwrap(),
            Box::new(consumer.clone()),
            None,
            Arc::new(SecretRedactor::new()),
        )
        .unwrap();
        let collection = engine
            .input_collection(&relation, &Default::default())
            .unwrap();
        let resume = json!({
            "snapshot_id": table.metadata().current_snapshot_id().unwrap(), "eoi": false,
            "snapshot_last_task": {"path": format!("{}/data/ts={MARKER}/x.parquet", table.metadata().location()), "start": 0},
        });
        let reader = endpoint
            .open(&collection.input_handle(), Some(resume))
            .unwrap();
        reader.extend();
        let start = Instant::now();
        while !consumer.state().eoi {
            assert!(start.elapsed() < Duration::from_secs(60), "no end of input");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// The index of [`value_relation`] on `bigint`.
    pub fn key_relation() -> Relation {
        key_relation_of(&value_relation())
    }

    /// Index of `relation` on `bigint`, named after it: the fixture finds indexes by name.
    pub fn key_relation_of(relation: &Relation) -> Relation {
        Relation::new(
            format!("{}_key", relation.name.name()).into(),
            vec![Field::new("bigint".into(), ColumnType::bigint(false))],
            false,
            BTreeMap::new(),
        )
    }

    /// A view with no `timestamptz` column, which the Glue client can write.
    pub fn basic_relation() -> Relation {
        relations::basic("iceberg_output_basic")
    }

    /// [`value_relation`] with every column but the key `bigint` nullable.
    pub fn nullable_value_relation() -> Relation {
        let mut relation = relations::every_type("iceberg_output_nullable");
        for field in &mut relation.fields {
            field.columntype.nullable = field.name.name() != "bigint";
        }
        relation
    }

    /// `n` rows of [`value_relation`].
    fn sample_rows(n: usize) -> RecordBatch {
        rows_of(&value_relation(), n)
    }

    /// Returns `n` rows of `relation`, with `bigint` from 0 up.
    fn rows_of(relation: &Relation, n: usize) -> RecordBatch {
        let rows = proptest::collection::vec(rows::row(relation), n)
            .new_tree(&mut TestRunner::deterministic())
            .unwrap()
            .current();
        let rows: Vec<String> = rows
            .into_iter()
            .enumerate()
            .map(|(bigint, mut row)| {
                row.insert("bigint".to_string(), json!(bigint));
                serde_json::Value::Object(row).to_string()
            })
            .collect();
        let rows: Vec<(i64, &str)> = rows.iter().map(|row| (1, row.as_str())).collect();
        Updates::from_json(published_schema(relation), &rows)
            .unwrap()
            .rows()
            .clone()
    }

    /// Endpoint of table `t` in `warehouse`, with `faults` injected into its catalog.
    fn endpoint_with(
        warehouse: &TestWarehouse,
        threads: usize,
        indexed: bool,
        max_retries: Option<u32>,
        faults: Faults,
        shutdown: CancellationToken,
    ) -> (IcebergOutputEndpoint, Arc<FlakyCatalog>) {
        let relation = value_relation();
        endpoint_for(
            &relation,
            warehouse,
            threads,
            indexed,
            max_retries,
            faults,
            shutdown,
        )
    }

    /// [`endpoint_with`] for a view `relation` with the key `bigint`.
    fn endpoint_for(
        relation: &Relation,
        warehouse: &TestWarehouse,
        threads: usize,
        indexed: bool,
        max_retries: Option<u32>,
        faults: Faults,
        shutdown: CancellationToken,
    ) -> (IcebergOutputEndpoint, Arc<FlakyCatalog>) {
        let (sink, catalog) = TOKIO.block_on(warehouse.flaky_sink("t", relation, faults));
        let endpoint = IcebergOutputEndpoint::with_sink(
            EndpointId::default(),
            "test_endpoint",
            &config(threads, max_retries),
            &indexed.then(|| key_relation_of(relation)),
            relation,
            Weak::new(),
            shutdown,
            indexed,
            sink,
            Default::default(),
        );
        (endpoint, catalog)
    }

    fn config(threads: usize, max_retries: Option<u32>) -> IcebergWriterConfig {
        serde_json::from_value(json!({
            "catalog_type": "rest",
            "rest.uri": "http://localhost:1",
            "table_name": "ns.t",
            "threads": threads,
            "max_retries": max_retries,
        }))
        .unwrap()
    }

    fn endpoint(warehouse: &TestWarehouse, threads: usize, indexed: bool) -> IcebergOutputEndpoint {
        endpoint_with(
            warehouse,
            threads,
            indexed,
            Some(0),
            Faults::default(),
            CancellationToken::new(),
        )
        .0
    }

    fn encode(
        endpoint: &mut IcebergOutputEndpoint,
        batch: Arc<dyn SerBatchReader>,
    ) -> AnyResult<()> {
        endpoint.consumer().batch_start(0, OutputBatchType::Delta);
        let result = endpoint.encode(batch);
        endpoint.consumer().batch_end();
        result
    }

    fn indexed_batch(
        engine: &dyn ConnectorTestEngine,
        rows: &RecordBatch,
        weights: &[i64],
    ) -> Arc<dyn SerBatchReader> {
        engine
            .indexed_output_batch(&key_relation(), &value_relation(), rows, weights)
            .unwrap()
    }

    fn inserts(engine: &dyn ConnectorTestEngine, rows: &RecordBatch) -> Arc<dyn SerBatchReader> {
        indexed_batch(engine, rows, &vec![1; rows.num_rows()])
    }

    /// The rows of table `t`.
    fn table(warehouse: &TestWarehouse) -> Option<RecordBatch> {
        let batches = TOKIO.block_on(warehouse.read("t"));
        let schema = batches.first()?.schema();
        Some(concat_batches(&schema, &batches).unwrap())
    }

    /// The `bigint`, the operation, and the `string` of each row of table `t`, sorted.
    fn changes(warehouse: &TestWarehouse) -> Vec<(i64, String, String)> {
        let Some(table) = table(warehouse) else {
            return Vec::new();
        };
        let column = |name: &str| table.column_by_name(name).unwrap().clone();
        let (bigint, op, string) = (column("bigint"), column(OP_COLUMN), column("string"));
        let mut changes: Vec<_> = (0..table.num_rows())
            .map(|row| {
                (
                    bigint.as_primitive::<Int64Type>().value(row),
                    op.as_string::<i32>().value(row).to_string(),
                    string.as_string::<i32>().value(row).to_string(),
                )
            })
            .collect();
        changes.sort();
        changes
    }

    /// What [`changes`] returns for `rows`, each with operation `op`.
    fn expected(rows: &RecordBatch, op: &str) -> Vec<(i64, String, String)> {
        let column = |name: &str| rows.column_by_name(name).unwrap().clone();
        let (bigint, string) = (column("bigint"), column("string"));
        (0..rows.num_rows())
            .map(|row| {
                (
                    bigint.as_primitive::<Int64Type>().value(row),
                    op.to_string(),
                    string.as_string::<i32>().value(row).to_string(),
                )
            })
            .collect()
    }

    fn snapshots(warehouse: &TestWarehouse) -> usize {
        TOKIO.block_on(warehouse.snapshots("t"))
    }

    fn inserts_arrive(engine: &dyn ConnectorTestEngine, threads: usize) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let mut endpoint = endpoint(&warehouse, threads, true);
        let rows = sample_rows(1000);

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();

        assert_eq!(changes(&warehouse), expected(&rows, "i"));
        // All ranges commit together in one snapshot.
        assert_eq!(snapshots(&warehouse), 1);
    }

    #[engine_test]
    pub fn inserts_arrive_single_thread(engine: &dyn ConnectorTestEngine) {
        inserts_arrive(engine, 1);
    }

    #[engine_test]
    pub fn inserts_arrive_multi_thread(engine: &dyn ConnectorTestEngine) {
        inserts_arrive(engine, 4);
    }

    /// Each value reads back unchanged, in the type of the table.
    #[engine_test]
    pub fn every_type_arrives(engine: &dyn ConnectorTestEngine) {
        every_type_arrives_for(engine, &value_relation(), 5);
    }

    /// Each nullable type, with NULL in about half of the rows.
    #[engine_test]
    pub fn every_nullable_type_arrives(engine: &dyn ConnectorTestEngine) {
        every_type_arrives_for(engine, &nullable_value_relation(), 20);
    }

    fn every_type_arrives_for(engine: &dyn ConnectorTestEngine, relation: &Relation, n: usize) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let shutdown = CancellationToken::new();
        let faults = Faults::default();
        let (mut endpoint, _) =
            endpoint_for(relation, &warehouse, 1, true, Some(0), faults, shutdown);
        let rows = rows_of(relation, n);
        for field in relation
            .fields
            .iter()
            .filter(|f| f.columntype.nullable && !f.unused)
        {
            let name = field.name.name();
            let column = rows.column_by_name(&name).unwrap();
            assert!(column.null_count() > 0, "no NULL in column '{name}'");
        }
        let batch = engine
            .indexed_output_batch(&key_relation_of(relation), relation, &rows, &vec![1; n])
            .unwrap();

        encode(&mut endpoint, batch).unwrap();

        // Sort by `bigint` to match the order of `rows`.
        let table = table(&warehouse).unwrap();
        let order = sort_to_indices(table.column_by_name("bigint").unwrap(), None, None).unwrap();
        let table = take_record_batch(&table, &order).unwrap();
        for field in rows.schema().fields() {
            let name = field.name();
            let read = table.column_by_name(name).unwrap();
            let wrote = rows.column_by_name(name).unwrap();
            for row in 0..rows.num_rows() {
                if wrote.is_null(row) {
                    assert!(read.is_null(row), "column '{name}', row {row}");
                    continue;
                }
                match name.as_str() {
                    // UUID is text in the view and 16 bytes in the table.
                    "uuid" => {
                        let uuid = uuid::Uuid::parse_str(wrote.as_string::<i32>().value(row));
                        assert_eq!(
                            read.as_fixed_size_binary().value(row),
                            uuid.unwrap().as_bytes()
                        );
                    }
                    // VARIANT is JSON text in the table.
                    "variant" => {
                        let json = |array: &ArrayRef| {
                            let text = array.as_string::<i32>().value(row);
                            serde_json::from_str::<serde_json::Value>(text).unwrap()
                        };
                        assert_eq!(json(read), json(wrote));
                    }
                    _ => {}
                }
            }
            if !["uuid", "variant"].contains(&name.as_str()) {
                // Compare in the Arrow type that the engine publishes.
                let read = cast(read, wrote.data_type())
                    .unwrap_or_else(|e| panic!("column '{name}': {e}"));
                assert_eq!(&read, wrote, "column '{name}'");
            }
        }
        assert!(table.column_by_name(TS_COLUMN).unwrap().null_count() == 0);
    }

    /// With an index, an update is one `u` row with the new values, a delete one `d` row.
    #[engine_test]
    pub fn updates_and_deletes_are_rows_of_the_change_log(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let mut endpoint = endpoint(&warehouse, 1, true);
        // Row 4 is a new version of row 1.
        let rows = sample_rows(5);
        let bigint = rows.schema().index_of("bigint").unwrap();
        let mut columns = rows.columns().to_vec();
        columns[bigint] = Arc::new(Int64Array::from(vec![0, 1, 2, 3, 1]));
        let rows = RecordBatch::try_new(rows.schema(), columns).unwrap();
        let first = rows.slice(0, 4);
        let pick =
            |indices: Vec<u32>| take_record_batch(&rows, &UInt32Array::from(indices)).unwrap();

        encode(&mut endpoint, inserts(engine, &first)).unwrap();
        let second = indexed_batch(engine, &pick(vec![1, 4, 2]), &[-1, 1, -1]);
        encode(&mut endpoint, second).unwrap();
        // Update back: the engine orders a key's versions by value, so both orders occur.
        let third = indexed_batch(engine, &pick(vec![4, 1]), &[-1, 1]);
        encode(&mut endpoint, third).unwrap();

        let mut all = expected(&first, "i");
        all.extend(expected(&pick(vec![4]), "u"));
        all.extend(expected(&pick(vec![2]), "d"));
        all.extend(expected(&pick(vec![1]), "u"));
        all.sort();
        assert_eq!(changes(&warehouse), all);
        assert_eq!(snapshots(&warehouse), 3);
    }

    /// Updates and deletes that several threads write give the same change log as one thread.
    #[engine_test]
    pub fn updates_and_deletes_arrive_multi_thread(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let mut endpoint = endpoint(&warehouse, 4, true);
        let old = sample_rows(1000);
        encode(&mut endpoint, inserts(engine, &old)).unwrap();
        // New versions of the odd keys, taken from other rows.
        let newer = sample_rows(2000).slice(1000, 1000);
        let bigint = newer.schema().index_of("bigint").unwrap();
        let mut columns = newer.columns().to_vec();
        columns[bigint] = Arc::new(Int64Array::from_iter_values(0..1000));
        let newer = RecordBatch::try_new(newer.schema(), columns).unwrap();
        let odd = take_record_batch(&newer, &UInt32Array::from_iter_values((1..1000).step_by(2)));
        let odd = odd.unwrap();
        let even = take_record_batch(&old, &UInt32Array::from_iter_values((0..1000).step_by(2)));
        let files = || TOKIO.block_on(warehouse.data_files("t")).1;
        let files_before = files();

        // Delete the even keys, update the odd keys.
        let rows = concat_batches(&old.schema(), [&old, &odd]).unwrap();
        let mut weights = vec![-1; 1000];
        weights.resize(1500, 1);
        encode(&mut endpoint, indexed_batch(engine, &rows, &weights)).unwrap();

        let mut all = expected(&old, "i");
        all.extend(expected(&even.unwrap(), "d"));
        all.extend(expected(&odd, "u"));
        all.sort();
        assert_eq!(changes(&warehouse), all);
        // More than one key range wrote the batch.
        let written = files() - files_before;
        assert!(written > 1, "{written} files");
    }

    /// Without an index, a row repeats once per unit of weight.
    #[engine_test]
    pub fn rows_without_an_index_follow_their_weights(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let mut endpoint = endpoint(&warehouse, 1, false);
        let rows = sample_rows(2);

        let batch = engine
            .output_batch(&value_relation(), &rows, &[2, -1])
            .unwrap();
        encode(&mut endpoint, batch).unwrap();

        let mut all = expected(&rows.slice(0, 1), "i");
        all.extend(expected(&rows.slice(0, 1), "i"));
        all.extend(expected(&rows.slice(1, 1), "d"));
        assert_eq!(changes(&warehouse), all);
    }

    #[engine_test]
    pub fn an_empty_batch_adds_no_snapshot(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let mut endpoint = endpoint(&warehouse, 1, true);

        encode(&mut endpoint, inserts(engine, &sample_rows(0))).unwrap();

        assert_eq!(snapshots(&warehouse), 0);
    }

    #[engine_test]
    pub fn a_commit_that_fails_is_tried_again(engine: &dyn ConnectorTestEngine) {
        for threads in [1, 4] {
            let warehouse = TOKIO.block_on(TestWarehouse::new());
            let faults = Faults {
                commits: [Failure::Lost].into(),
                ..Faults::default()
            };
            let shutdown = CancellationToken::new();
            let (mut endpoint, _) =
                endpoint_with(&warehouse, threads, true, None, faults, shutdown);
            let rows = sample_rows(100);

            encode(&mut endpoint, inserts(engine, &rows)).unwrap();

            assert_eq!(
                changes(&warehouse),
                expected(&rows, "i"),
                "{threads} threads"
            );
            assert_eq!(snapshots(&warehouse), 1, "{threads} threads");
        }
    }

    /// The commit lands, and its response is lost. The retry finds the snapshot.
    #[engine_test]
    pub fn a_commit_whose_answer_is_lost_is_not_repeated(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let faults = Faults {
            commits: [Failure::ResponseLost].into(),
            ..Faults::default()
        };
        let (mut endpoint, _) =
            endpoint_with(&warehouse, 1, true, None, faults, CancellationToken::new());
        let rows = sample_rows(10);

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();

        assert_eq!(changes(&warehouse), expected(&rows, "i"));
        assert_eq!(snapshots(&warehouse), 1);
    }

    /// The healths reported from the `from`th on: `Err(description)` when unhealthy.
    fn healths_since(endpoint: &IcebergOutputEndpoint, from: usize) -> Vec<Result<(), String>> {
        endpoint.inner.health_log.lock().unwrap()[from..]
            .iter()
            .map(|health| match health.status {
                ConnectorHealthStatus::Healthy => Ok(()),
                ConnectorHealthStatus::Unhealthy => {
                    Err(health.description.clone().unwrap_or_default())
                }
            })
            .collect()
    }

    /// Last reported health: `Err(description)` when unhealthy.
    fn last_health(endpoint: &IcebergOutputEndpoint) -> Result<(), String> {
        healths_since(endpoint, 0).pop().unwrap()
    }

    /// Asserts that no reported health describes a batch that the connector gave up: the loss
    /// is an error, and health is for retries that lose nothing.
    fn assert_loss_not_in_health(endpoint: &IcebergOutputEndpoint) {
        let healths = healths_since(endpoint, 0);
        assert!(
            healths
                .iter()
                .all(|health| health.as_ref().err().is_none_or(|d| !d.contains("gave up"))),
            "{healths:?}"
        );
    }

    /// After `max_retries`, the batch is dropped.  The loss is an error, and not in the health:
    /// the retry is unhealthy, and the connector is healthy when it stops retrying.
    #[engine_test]
    pub fn a_batch_is_given_up_when_the_retries_run_out(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let faults = Faults {
            commits: [Failure::Lost, Failure::Lost].into(),
            ..Faults::default()
        };
        let (mut endpoint, catalog) = endpoint_with(
            &warehouse,
            1,
            true,
            Some(1),
            faults,
            CancellationToken::new(),
        );
        let rows = sample_rows(4);

        encode(&mut endpoint, inserts(engine, &rows.slice(0, 2))).unwrap();
        assert_eq!(changes(&warehouse), []);
        assert!(catalog.faults.lock().unwrap().commits.is_empty());
        // The commit's retry is unhealthy, and giving up ends the retry.
        let healths = healths_since(&endpoint, 0);
        assert!(
            matches!(&healths[..], [Err(retrying), Ok(())]
                if retrying.starts_with("committing to the Iceberg table failed (attempt 1,")),
            "{healths:?}"
        );

        // A retry of the next batch is unhealthy, and its commit is healthy.
        catalog.faults.lock().unwrap().loads = 1;
        let reported = endpoint.inner.health_log.lock().unwrap().len();
        encode(&mut endpoint, inserts(engine, &rows.slice(2, 2))).unwrap();
        assert_eq!(changes(&warehouse), expected(&rows.slice(2, 2), "i"));
        let healths = healths_since(&endpoint, reported);
        assert!(
            matches!(&healths[..], [Err(retrying), rest @ ..]
                if retrying.starts_with("writing Iceberg data files failed (attempt 1,")
                    && !rest.is_empty()
                    && rest.iter().all(Result::is_ok)),
            "{healths:?}"
        );
    }

    /// The schema changes between write and commit, so the batch is written again.
    #[engine_test]
    pub fn a_table_that_changes_under_a_batch_gets_the_batch_again(
        engine: &dyn ConnectorTestEngine,
    ) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let (mut endpoint, catalog) = endpoint_with(
            &warehouse,
            1,
            true,
            Some(1),
            Faults::default(),
            CancellationToken::new(),
        );
        let rows = sample_rows(10);
        // Load 1 is for the write, load 2 for the commit.
        catalog.faults.lock().unwrap().add_column_at_load = Some(2);

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();

        assert_eq!(changes(&warehouse), expected(&rows, "i"));
        let table = table(&warehouse).unwrap();
        assert_eq!(table.column_by_name("added").unwrap().null_count(), 10);
        // The files of the first write stay on disk as orphans.
        assert_eq!(TOKIO.block_on(warehouse.data_files("t")), (2, 1));
    }

    /// A failed write is retried, then dropped with an error, and nothing is committed.
    #[engine_test]
    pub fn a_write_that_fails_commits_nothing(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let (mut endpoint, _) = endpoint_with(
            &warehouse,
            4,
            true,
            Some(1),
            Faults::default(),
            CancellationToken::new(),
        );
        let rows = sample_rows(100);
        // A file in place of the data directory fails the write, even as root.
        let data = TOKIO.block_on(warehouse.data_dir("t"));
        std::fs::write(&data, b"").unwrap();
        let error = encode(&mut endpoint, inserts(engine, &rows)).unwrap_err();
        std::fs::remove_file(&data).unwrap();
        let error = error.to_string();
        assert!(error.contains("failed after 1 retries"), "{error}");
        assert_eq!(snapshots(&warehouse), 0);
        // The retry is unhealthy, and giving up ends the retry.
        let healths = healths_since(&endpoint, 0);
        assert!(matches!(&healths[..], [Err(_), Ok(())]), "{healths:?}");

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();
        assert_eq!(changes(&warehouse), expected(&rows, "i"));
        assert_eq!(last_health(&endpoint), Ok(()));
    }

    /// A late first commit, after a schema change made the batch be written again, stays the
    /// only commit of the batch.
    #[engine_test]
    pub fn a_late_commit_is_not_repeated_by_the_batch_written_again(
        engine: &dyn ConnectorTestEngine,
    ) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let (mut endpoint, catalog) = endpoint_with(
            &warehouse,
            1,
            true,
            None,
            Faults::default(),
            CancellationToken::new(),
        );
        let rows = sample_rows(10);
        {
            // Loads: 1 write, 2 first commit, 3 its retry.
            let mut faults = catalog.faults.lock().unwrap();
            faults.commits = [Failure::Late].into();
            faults.add_column_at_load = Some(3);
        }

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();

        assert_eq!(changes(&warehouse), expected(&rows, "i"));
        // The retry text of the first commit ends before the batch is written again.
        let healths = healths_since(&endpoint, 0);
        assert!(
            matches!(&healths[..], [Err(_), Ok(()), Ok(())]),
            "{healths:?}"
        );
    }

    /// After a given-up batch, a rewrite is healthy: the given-up batch is an error, not a
    /// change of health.
    #[engine_test]
    pub fn a_rewrite_after_a_given_up_batch_is_healthy(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let faults = Faults {
            commits: [Failure::Lost, Failure::Lost].into(),
            ..Faults::default()
        };
        let (mut endpoint, catalog) = endpoint_with(
            &warehouse,
            1,
            true,
            Some(1),
            faults,
            CancellationToken::new(),
        );
        let rows = sample_rows(4);
        encode(&mut endpoint, inserts(engine, &rows.slice(0, 2))).unwrap();
        assert_loss_not_in_health(&endpoint);

        // Load 1 is for the write, load 2 for the commit.
        catalog.faults.lock().unwrap().add_column_at_load = Some(2);
        let reported = endpoint.inner.health_log.lock().unwrap().len();
        encode(&mut endpoint, inserts(engine, &rows.slice(2, 2))).unwrap();
        assert_eq!(changes(&warehouse), expected(&rows.slice(2, 2), "i"));
        assert_eq!(healths_since(&endpoint, reported), [Ok(())]);
    }

    /// A shutdown ends unlimited commit retries.
    #[engine_test]
    pub fn a_shutdown_ends_the_retries(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let faults = Faults {
            commits: vec![Failure::Lost; 1000].into(),
            ..Faults::default()
        };
        let shutdown = CancellationToken::new();
        let (mut endpoint, catalog) =
            endpoint_with(&warehouse, 1, true, None, faults, shutdown.clone());

        // Cancel during the backoff after the first failed commit.
        let canceller = std::thread::spawn(move || {
            let start = Instant::now();
            while catalog.faults.lock().unwrap().commits.len() == 1000
                && start.elapsed() < std::time::Duration::from_secs(30)
            {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            shutdown.cancel();
        });
        let error = encode(&mut endpoint, inserts(engine, &sample_rows(2))).unwrap_err();
        canceller.join().unwrap();

        assert!(error.to_string().contains("shutting down"), "{error}");
        assert_eq!(changes(&warehouse), []);
    }

    /// The progress count is the batch's rows until `batch_end`, also after a rewrite.
    #[engine_test]
    pub fn the_progress_count_is_the_rows_of_the_batch(engine: &dyn ConnectorTestEngine) {
        for threads in [1, 4] {
            let warehouse = TOKIO.block_on(TestWarehouse::new());
            let (mut endpoint, catalog) = endpoint_with(
                &warehouse,
                threads,
                true,
                Some(1),
                Faults::default(),
                CancellationToken::new(),
            );
            // Load 1 is for the write, load 2 for the commit.
            catalog.faults.lock().unwrap().add_column_at_load = Some(2);
            let written = |endpoint: &IcebergOutputEndpoint| {
                endpoint.inner.records_written.load(Ordering::Relaxed)
            };

            endpoint.consumer().batch_start(0, OutputBatchType::Delta);
            endpoint.encode(inserts(engine, &sample_rows(100))).unwrap();
            assert_eq!(written(&endpoint), 100, "{threads} threads");
            endpoint.consumer().batch_end();
            assert_eq!(written(&endpoint), 0, "{threads} threads");
        }
    }

    /// A key inserted twice is reported once. A first write that fails before it reaches the
    /// key does not lose the report, and a rewrite for a table change does not repeat it.
    #[engine_test]
    pub fn a_uniqueness_violation_is_reported_once_per_batch(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        // The first write fails to load the table. Of the loads that work, 1 is for the
        // write, 2 for the commit.
        let faults = Faults {
            loads: 1,
            add_column_at_load: Some(2),
            ..Faults::default()
        };
        let shutdown = CancellationToken::new();
        let (mut endpoint, _) = endpoint_with(&warehouse, 1, true, Some(1), faults, shutdown);
        let rows = sample_rows(2);

        encode(&mut endpoint, indexed_batch(engine, &rows, &[2, 1])).unwrap();

        assert_eq!(endpoint.inner.violations.load(Ordering::Relaxed), 1);
        assert_eq!(changes(&warehouse), expected(&rows.slice(1, 1), "i"));
    }

    /// A table that stops fitting the view fails the batch, and the next batch is written once
    /// the table fits again.
    #[engine_test]
    pub fn a_table_that_stops_fitting_the_view_is_written_once_it_fits(
        engine: &dyn ConnectorTestEngine,
    ) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let shutdown = CancellationToken::new();
        let faults = Faults::default();
        let (mut endpoint, _) = endpoint_with(&warehouse, 1, true, Some(1), faults, shutdown);
        let rows = sample_rows(10);
        TOKIO.block_on(warehouse.drop_column("t", "string"));

        let error = format!(
            "{:#}",
            encode(&mut endpoint, inserts(engine, &rows)).unwrap_err()
        );
        assert!(error.contains("does not fit the view"), "{error}");
        assert!(error.contains("failed after 1 retries"), "{error}");
        assert_eq!(snapshots(&warehouse), 0);

        TOKIO.block_on(warehouse.add_column("t", "string", PrimitiveType::String));
        encode(&mut endpoint, inserts(engine, &rows)).unwrap();
        assert_eq!(changes(&warehouse), expected(&rows, "i"));
    }

    /// A dropped table waits for its owner to create it again.
    #[engine_test]
    pub fn a_dropped_table_is_retried(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let shutdown = CancellationToken::new();
        let faults = Faults::default();
        let (mut endpoint, _) = endpoint_with(&warehouse, 1, true, Some(1), faults, shutdown);
        TOKIO.block_on(warehouse.drop_table("t"));

        let error = format!(
            "{:#}",
            encode(&mut endpoint, inserts(engine, &sample_rows(2))).unwrap_err()
        );

        assert!(error.contains("failed after 1 retries"), "{error}");
    }

    /// The REST client returns `DataInvalid` when its token endpoint fails with an Iceberg
    /// error body. The connector retries the table load, and keeps the batch.
    #[engine_test]
    pub fn a_load_error_from_a_token_endpoint_is_retried(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let faults = Faults {
            loads: 1,
            load_kind: Some(ErrorKind::DataInvalid),
            ..Faults::default()
        };
        let shutdown = CancellationToken::new();
        let (mut endpoint, _) = endpoint_with(&warehouse, 1, true, Some(1), faults, shutdown);
        let rows = sample_rows(10);

        encode(&mut endpoint, inserts(engine, &rows)).unwrap();

        assert_eq!(changes(&warehouse), expected(&rows, "i"));
    }

    /// A table that gains an unsupported column reports its registered name on the next write.
    #[engine_test]
    pub fn iceberg_output_redacts_failed_write_table(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = basic_relation();
        let name = "private_output_table";
        let sink = TOKIO.block_on(warehouse.glue_sink(name, &relation));
        let config = IcebergWriterConfig {
            table_name: format!("ns.{name}"),
            ..config(1, Some(0))
        };
        let reference = "${secret:kubernetes:iceberg/table}";
        let redactor = Arc::new(SecretRedactor::new());
        redactor.register(reference, &config.table_name);
        let mut endpoint = IcebergOutputEndpoint::with_sink(
            EndpointId::default(),
            "test_endpoint",
            &config,
            &None,
            &relation,
            Weak::new(),
            CancellationToken::new(),
            false,
            sink,
            redactor,
        );
        TOKIO.block_on(warehouse.add_column(name, "at", PrimitiveType::Timestamptz));
        let rows = Updates::from_json(
            published_schema(&relation),
            &[(1, r#"{"id": 1, "b": true, "i": null, "s": "row"}"#)],
        )
        .unwrap();
        let batch = engine.output_batch(&relation, rows.rows(), &[1]).unwrap();
        let text = encode(&mut endpoint, batch).unwrap_err().to_string();
        assert!(text.contains("timestamptz"), "{text}");
        assert!(text.contains(reference) && !text.contains(name), "{text}");
    }

    /// A table that no change can make fit fails the batch at once, with no retry.
    #[engine_test]
    pub fn a_table_that_cannot_be_made_to_fit_fails_at_once(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = basic_relation();
        let sink = TOKIO.block_on(warehouse.glue_sink("t", &relation));
        let mut endpoint = IcebergOutputEndpoint::with_sink(
            EndpointId::default(),
            "test_endpoint",
            &config(1, Some(1)),
            &None,
            &relation,
            Weak::new(),
            CancellationToken::new(),
            false,
            sink,
            Default::default(),
        );
        // The Glue client converts every schema of the table, and fails on this column.
        TOKIO.block_on(warehouse.add_column("t", "at", PrimitiveType::Timestamptz));
        let row = r#"{"id": 1, "b": true, "i": null, "s": "a"}"#;
        let rows = Updates::from_json(published_schema(&relation), &[(1, row)]).unwrap();
        let batch = engine.output_batch(&relation, rows.rows(), &[1]).unwrap();

        let error = encode(&mut endpoint, batch).unwrap_err().to_string();

        assert!(error.contains("timestamptz"), "{error}");
        assert!(!error.contains("retries"), "{error}");
        // No retry ran, and the loss is an error, so the health is unchanged.
        assert!(healths_since(&endpoint, 0).is_empty());
    }

    /// A table that changes before every commit makes the connector give the batch up after
    /// `max_retries` rewrites.
    #[engine_test]
    pub fn rewrites_count_against_max_retries(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let (mut endpoint, catalog) = endpoint_with(
            &warehouse,
            1,
            true,
            Some(1),
            Faults::default(),
            CancellationToken::new(),
        );
        // Two loads per write, so 3 or more writes would commit.
        catalog.faults.lock().unwrap().schema_changes = 5;

        encode(&mut endpoint, inserts(engine, &sample_rows(10))).unwrap();

        assert_eq!(snapshots(&warehouse), 0);
        assert_loss_not_in_health(&endpoint);
    }

    /// A row whose weight spans several `fill` calls is written once per unit of weight.
    #[engine_test]
    pub fn a_weight_can_span_chunks(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = value_relation();
        let (sink, _) = TOKIO.block_on(warehouse.flaky_sink("t", &relation, Faults::default()));
        let layout = TOKIO.block_on(sink.begin()).unwrap();
        let batch = engine
            .output_batch(&relation, &sample_rows(2), &[3, -2])
            .unwrap();
        let format = RecordFormat::Parquet(iceberg_output_serde_config());
        let range = batch.split(1, format).unwrap().remove(0);
        let cursor = range.cursor().unwrap();
        let mut rows = cursor.arrow_sink(layout.row_schema()).unwrap();
        let mut change_log = ChangeLog::new(cursor, &relation.name, None, false);

        // One operation per call.
        let mut all = Vec::new();
        for _ in 0..10 {
            let mut ops = Vec::new();
            let more = change_log.fill(rows.as_mut(), &mut ops, 1, &mut |e| panic!("{e}"));
            assert!(ops.len() <= 1);
            all.extend(ops);
            if !matches!(more, Ok(true)) {
                break;
            }
        }
        all.sort();
        assert_eq!(all, ["d", "d", "i", "i", "i"]);
    }

    /// A `fill` call ends when the texts of its rows fill the sink, with an index and without.
    #[engine_test]
    pub fn long_texts_end_a_chunk(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = value_relation();
        let key = key_relation();
        let (sink, _) = TOKIO.block_on(warehouse.flaky_sink("t", &relation, Faults::default()));
        let layout = TOKIO.block_on(sink.begin()).unwrap();
        let rows = rows::with_long_texts(&sample_rows(160), "string");
        let few = rows.slice(0, 2);
        let batches = [
            (engine.output_batch(&relation, &few, &[100, -60]), None),
            (
                engine.indexed_output_batch(&key, &relation, &rows, &[1; 160]),
                Some(&key),
            ),
        ];
        for (batch, key) in batches {
            let format = RecordFormat::Parquet(iceberg_output_serde_config());
            let range = batch.unwrap().split(1, format).unwrap().remove(0);
            let cursor = range.cursor().unwrap();
            let mut rows = cursor.arrow_sink(layout.row_schema()).unwrap();
            let mut change_log = ChangeLog::new(cursor, &relation.name, key, key.is_some());
            let mut counts = Vec::new();
            loop {
                let mut ops = Vec::new();
                let more =
                    change_log.fill(rows.as_mut(), &mut ops, usize::MAX, &mut |e| panic!("{e}"));
                assert_eq!(rows.finish().unwrap().num_rows(), ops.len());
                counts.push(ops.len());
                if !matches!(more, Ok(true)) {
                    break;
                }
            }
            rows::check_byte_limit(&counts, 160);
        }
    }

    /// With an index, each key is one operation, also when each `fill` call holds only one.
    #[engine_test]
    pub fn indexed_changes_can_span_chunks(engine: &dyn ConnectorTestEngine) {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let relation = value_relation();
        let key = key_relation();
        let (sink, _) = TOKIO.block_on(warehouse.flaky_sink("t", &relation, Faults::default()));
        let layout = TOKIO.block_on(sink.begin()).unwrap();
        // Key 0 is inserted, key 1 is updated (rows 1 and 3), and key 2 is deleted.
        let rows = sample_rows(4);
        let bigint = rows.schema().index_of("bigint").unwrap();
        let mut columns = rows.columns().to_vec();
        columns[bigint] = Arc::new(Int64Array::from(vec![0, 1, 2, 1]));
        let rows = RecordBatch::try_new(rows.schema(), columns).unwrap();
        let batch = engine
            .indexed_output_batch(&key, &relation, &rows, &[1, -1, -1, 1])
            .unwrap();
        let format = RecordFormat::Parquet(iceberg_output_serde_config());
        let range = batch.split(1, format).unwrap().remove(0);
        let cursor = range.cursor().unwrap();
        let mut rows = cursor.arrow_sink(layout.row_schema()).unwrap();
        let mut change_log = ChangeLog::new(cursor, &relation.name, Some(&key), true);

        // One operation per call.
        let mut all = Vec::new();
        for _ in 0..10 {
            let mut ops = Vec::new();
            let more = change_log.fill(rows.as_mut(), &mut ops, 1, &mut |e| panic!("{e}"));
            assert!(ops.len() <= 1);
            all.extend(ops);
            if !matches!(more, Ok(true)) {
                break;
            }
        }
        assert_eq!(all, ["i", "u", "d"]);
        assert_eq!(rows.finish().unwrap().num_rows(), 3);
    }

    /// A catalog that never answers fails the open after [DEFAULT_OPEN_TIME], not after every
    /// retry has timed out.
    #[cfg(test)]
    #[tokio::test(start_paused = true)]
    async fn an_open_that_the_catalog_never_answers_is_bounded() {
        // Takes connections, and never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let config: IcebergWriterConfig = serde_json::from_value(json!({
            "catalog_type": "rest",
            "rest.uri": format!("http://{}", listener.local_addr().unwrap()),
            "table_name": "ns.t",
        }))
        .unwrap();
        let shutdown = CancellationToken::new();

        let error = open("test", &config, &value_relation(), false, &shutdown)
            .await
            .err()
            .unwrap();

        assert!(error.to_string().contains("did not open"), "{error:#}");
    }

    /// A token endpoint that fails with an Iceberg error body does not stop the open: the
    /// connector tries again.
    #[cfg(test)]
    #[tokio::test]
    async fn an_open_retries_a_token_endpoint_error() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        const TOKENS: &str = "/v1/oauth/tokens";
        let server = MockServer::start().await;
        let body = json!({
            "error": {"message": "try later", "type": "ServiceUnavailableException", "code": 503}
        });
        Mock::given(method("POST"))
            .and(path(TOKENS))
            .respond_with(ResponseTemplate::new(503).set_body_json(body))
            .mount(&server)
            .await;
        let config: IcebergWriterConfig = serde_json::from_value(json!({
            "catalog_type": "rest",
            "rest.uri": server.uri(),
            "rest.credential": "client:secret",
            "table_name": "ns.t",
            "max_retries": 1,
        }))
        .unwrap();
        let shutdown = CancellationToken::new();

        let error = open("test", &config, &value_relation(), false, &shutdown)
            .await
            .err()
            .unwrap();

        assert!(format!("{error:#}").contains("try later"), "{error:#}");
        let requests = server.received_requests().await.unwrap();
        let tokens = requests.iter().filter(|r| r.url.path() == TOKENS).count();
        // The first try and one retry.
        assert_eq!(tokens, 2, "{error:#}");
    }

    #[test]
    fn threads_need_an_index() {
        let config: IcebergWriterConfig = serde_json::from_value(json!({
            "catalog_type": "rest",
            "rest.uri": "http://localhost:1",
            "table_name": "ns.t",
            "threads": 2,
        }))
        .unwrap();
        let redactor = SecretRedactor::new();
        let error = IcebergOutputEndpoint::check_config("test_endpoint", &config, false, &redactor)
            .unwrap_err()
            .to_string();
        assert!(error.contains("unique key"), "{error}");
        IcebergOutputEndpoint::check_config("test_endpoint", &config, true, &redactor).unwrap();
    }

    /// The error text of a retry can quote a data file path, so it goes to `debug` only.
    #[cfg(test)]
    #[test]
    fn a_retry_logs_the_error_text_at_debug_only() {
        let warehouse = TOKIO.block_on(TestWarehouse::new());
        let (endpoint, _) = endpoint_with(
            &warehouse,
            1,
            false,
            Some(1),
            Faults::default(),
            CancellationToken::new(),
        );
        let log = crate::test::log_capture::Log::default();
        let _guard = log.set_default();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let mut calls = 0;
        runtime
            .block_on(
                endpoint
                    .inner
                    .retry("writing Iceberg data files", async || {
                        calls += 1;
                        match calls {
                            1 => Err(SinkError::Transient(anyhow!(
                                "cannot write year=2026/customer=42/part-0.parquet"
                            ))),
                            _ => Ok(()),
                        }
                    }),
            )
            .unwrap();

        let (info, debug) = (log.info_and_above(), log.debug());
        assert!(info.contains("writing Iceberg data files failed"), "{info}");
        assert!(!info.contains("customer=42"), "{info}");
        assert!(debug.contains("customer=42"), "{debug}");
    }
}
