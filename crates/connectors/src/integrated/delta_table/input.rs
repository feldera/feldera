use super::nan_skipping::{GuardFloatFilters, guard_float_conjuncts};
use crate::catalog::{ArrowStream, InputCollectionHandle};
use crate::format::InputBuffer;
use crate::integrated::DistributedInput;
use crate::integrated::delta_table::column_mapping::{
    RelabelNestedUdf, field_to_physical, nested_physical_to_logical, physical_name,
    relabel_data_type,
};
use crate::integrated::delta_table::deletion_vector::{
    MaskedFile, ReadMode, filtered_parquet_table, read_deletion_vector,
};
use crate::integrated::delta_table::field_id_adapter::FieldIdAdapterFactory;
use crate::integrated::delta_table::manual::{
    DeltaInputCommand, ManualPhase, ManualTargets, ManualWindow, TargetDecision,
};
use crate::integrated::delta_table::sharing::{SharedTableStorage, SharingClient, open_storage};
use crate::integrated::delta_table::table_error_text;
use crate::integrated::delta_table::{
    ReadSchema, delta_input_serde_config, register_storage_handlers,
};
use crate::transport::{InputEndpoint, InputQueue, InputReaderCommand, IntegratedInputEndpoint};
use crate::{ControllerError, InputConsumer, InputReader, PipelineState};
use anyhow::{Error as AnyError, Result as AnyResult, anyhow, bail};
use arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use arrow::compute::kernels::cmp::eq;
use arrow::compute::{filter_record_batch, is_null, not, prep_null_mask_filter};
use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef, Schema as ArrowSchema, SchemaRef,
};
use async_trait::async_trait;
use atomic::Atomic;
use bytemuck::NoUninit;
use chrono::{DateTime, Utc};
use datafusion::catalog::{ScanArgs, ScanResult, Session, TableProvider};
use datafusion::common::Constraints;
use datafusion::common::arrow::array::RecordBatch;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::tree_node::{TransformedResult, TreeNode};
use datafusion::common::{Column, DFSchema, DataFusionError, ScalarValue};
use datafusion::config::ConfigNonZeroUsize;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::memory_pool::MemoryLimit;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::split_conjunction_owned;
use datafusion::logical_expr::{ScalarUDF, Volatility};
use datafusion::logical_expr::{TableProviderFilterPushDown, TableType};
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_optimizer::pruning::PruningStatistics;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanProperties, PhysicalExpr, SendableRecordBatchStream,
    StatisticsArgs, StatisticsContext, displayable, execute_stream,
};
use datafusion::physical_planner::{DefaultPhysicalPlanner, PhysicalPlanner};
use delta_kernel::PredicateRef;
use delta_kernel::schema::{ColumnMetadataKey, MetadataValue};
use delta_kernel::table_features::ColumnMappingMode;
use deltalake::datafusion::dataframe::DataFrame;
use deltalake::datafusion::execution::context::SQLOptions;
use deltalake::datafusion::logical_expr::{ExprSchemable, SortExpr};
use deltalake::datafusion::prelude::{Expr, SessionConfig, SessionContext, cast, ident, lit};
use deltalake::datafusion::sql::sqlparser::ast::OrderBySort;
use deltalake::datafusion::sql::sqlparser::dialect::GenericDialect;
use deltalake::datafusion::sql::sqlparser::parser::Parser;
use deltalake::datafusion::sql::sqlparser::tokenizer::Token;
use deltalake::delta_datafusion::DataFusionMixins;
use deltalake::delta_datafusion::file_skipping_predicate;
use deltalake::kernel::{
    Action, Add as AddAction, AddCDCFile as AddCdcAction, DeletionVectorDescriptor,
    Remove as RemoveAction,
};
use deltalake::logstore::object_store::ObjectStore;
use deltalake::logstore::{self, IORuntime};
use deltalake::table::builder::ensure_table_uri;
use deltalake::table::config::TablePropertiesExt;
use deltalake::table::state::DeltaTableState;
use deltalake::{DeltaTable, DeltaTableBuilder, DeltaTableError, Path, datafusion};
use feldera_adapterlib::diagnostic::{ConnectorDiagnostic, redact_controller_error};
use feldera_adapterlib::format::{ParseError, StagedInputBuffer};
use feldera_adapterlib::metrics::{ConnectorMetrics, ValueType};
use feldera_adapterlib::transport::{
    InputCommandError, InputQueueEntry, Resume, Watermark, parse_resume_info,
    require_resume_features,
};
use feldera_adapterlib::utils::arrow_layout::order_columns;
use feldera_adapterlib::utils::arrow_timestamps::{check_timestamp_columns, timestamps_to_micros};
use feldera_adapterlib::utils::backoff::calculate_backoff_delay;
use feldera_adapterlib::utils::datafusion::{
    ColumnNameSet, array_to_string, columns_referenced_by_expression,
    columns_referenced_by_order_by, create_session_context_with, execute_query_collect,
    execute_singleton_query, quote_sql_identifier, timestamp_order_key,
    timestamp_to_sql_expression, validate_sql_expression, validate_sql_order_by,
    validate_timestamp_column,
};
use feldera_adapterlib::utils::job_queue::JobQueue;
use feldera_storage::tokio::TOKIO;
use feldera_storage::tokio::TOKIO_DEDICATED_IO;
use feldera_types::adapter_stats::ConnectorHealth;
use feldera_types::config::{FtModel, PipelineConfig};
use feldera_types::coordination::{InputFloor, InputShard};
use feldera_types::error::debug_detail;
use feldera_types::program_schema::{Field, Relation};
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::size::ConfigSize;
use feldera_types::transport::delta_table::{
    DeltaTableIngestMode, DeltaTableReaderConfig, DeltaTableTransactionMode,
};
use futures_util::{StreamExt, TryStreamExt};
use roaring::RoaringTreemap;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use std::cmp::min;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::{Display, Write as _};
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::select;
use tokio::sync::watch::{Receiver, Sender, channel};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, sleep};
use tracing::{debug, info, trace, warn};

/// Polling interval when following a delta table.
const POLL_INTERVAL: Duration = Duration::from_millis(1000);

/// How long the `set_target_version` command waits for the pipeline to put
/// the connector in a transaction.  A single-host pipeline does it at once.
/// In a multihost pipeline the coordinator does it between steps.
const MANUAL_JOIN_TIMEOUT: Duration = Duration::from_secs(30);

/// How long the `set_target_version` command waits for a connector that is
/// still starting.
const MANUAL_START_TIMEOUT: Duration = Duration::from_secs(5);

/// How often a connector in the manual transaction mode checks whether the
/// pipeline has put it in a transaction.
const MANUAL_JOIN_POLL_INTERVAL: Duration = Duration::from_millis(10);

/// Default object store timeout. When not explicitly set by the user,
/// we use a large timeout value to avoid this issue:
/// <https://github.com/delta-io/delta-rs/issues/2595>, which is common for
/// tables with large files.
const DEFAULT_OBJECT_STORE_TIMEOUT: &str = "120s";

const REPORT_ERROR: &str =
    "please report this error to developers (https://github.com/feldera/feldera/issues)";

/// Semaphore used to control the number of concurrent reads to the object store
/// as a workaround for <https://github.com/apache/arrow-rs-object-store/issues/14>.
/// (see `max_concurrent_readers` in `DeltaTableReaderConfig`).
static DELTA_READER_SEMAPHORE: std::sync::LazyLock<Semaphore> =
    std::sync::LazyLock::new(|| Semaphore::new(DEFAULT_MAX_CONCURRENT_READERS));

/// Default cap for concurrent Delta object-store reads: the initial token count
/// for `DELTA_READER_SEMAPHORE`, which bounds how many connector queries read at
/// once. It does not bound the scan parallelism *within* one query; that is
/// DataFusion's `target_partitions`, which `create_session_context_with` derives
/// from `io_workers` or the workers on this host unless
/// `DELTA_DF_TARGET_PARTITIONS` overrides it.
const DEFAULT_MAX_CONCURRENT_READERS: usize = 6;

/// Configured `max_concurrent_readers` value (0 = not set by any connector).
/// Used to detect conflicting values of `max_concurrent_readers` during parallel
/// connector initialization.
static MAX_CONCURRENT_READERS: AtomicUsize = AtomicUsize::new(0);

/// Format a DataFusion error, appending actionable guidance when the
/// underlying variant is `ResourcesExhausted` (the shared memory pool ran
/// out). `find_root` walks past `Context(...)` / `ArrowError(...)` wrappers
/// so the check is robust to the deeply nested errors DataFusion typically
/// produces during sort/merge.
fn format_datafusion_error(
    session_ctx: &SessionContext,
    prefix: &str,
    e: &DataFusionError,
) -> String {
    let base = format!("{prefix}: {e:?}");
    if matches!(e.find_root(), DataFusionError::ResourcesExhausted(_)) {
        let memory_limit = session_ctx.runtime_env().memory_pool.memory_limit();
        let current_pool_limit = match memory_limit {
            MemoryLimit::Finite(size) => format!("{} MB", size / 1024 / 1024),
            MemoryLimit::Infinite => "infinite".to_string(),
            MemoryLimit::Unknown => "unknown".to_string(),
        };

        format!(
            "{base}\n\
             DataFusion memory pool is exhausted. Current datafusion memory pool limit: {current_pool_limit}. \
             The query needs more memory than the pool holds; consider setting or increasing \
             'datafusion_memory' (a size such as \"4Gi\") in the pipeline runtime config. If raising the budget is not \
             an option, reduce 'io_workers' / 'workers' or set the env var \
             'DELTA_DF_TARGET_PARTITIONS=1' to scan fewer files at a time, which lowers how much \
             of the scan is held in memory at once.\n"
        )
    } else {
        base
    }
}

/// A positive integer from the environment variable `name`, or `None` when it
/// is unset or does not hold one.
///
/// These are process-wide overrides, so they apply to every Delta Lake
/// connector in the pipeline. A connector setting of the same meaning takes
/// precedence.
fn env_override(endpoint_name: &str, name: &str) -> Option<usize> {
    let value = std::env::var(name).ok()?;
    match value.parse::<usize>() {
        Ok(n) if n > 0 => Some(n),
        _ => {
            warn!(
                "delta_table {endpoint_name}: ignoring {name}={value:?}; expected a positive integer"
            );
            None
        }
    }
}

/// Total decoded bytes a single read may hold across all the files it decodes
/// at once.
///
/// Parquet decode buffers are invisible to the DataFusion memory pool, so
/// `datafusion_memory` does not bound them. What does is the batch size,
/// which DataFusion states in *rows* (8192 by default), leaving the byte total
/// unbounded: a wide row makes one batch arbitrarily large, and up to
/// `target_partitions` files decode at once.
///
/// This is a ceiling, not a target. 1 GiB is chosen so that ordinary tables keep
/// the full 8192-row batch and only unusually wide rows shrink it: across 32
/// scan partitions it takes more than 1 KiB of compressed data per row before
/// the batch gets smaller.
const DECODE_BUDGET_BYTES: u64 = 1024 * 1024 * 1024;

/// Smallest batch the budget may ask for, unless the configured batch size is
/// smaller still. A read whose rows are wide enough to hit this floor exceeds
/// `DECODE_BUDGET_BYTES`, which is deliberate: shrinking batches without limit
/// costs more in per-batch overhead than it saves.
const MIN_BATCH_ROWS: usize = 64;

/// Assumed ratio of decoded bytes to the byte counts the Delta log reports,
/// which are compressed file sizes.
const COMPRESSED_EXPANSION: u64 = 4;

/// How big the Delta log says a read is: bytes on disk and the number of
/// records those bytes hold.
///
/// Both come from the log, so they cost no I/O. `Add.size` is the compressed
/// file size and `Add.stats.numRecords` its row count.
/// [`ReadSize::batch_rows`] divides one by the other, so a read whose files
/// record no row count has no ratio to work from and falls back to the
/// configured batch size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ReadSize {
    bytes: u64,
    records: u64,
}

impl ReadSize {
    fn add(&mut self, bytes: u64, records: u64) {
        self.bytes += bytes;
        self.records += records;
    }

    /// Rows per decoded batch, so that `partitions` readers together stay near
    /// [`DECODE_BUDGET_BYTES`]. `default_rows` is both the starting point and
    /// the ceiling: the budget only ever shrinks a batch.
    ///
    /// `partitions` is how many readers the plan runs at once, which
    /// [`scan_partitions`] reads off the plan rather than assuming.
    fn batch_rows(&self, partitions: usize, default_rows: usize) -> Option<usize> {
        if self.bytes == 0 || self.records == 0 {
            return None;
        }
        let partitions = partitions.max(1) as u64;
        let bytes_per_row = (self.bytes * COMPRESSED_EXPANSION)
            .div_ceil(self.records)
            .max(1);
        let rows = (DECODE_BUDGET_BYTES / partitions / bytes_per_row) as usize;
        // A configured batch size below the floor is what the connector was
        // asked for, so it wins: `clamp` requires `min <= max` and would panic
        // otherwise.
        Some(rows.clamp(MIN_BATCH_ROWS.min(default_rows), default_rows))
    }
}

/// The row count the log records for `add`, or 0 when the writer omitted the
/// `numRecords` statistic or wrote one this cannot parse.
fn add_records(add: &AddAction) -> u64 {
    add.get_stats()
        .ok()
        .flatten()
        .map_or(0, |stats| stats.num_records)
        .max(0) as u64
}

/// How big the log says one `Add` action's file is, or `None` when it records no
/// row count and so leaves no bytes-per-row ratio.
///
/// `Remove` and `cdc` actions carry a size but never a row count, so a read of
/// one is unmeasured and falls back to the configured batch size.
fn add_read_size(add: &AddAction) -> Option<ReadSize> {
    let mut size = ReadSize::default();
    size.add(add.size.max(0) as u64, add_records(add));
    (size.records > 0).then_some(size)
}

/// How many readers `plan` runs at once: the partitions of its leaves, which
/// are its scans, summed because a plan with several scans drives them
/// together.
fn scan_partitions(plan: &Arc<dyn ExecutionPlan>) -> usize {
    let children = plan.children();
    if children.is_empty() {
        return plan.output_partitioning().partition_count();
    }
    children.iter().map(|child| scan_partitions(child)).sum()
}

/// The read size DataFusion derived for `plan`, or `None` unless it reports
/// both a byte total and a row count. `Statistics` states each independently
/// and either may be absent, and one without the other gives no bytes-per-row
/// ratio.
///
/// The Delta snapshot's table provider states the log's own totals here, so a
/// snapshot read is sized without the connector passing anything. The listing
/// tables the connector builds for follow and CDC reads are planned with
/// `collect_statistics` off, so their callers supply a [`ReadSize`] instead.
fn plan_read_size(plan: &dyn ExecutionPlan) -> Option<ReadSize> {
    let statistics = StatisticsContext::new()
        .compute(plan, &StatisticsArgs::new())
        .ok()?;
    Some(ReadSize {
        bytes: *statistics.total_byte_size.get_value()? as u64,
        records: *statistics.num_rows.get_value()? as u64,
    })
}

/// The suffix a read error carries to say which table version produced the data
/// being read, or nothing when the read is not tied to one commit (the initial
/// snapshot spans many).
fn version_suffix(version: Option<i64>) -> String {
    match version {
        Some(version) => format!(" (table version: {version})"),
        None => String::new(),
    }
}

/// Render up to [`DESCRIBED_PATHS`] of `paths` for a log message, followed by a
/// count of the rest.
///
/// A commit can add hundreds of files, and the description it produces is
/// repeated on every retry of the read. Spelling out every path there once
/// cost a customer a 7.5 KB log line every 44 seconds, which pushed everything
/// else out of the pipeline's log buffer.
fn describe_paths<'a>(paths: impl IntoIterator<Item = &'a str>) -> String {
    let mut paths = paths.into_iter();
    let shown: Vec<&str> = paths.by_ref().take(DESCRIBED_PATHS).collect();
    let rest = paths.count();
    let mut description = format!("{shown:?}");
    if rest > 0 {
        let _ = write!(&mut description, " and {rest} more");
    }
    description
}

/// `error` and the sources under it, joined by `: `, leaving out a source
/// whose text `error` already includes.
///
/// The `Display` of some errors drops the cause, for example reqwest's "error
/// sending request" drops a DNS or TLS failure.
fn error_with_sources(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

/// How many file paths a read description names before summarizing the rest.
const DESCRIBED_PATHS: usize = 3;

/// A listing table must be planned without statistics. DataFusion matches them to fields by
/// position against the table schema, which under `mode = 'id'` holds physical `col-<id>` names
/// no file need use, then folds a column it reads as constant into a literal before
/// `PhysicalExprAdapter` runs, and the read returns NULL; a NaN, which parquet-rs leaves out of
/// min/max, folds to another value the same way. Reading every footer to plan costs a round trip
/// per file as well. Only a listing table consults this; the Delta table provider states the
/// log's own statistics either way, so batch sizing keeps them.
fn plan_listing_without_statistics(cfg: SessionConfig) -> SessionConfig {
    cfg.set_bool("datafusion.execution.collect_statistics", false)
}

/// INT96 as microseconds, as delta-rs scans do since 58b1957d; nanoseconds wrap 9999-12-31 to 1816.
fn delta_parquet_format() -> ParquetFormat {
    ParquetFormat::default().with_coerce_int96(Some(
        deltalake::datafusion::common::parquet_config::DFTimeUnit::Microsecond,
    ))
}

/// Refuse a table that may shred VARIANT values: delta-rs reads only the unshredded part and drops
/// the shredded fields without an error.
fn check_no_variant_shredding(
    endpoint_name: &str,
    table: &DeltaTable,
) -> Result<(), ControllerError> {
    let snapshot = table.snapshot().map_err(|e| {
        ControllerError::invalid_transport_configuration(
            endpoint_name,
            &format!("error reading the Delta table protocol: {e}"),
        )
    })?;
    refuse_variant_shredding(endpoint_name, snapshot.protocol())
}

/// [`check_no_variant_shredding`] for one protocol, also checked on each followed commit.
fn refuse_variant_shredding(
    endpoint_name: &str,
    protocol: &deltalake::kernel::Protocol,
) -> Result<(), ControllerError> {
    let shredding = [protocol.reader_features(), protocol.writer_features()]
        .into_iter()
        .flatten()
        .flatten()
        .find(|f| matches!(f.as_ref(), "variantShredding" | "variantShredding-preview"));
    match shredding {
        Some(feature) => Err(ControllerError::invalid_transport_configuration(
            endpoint_name,
            &format!(
                "the Delta table enables '{}', which this connector cannot read: shredded \
                 VARIANT fields would be lost. Read a table without VARIANT shredding.",
                feature.as_ref()
            ),
        )),
        None => Ok(()),
    }
}

/// Whether a `table_builder.load()` failure is transient and worth retrying.
///
/// There is no strongly-typed way to identify these across the transitive
/// dependencies involved, so this checks substrings in a debug-formatted
/// representation of the error:
///
/// - "timeout": the load can get stuck forever in S3 authentication for some
///   configurations (see <https://github.com/delta-io/delta-rs/issues/3768>),
///   surfacing as a timeout on our end.
///
/// - "No table version found" (kernel `EmptyLog`): S3-interop layers (observed
///   against GCS) occasionally answer the delta kernel's version-scoped
///   `start-after` listing of `_delta_log` with zero files even though the
///   commits are actually present -- a real but wrong response to that one
///   request, not a genuinely missing or corrupted table.
fn is_retryable_delta_load_error(e: &DeltaTableError) -> bool {
    let debug = format!("{:?}", e);
    debug.to_ascii_lowercase().contains("timeout") || debug.contains("No table version found")
}

/// Explains a load that failed because the table is catalog-managed and no catalog supplied its commits.
/// Kernel uses the same variant for a catalog version set on an unmanaged table, so match the text.
fn catalog_managed_load_hint(e: &DeltaTableError) -> &'static str {
    match e {
        DeltaTableError::KernelError(delta_kernel::Error::Kernel(
            delta_kernel::KernelError::MaxCatalogVersion(msg),
        )) if msg.starts_with("Max catalog version is required") => {
            ". The table is catalog-managed (the 'catalogManaged' table feature), so its latest \
             commits are in its catalog, and the connector did not get them from the catalog. \
             It cannot open such a table through a storage path."
        }
        _ => "",
    }
}

/// A deletion vector is only in effect when it flags at least one row.
fn is_active_dv(dv: &DeletionVectorDescriptor) -> bool {
    dv.cardinality > 0
}

/// Reports whether this table's files must be read through the object store
/// instead of a [`ListingTable`].
///
/// A `uc://` location carries no path, so a listing built from `root_url() +
/// Add.path` resolves to nothing and reads empty.
fn location_is_unlistable(table: &DeltaTable) -> bool {
    table.log_store().root_url().scheme() == "uc"
}

/// A [`ListingTableUrl`] for one data file of `table`.
///
/// delta-rs percent-decodes an action's path when it reads the log, so `path` is
/// already the object-store key. Appending it as URL segments re-encodes it, which
/// [`ListingTableUrl::try_new`] then undoes exactly once; string-joining it and
/// calling [`ListingTableUrl::parse`] instead would decode a second time (and read
/// a `*` or `[` in a partition value as a glob), silently listing no file at all.
fn file_listing_url(table: &DeltaTable, path: &str) -> AnyResult<ListingTableUrl> {
    let mut url = table.log_store().root_url().clone();
    url.path_segments_mut()
        .map_err(|_| anyhow!("Delta table root cannot be extended with a file path"))?
        .pop_if_empty()
        .extend(path.split('/'));
    ListingTableUrl::try_new(url, None)
        .map_err(|e| anyhow!("invalid file path '{path}' in Delta log action: {e}"))
}

/// A [`ListingTable`] over a list of data files that fails to scan if a file
/// is missing from storage.
///
/// For a file URL that names no object, a [`ListingTable`] lists the URL as a
/// directory instead, finds nothing, and reads no rows without an error.  It
/// also leaves out an empty file.  So the scan compares the files in the
/// [`ListingTable`]'s plan with the files that it was given.  The listing is
/// complete because the connector plans without statistics (see
/// [`plan_listing_without_statistics`]), and only statistics let a `LIMIT`
/// stop it early.
#[derive(Debug)]
struct CheckedListingTable {
    inner: ListingTable,
    expected: Vec<Path>,
    description: String,
}

impl CheckedListingTable {
    /// Fails if `plan` does not read every file in `self.expected`, or if it is
    /// not a plan whose files this can find.
    fn check(&self, plan: &Arc<dyn ExecutionPlan>) -> datafusion::common::Result<()> {
        let mut found = HashSet::new();
        let mut recognized = plan.is::<EmptyExec>();
        plan.apply(|node| {
            if let Some(config) = node
                .downcast_ref::<DataSourceExec>()
                .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
            {
                recognized = true;
                found.extend(
                    config
                        .file_groups
                        .iter()
                        .flat_map(|group| group.iter())
                        .map(|file| file.object_meta.location.clone()),
                );
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if !recognized {
            return Err(DataFusionError::Internal(format!(
                "reading {}: cannot find the data files in the plan for a listing table; {REPORT_ERROR}",
                self.description
            )));
        }
        let missing = self
            .expected
            .iter()
            .filter(|path| !found.contains(*path))
            .collect::<Vec<_>>();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(DataFusionError::Execution(format!(
                "reading {}: the Delta log names data files that are missing from storage or empty: {}.  The connector cannot continue without them.  If possible, restore the files.  A VACUUM whose retention period is shorter than the connector's lag deletes files that the connector has yet to read.",
                self.description,
                describe_paths(missing.iter().map(|path| path.as_ref()))
            )))
        }
    }
}

#[async_trait]
impl TableProvider for CheckedListingTable {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn constraints(&self) -> Option<&Constraints> {
        self.inner.constraints()
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.inner.get_column_default(column)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let plan = self.inner.scan(state, projection, filters, limit).await?;
        self.check(&plan)?;
        Ok(plan)
    }

    async fn scan_with_args<'a>(
        &self,
        state: &dyn Session,
        args: ScanArgs<'a>,
    ) -> datafusion::common::Result<ScanResult> {
        let result = self.inner.scan_with_args(state, args).await?;
        self.check(result.plan())?;
        Ok(result)
    }
}

/// Apply the connector's optional `filter` to `df`, or return `df` unchanged.
/// The expression parses against `df`'s own schema, so `df` must still carry
/// every column the filter names. `relation` names the frame when a caller has
/// more than one (the two CDC sides); pass `None` when `description` already
/// identifies it.
pub(super) fn apply_filter(
    df: DataFrame,
    filter: Option<&str>,
    description: &str,
    relation: Option<&str>,
) -> AnyResult<DataFrame> {
    let Some(filter) = filter else {
        return Ok(df);
    };
    let expr = df
        .parse_sql_expr(filter)
        .map_err(|e| anyhow!("invalid 'filter' expression '{filter}': {e}"))?;
    let frame = relation.map_or(String::new(), |r| format!(" to '{r}'"));
    df.filter(expr).map_err(|e| {
        anyhow!("internal error processing {description}; {REPORT_ERROR}; error applying 'filter'{frame}: {e}")
    })
}

/// Build the `DataFrame` that streams a CDC transaction to the circuit.
///
/// Equivalent (in SQL) to:
///
/// ```sql
/// SELECT * FROM (
///     SELECT * FROM cdc_adds   [WHERE <filter>]
///     EXCEPT ALL
///     SELECT * FROM cdc_removes [WHERE <filter>]
/// ) ORDER BY <order_by>
/// ```
///
/// When `removes_df` is `None`, the set difference is skipped:
///
/// ```sql
/// SELECT * FROM cdc_adds [WHERE <filter>] ORDER BY <order_by>
/// ```
///
/// `EXCEPT ALL` (multiset difference) cancels each Remove row against
/// exactly one matching Add row; plain `EXCEPT` would collapse
/// duplicates and under-count legitimately repeated inserts.
///
/// The optional `filter` is pushed into both sides of the set
/// difference so each Remove only has to cancel against rows that
/// would have been ingested anyway. This also shrinks the inputs to
/// `EXCEPT ALL`, which sorts both relations.
///
/// Each side is filtered separately (see [`apply_filter`]): the two
/// cannot share one parsed `Expr`, because its column references
/// would point at the wrong relation after `except`. (`cdc_adds` and
/// `cdc_removes` are labels for the two sides, not registered tables.)
///
/// `EXCEPT ALL` plans as an anti join on every column;
/// `except_all_cancels_a_rewrite_across_all_types` checks it over every Delta type.
///
/// Free function (not a method on the connector) so a unit test can
/// inspect the resulting logical plan without standing up the full
/// connector.
pub(super) fn build_cdc_dataframe(
    adds_df: DataFrame,
    removes_df: Option<DataFrame>,
    filter: Option<&str>,
    order_by: &str,
    description: &str,
) -> AnyResult<DataFrame> {
    let adds_df = apply_filter(adds_df, filter, description, Some("cdc_adds"))?;

    let result_df = match removes_df {
        None => adds_df,
        Some(removes_df) => {
            let removes_df = apply_filter(removes_df, filter, description, Some("cdc_removes"))?;
            adds_df.except(removes_df).map_err(|e| {
                anyhow!("failed to build the CDC set difference for {description}: {e}. This can happen if the table uses a column type the CDC deduplication step (`EXCEPT ALL`) cannot compare.")
            })?
        }
    };

    let sort_exprs = parse_cdc_order_by(&result_df, order_by)?;
    result_df.sort(sort_exprs).map_err(|e| {
        anyhow!("internal error processing {description}; {REPORT_ERROR}; error applying 'cdc_order_by': {e}")
    })
}

/// Parse the `cdc_order_by` clause into DataFusion sort expressions resolved
/// against df's schema.
///
/// `cdc_order_by` is the body of an ORDER BY clause: a comma-separated list
/// of keys, each optionally annotated with ASC / DESC and NULLS
/// FIRST / NULLS LAST.
pub(super) fn parse_cdc_order_by(df: &DataFrame, order_by: &str) -> AnyResult<Vec<SortExpr>> {
    let mut parser = Parser::new(&GenericDialect)
        .try_with_sql(order_by)
        .map_err(|e| anyhow!("invalid 'cdc_order_by' expression '{order_by}': {e}"))?;
    let order_exprs = parser
        .parse_comma_separated(Parser::parse_order_by_expr)
        .map_err(|e| anyhow!("invalid 'cdc_order_by' expression '{order_by}': {e}"))?;
    if parser.peek_token().token != Token::EOF {
        bail!(
            "invalid 'cdc_order_by' expression '{order_by}': unexpected trailing input near '{}'",
            parser.peek_token()
        );
    }

    order_exprs
        .into_iter()
        .map(|order_expr| {
            let key = df
                .parse_sql_expr(&order_expr.expr.to_string())
                .map_err(|e| anyhow!("invalid 'cdc_order_by' expression '{order_by}': {e}"))?;
            // Match DataFusion's SQL planner defaults: a missing direction is
            // ASC, and missing NULLS follows nulls_max (last for ASC).
            // - https://datafusion.apache.org/user-guide/sql/select.html#order-by-clause
            // - https://datafusion.apache.org/user-guide/configs.html
            let asc = match &order_expr.options.sort {
                Some(OrderBySort::Asc) | None => true,
                Some(OrderBySort::Desc) => false,
                // sqlparser added USING, which `GenericDialect` never parses here; the match must cover it.
                Some(OrderBySort::Using(op)) => bail!(
                    "invalid 'cdc_order_by' expression '{order_by}': ORDER BY USING is not supported: {op}"
                ),
            };
            let nulls_first = order_expr.options.nulls_first.unwrap_or(!asc);
            Ok(key.sort(asc, nulls_first))
        })
        .collect()
}

/// Integrated input connector that reads from a delta table.
pub struct DeltaTableInputEndpoint {
    endpoint_name: String,
    config: DeltaTableReaderConfig,
    datafusion: SessionContext,
    consumer: Box<dyn InputConsumer>,
    distributed: Option<DistributedInput>,
    redactor: Arc<SecretRedactor>,
}

impl DeltaTableInputEndpoint {
    pub fn new(
        endpoint_name: &str,
        config: &DeltaTableReaderConfig,
        pipeline_config: &PipelineConfig,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
        consumer: Box<dyn InputConsumer>,
        distributed: Option<DistributedInput>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        register_storage_handlers();

        // `scan_parallelism` controls how many files DataFusion decodes at once;
        // `batch_size` how many rows each decoded batch holds. Both are
        // per-connector settings, each falling back to a process-wide env var
        // for the case where a running pipeline needs the knob without a
        // config change.
        let target_partitions = config
            .scan_parallelism
            .map(|n| n as usize)
            .or_else(|| env_override(endpoint_name, "DELTA_DF_TARGET_PARTITIONS"));
        if let Some(n) = target_partitions {
            info!("delta_table {endpoint_name}: scanning {n} files at a time");
        }

        let batch_size = config
            .batch_size
            .map(|n| n as usize)
            .or_else(|| env_override(endpoint_name, "DELTA_DF_BATCH_SIZE"));
        if let Some(n) = batch_size {
            info!("delta_table {endpoint_name}: decoding {n} rows per batch");
        }

        // The `SessionContext` shares the pipeline-wide `RuntimeEnv` so that the
        // CDC-mode ORDER BY query spills to the same bounded memory pool and
        // on-disk scratch dir as every other datafusion user in the pipeline.
        // Its object store registry is private; see
        // `create_integrated_input_endpoint`.
        //
        // `target_partitions` inherits `create_session_context_with`'s
        // worker-derived default, and `batch_size` DataFusion's, unless the
        // connector configured them above.
        let datafusion = create_session_context_with(pipeline_config, runtime_env, |cfg| {
            let mut cfg = cfg;
            if let Some(n) = target_partitions {
                cfg = cfg.set_usize("datafusion.execution.target_partitions", n);
            }
            if let Some(n) = batch_size {
                cfg = cfg.set_usize("datafusion.execution.batch_size", n);
            }
            plan_listing_without_statistics(cfg)
        });

        Self {
            endpoint_name: endpoint_name.to_string(),
            config: config.clone(),
            datafusion,
            consumer,
            distributed,
            redactor,
        }
    }
}

impl InputEndpoint for DeltaTableInputEndpoint {
    fn fault_tolerance(&self) -> Option<FtModel> {
        Some(FtModel::AtLeastOnce)
    }

    fn resume_features(&self) -> &'static [&'static str] {
        &[SNAPSHOT_CHUNKS_FEATURE]
    }
}

impl IntegratedInputEndpoint for DeltaTableInputEndpoint {
    fn open(
        self: Box<Self>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<JsonValue>,
    ) -> AnyResult<Box<dyn InputReader>> {
        let reader = DeltaTableInputReader::new(
            self.endpoint_name,
            self.config,
            self.datafusion,
            self.consumer,
            input_handle,
            resume_info,
            self.distributed,
            self.redactor.clone(),
        )
        .map_err(|e| redact_controller_error(e, &self.redactor))?;
        Ok(Box::new(reader))
    }
}

pub(super) struct DeltaTableInputReader {
    sender: Sender<PipelineState>,
    inner: Arc<DeltaTableInputEndpointInner>,
}

#[cfg(any(test, feature = "testing"))]
impl DeltaTableInputReader {
    /// The state last sent to the connector's worker.
    pub(super) fn state(&self) -> PipelineState {
        *self.sender.borrow()
    }
}

/// Whether the table records a change feed after `actions`, or `None` if the
/// commit says nothing about it.
///
/// A `metaData` action carries the whole table configuration, so a key absent
/// from one is off, not unchanged: that is what `ALTER TABLE ... UNSET
/// TBLPROPERTIES` writes. A commit with no `metaData` leaves the state alone.
fn change_data_feed_state(actions: &[Action]) -> Option<bool> {
    actions.iter().rev().find_map(|action| match action {
        Action::Metadata(metadata) => Some(
            metadata
                .configuration()
                .get(ENABLE_CHANGE_DATA_FEED)
                .is_some_and(|value| value.eq_ignore_ascii_case("true")),
        ),
        _ => None,
    })
}

/// For testing only: if this environment variable is set, a distributed
/// connector does not request its snapshot transaction on every host (see
/// `DeltaTableInputEndpointInner::start_distributed_snapshot_transaction`).
/// Instead, each host requests an ordinary transaction when it reads its first
/// records, so that several hosts request one connector's transaction
/// separately, which exercises how the coordinator handles that.
const PER_HOST_SNAPSHOT_TRANSACTIONS_ENV: &str = "FELDERA_TEST_PER_HOST_SNAPSHOT_TRANSACTIONS";

/// Returns an error if a distributed connector cannot honor `config`.
fn validate_distributed(config: &DeltaTableReaderConfig) -> AnyResult<()> {
    // A distributed connector divides the snapshot's files among the hosts,
    // which read their parts in timestamp order together, through the
    // coordinator.  Each range of timestamps would need a transaction that
    // every host joins, which is not supported yet.  Reading a change data
    // feed's rows in `cdc_order_by` order needs a single reader.
    if config.timestamp_column.is_some()
        && config.transaction_mode != DeltaTableTransactionMode::None
    {
        bail!(
            "a distributed DeltaLake connector with 'timestamp_column' requires 'transaction_mode' to be 'none'"
        );
    }
    if config.is_cdc() {
        bail!(
            "a distributed DeltaLake connector does not support 'cdc' mode, because 'cdc_order_by' requires a single reader"
        );
    }
    // Only the home host follows the table, and it starts as soon as it has
    // read its own part of the snapshot.  The changes that it reads could then
    // reach the pipeline before the rows that they change, which other hosts
    // are still reading, unless the snapshot's transaction across the hosts
    // holds them back.
    if matches!(config.mode, DeltaTableIngestMode::SnapshotAndFollow)
        && config.transaction_mode == DeltaTableTransactionMode::None
    {
        bail!(
            "a distributed DeltaLake connector in 'snapshot_and_follow' mode requires a 'transaction_mode' other than 'none', so that the host that follows the table does not read changes to rows before the other hosts read those rows from the snapshot"
        );
    }
    Ok(())
}

impl DeltaTableInputReader {
    #[allow(clippy::too_many_arguments)]
    fn new(
        endpoint_name: String,
        mut config: DeltaTableReaderConfig,
        datafusion: SessionContext,
        consumer: Box<dyn InputConsumer>,
        input_handle: &InputCollectionHandle,
        resume_info: Option<JsonValue>,
        distributed: Option<DistributedInput>,
        redactor: Arc<SecretRedactor>,
    ) -> AnyResult<Self> {
        let (sender, receiver) = channel(PipelineState::Paused);

        let resume_info = if let Some(resume_info) = resume_info {
            let resume_info = parse_resume_info::<DeltaResumeInfo>(&resume_info)?;
            match &resume_info {
                DeltaResumeInfo { eoi: true, .. } => {
                    info!(
                        "delta_table {endpoint_name}: skipping connector initialization because the connector is already in the end-of-input state"
                    );
                }
                DeltaResumeInfo {
                    version: Some(version),
                    snapshot_timestamp: Some(snapshot_timestamp),
                    ..
                } => {
                    // The timestamp is a value of the timestamp column, so it goes to `debug`.
                    info!(
                        "delta_table {endpoint_name}: resuming to ingest the initial snapshot from table version {version} at a saved timestamp (timestamp withheld, see the debug level)"
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {endpoint_name}: the saved snapshot timestamp is {}",
                        debug_detail(&snapshot_timestamp.to_string())
                    );
                }
                DeltaResumeInfo {
                    version: Some(version),
                    snapshot_last_file: Some(last_file),
                    ..
                } => {
                    // The path of a data file can hold partition values: `debug` only.
                    info!(
                        "delta_table {endpoint_name}: resuming to ingest the initial snapshot from table version {version} after a saved data file (path withheld, see the debug level)"
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {endpoint_name}: the saved data file is {}",
                        debug_detail(&format!("'{last_file}'"))
                    );
                }
                DeltaResumeInfo {
                    version: Some(version),
                    snapshot_pending: true,
                    ..
                } => {
                    info!(
                        "delta_table {endpoint_name}: resuming to ingest the initial snapshot from table version {version}"
                    );
                }
                DeltaResumeInfo {
                    version: Some(version),
                    ..
                } => {
                    info!(
                        "delta_table {endpoint_name}: resuming in follow mode from table version {version}"
                    );
                }
                DeltaResumeInfo { version: None, .. } => {
                    info!("delta_table {endpoint_name}: resuming from clean state");
                }
            }

            Some(resume_info)
        } else {
            None
        };

        let eoi = if let Some(resume_info) = &resume_info {
            resume_info.eoi
        } else {
            false
        };

        // Used to communicate the status of connector initialization.
        let (init_status_sender, mut init_status_receiver) =
            mpsc::channel::<Result<(), ControllerError>>(1);

        config.validate().map_err(|e| anyhow!("{e}"))?;

        if config.num_parsers == Some(0) {
            bail!("invalid 'num_parsers' value: 'num_parsers' must be greater than 0");
        }

        if distributed.is_some() {
            validate_distributed(&config)?;
        }

        if config.end_version.is_some() && !config.follow() {
            bail!(
                "the 'end_version' property is not valid in '{}' mode; it can only be used when the DeltaLake connector is configured with 'follow', 'snapshot_and_follow', or 'cdc' mode",
                config.mode
            )
        }

        // Rejected rather than ignored: `require` exists to fail loudly when a
        // table records no change data, so silently dropping it in a mode that
        // never reads one is the worst of both. Tested on the configured field
        // and not on `change_feed()`, whose default the environment can set
        // for the whole process: that must not fail every snapshot connector.
        let change_feed_mode = config.follow() && !config.is_cdc();
        if config.change_feed.is_some() && !change_feed_mode {
            bail!(
                "the 'change_feed' property is not valid in '{}' mode; it can only be used when the DeltaLake connector is configured with 'follow' or 'snapshot_and_follow' mode",
                config.mode
            )
        }

        if config.version.is_some()
            && config.end_version.is_some()
            && config.version.unwrap() >= config.end_version.unwrap()
        {
            bail!("'end_version' must be greater than 'version'")
        }

        // If the config specifies max_concurrent_readers, adjust the number of tokens
        // in the semaphore. Connectors are initialized in parallel, so we atomically
        // record the configured value and only adjust the semaphore once.
        if let Some(max_concurrent_readers) = config.max_concurrent_readers {
            let max_concurrent_readers = max_concurrent_readers as usize;

            if max_concurrent_readers == 0 {
                bail!(
                    "invalid 'max_concurrent_readers' value: 'max_concurrent_readers' must be greater than 0"
                );
            }

            let first_setter = match MAX_CONCURRENT_READERS.compare_exchange(
                0,
                max_concurrent_readers,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => true,
                Err(current) if current == max_concurrent_readers => false,
                Err(_) => {
                    bail!(
                        "found conflicting values of the `max_concurrent_readers` attribute: this is a global setting that affects all Delta Lake connectors, and not just the connector where it is specified; if multiple connectors specify `max_concurrent_readers`, they must all use the same value."
                    );
                }
            };

            if first_setter {
                info!(
                    "delta_table {endpoint_name}: adjusting the number of concurrent readers to {max_concurrent_readers}"
                );

                // The semaphore doesn't allow changing the total token count directly, but at this point,
                // while initializing connectors, none of the tokens have been acquired, so we can adjust
                // the total number of tokens by adjusting currently available tokens.
                let available_permits = DELTA_READER_SEMAPHORE.available_permits();
                if max_concurrent_readers > available_permits {
                    DELTA_READER_SEMAPHORE.add_permits(max_concurrent_readers - available_permits);
                } else if max_concurrent_readers < available_permits {
                    DELTA_READER_SEMAPHORE
                        .forget_permits(available_permits - max_concurrent_readers);
                }
            }
        };

        if !config.object_store_config.contains_key("timeout") {
            config.object_store_config.insert(
                "timeout".to_string(),
                DEFAULT_OBJECT_STORE_TIMEOUT.to_string(),
            );
        }

        Self::prepare_unity_config(&config.object_store_config);

        let input_stream = input_handle
            .handle
            .configure_arrow_deserializer(delta_input_serde_config())?;
        let schema = input_handle.schema.clone();

        let endpoint = Arc::new(DeltaTableInputEndpointInner::new(
            &endpoint_name,
            config,
            datafusion,
            consumer,
            schema,
            resume_info.clone(),
            distributed,
            redactor,
        ));

        // This is needed to initialize completed_frontier for the connector. It's not ideal, as the completion
        // status for the frontier will be set to the current time instead of whenever the table version in resume_info
        // was actually processed. The right solution is to checkpoint the frontier with the connector.
        if resume_info.is_some() {
            endpoint.push_resume_status();
        }

        if eoi {
            endpoint
                .metrics
                .phase
                .store(DeltaPhase::Completed, Ordering::Relaxed);
            endpoint.manual.finish(
                resume_info.as_ref().and_then(|status| status.version),
                endpoint.config.follow(),
            );
            endpoint.consumer.eoi();
        } else {
            let endpoint_clone = endpoint.clone();
            thread::Builder::new()
                .name(format!("{endpoint_name}-delta-input-tokio-wrapper"))
                .spawn(move || {
                    TOKIO.block_on(async {
                        let _ = endpoint_clone
                            .worker_task(input_stream, receiver, init_status_sender)
                            .await;
                    })
                })
                .expect("failed to spawn delta connector tokio wrapper thread");

            init_status_receiver.blocking_recv().ok_or_else(|| {
                ControllerError::input_transport_error(
                    &endpoint.endpoint_name,
                    true,
                    anyhow!("worker thread terminated unexpectedly during initialization"),
                )
            })??;
        }

        Ok(Self {
            sender,
            inner: endpoint,
        })
    }

    /// deltalake_catalog_unity expects all configuration settings to be provided as environment variables.
    /// This function sets environment variables for all configuration settings that start with "unity_" or "databricks_".
    fn prepare_unity_config(object_store_config: &HashMap<String, String>) {
        for (key, val) in object_store_config.iter() {
            if key.to_lowercase().starts_with("unity_")
                || key.to_lowercase().starts_with("databricks_")
            {
                // TODO: Audit that the environment access only happens in single-threaded code.
                unsafe { std::env::set_var(key.to_uppercase(), val) };
            }
        }
    }
}

impl InputReader for DeltaTableInputReader {
    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }

    fn startup_choice(&self) -> Option<JsonValue> {
        self.inner.startup_choice.lock().unwrap().clone()
    }

    fn set_input_floor(&self, floor: InputFloor) {
        self.inner.queue.set_input_floor(floor);
    }

    fn command(
        &self,
        command: JsonValue,
    ) -> futures::future::BoxFuture<'static, Result<JsonValue, InputCommandError>> {
        let inner = Arc::clone(&self.inner);
        // The command runs as a task of its own, on the runtime of the
        // connector's other I/O, so that it finishes what it starts even if
        // the client goes away.
        let task = TOKIO.spawn(async move {
            let DeltaInputCommand::SetTargetVersion(target) = DeltaInputCommand::parse(command)?;
            inner.set_target_version(target).await
        });
        Box::pin(async move {
            task.await.unwrap_or_else(|error| {
                Err(InputCommandError::Unavailable(format!(
                    "the connector did not finish the command: {error}"
                )))
            })
        })
    }

    fn request(&self, command: InputReaderCommand) {
        match command {
            InputReaderCommand::Replay { .. } => panic!(
                "replay command is not supported by DeltaTableInputReader; this is a bug, please report it to developers"
            ),
            InputReaderCommand::Extend => {
                let _ = self.sender.send_replace(PipelineState::Running);
            }
            InputReaderCommand::Pause => {
                let _ = self.sender.send_replace(PipelineState::Paused);
            }
            InputReaderCommand::Queue {
                checkpoint_requested,
            } => {
                self.inner.queue(checkpoint_requested);
            }
            InputReaderCommand::Disconnect => {
                let _ = self.sender.send_replace(PipelineState::Terminated);
            }
        }
    }

    fn is_closed(&self) -> bool {
        // This reports the reader as closed once its worker exits, which also
        // happens after the end of input.  [InputReader::is_closed] does not
        // allow that, but here it does no harm: [Self::request] answers
        // [InputReaderCommand::Queue] itself, without the worker, so the
        // controller never finds the reader closed without an answer, and so
        // never removes it.
        self.inner.queue.is_empty() && self.sender.is_closed()
    }
}

impl Drop for DeltaTableInputReader {
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// Strips the `timestamp '...'` or `date '...'` that older checkpoints stored.
fn raw_resume_timestamp(stored: &str) -> &str {
    for prefix in ["timestamp '", "date '"] {
        if let Some(rest) = stored.strip_prefix(prefix)
            && let Some(raw) = rest.strip_suffix('\'')
        {
            return raw;
        }
    }
    stored
}

/// The data files that the hosts of a distributed connector divide for the
/// snapshot (see [`DeltaTableInputEndpointInner::snapshot_share`]).
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
struct SnapshotFiles {
    /// The number of files.
    count: usize,

    /// A hash of the files' paths, in order.
    hash: u64,
}

impl SnapshotFiles {
    fn new(adds: &[AddAction]) -> Self {
        let mut hasher = xxhash_rust::xxh3::Xxh3::new();
        for add in adds {
            hasher.update(add.path.as_bytes());
            hasher.update(&[0]);
        }
        Self {
            count: adds.len(),
            hash: hasher.digest(),
        }
    }
}

/// Resume info stored in each checkpoint for the DeltaTableInputEndpoint.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
struct DeltaResumeInfo {
    /// Table version where the connector stopped reading before the checkpoint,
    /// `None` if the connector hasn't started reading yet.
    ///
    /// If the connector is still processing the initial snapshot, this is the version of the snapshot.
    version: Option<i64>,

    /// The upper bound of timestamps previously ingested as part of the initial snapshot.
    ///
    /// Only set if the connector is still processing the initial snapshot,
    /// and if `timestamp_column` is set in the configuration.
    ///
    /// The connector will resume loading the snapshot from this timestamp after
    /// resuming from a checkpoint. Stored raw, as `cast(<ts> as string)` returns it.
    snapshot_timestamp: Option<String>,

    /// True if the connector reached the end-of-input state.
    eoi: bool,

    /// True if a distributed connector opened the table at `version` to read
    /// its share of the initial snapshot, but has not read any of it yet.  On
    /// resume, the host reads its share at `version`, so that every host reads
    /// the same version even if they stopped at different points.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_pending: bool,

    /// True if a distributed connector with `snapshot_pending` had already
    /// requested the transaction for its share of the snapshot, which every
    /// host joins (see
    /// [`DeltaTableInputEndpointInner::start_distributed_snapshot_transaction`]).
    ///
    /// A host saves this state only if that transaction committed without its
    /// share, for example because the host failed or the pipeline suspended.
    /// The other hosts may then have finished their shares, and they will not
    /// join a new such transaction, so on resume this host reads its share in
    /// a transaction of its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_started: bool,

    /// True if a distributed connector that has not read its snapshot divides
    /// only the files that the snapshot filter can match, according to the
    /// Delta log statistics (see
    /// [`DeltaTableInputEndpointInner::snapshot_share`]).
    ///
    /// Older versions divided all of the files, and did not write this field.
    /// All of the hosts resume from checkpoints that one version wrote, and a
    /// host's checkpoint can come from before or after it opened the table
    /// (`snapshot_pending`).  So that all of the hosts divide the files in the
    /// same way, this version writes the field in both states.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_skips_files: bool,

    /// True if the file skipping of a distributed connector that has not read
    /// its snapshot ignores the statistics of REAL and DOUBLE columns, which
    /// leave out NaN (see [`super::nan_skipping`]).
    ///
    /// Older versions skipped by those statistics and did not write this
    /// field.  Like `snapshot_skips_files`, it keeps the hosts that resume
    /// from their checkpoints dividing the same files.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    snapshot_guards_floats: bool,

    /// For a distributed connector with `snapshot_pending`, the files that
    /// this host listed for the hosts to divide, once it listed them.
    ///
    /// The list depends on the file skipping in Delta Kernel and delta-rs.  A
    /// host that resumes with a version whose file skipping differs would list
    /// different files, while the other hosts may have read their shares of
    /// the recorded list already.  Then some rows would be read twice and
    /// others not at all, so the host fails instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_files: Option<SnapshotFiles>,

    /// The catch-up window that the connector reads after `version` as a transaction of
    /// its own, which it has not committed yet. A connector that opens at this position
    /// continues the window's transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    catchup: Option<CatchupWindow>,

    /// The last data file that the initial snapshot read, in path order. On
    /// resume, the connector reads only the files after it. Set only on one
    /// host and without `timestamp_column`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_last_file: Option<String>,

    /// The label of the snapshot's transaction, if it is still open at
    /// `snapshot_last_file`. A connector that opens at this position
    /// continues the transaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    snapshot_transaction: Option<String>,
}

/// A catch-up window that the connector reads as one transaction: the transaction's label,
/// and the last table version of the window.
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, Clone)]
struct CatchupWindow {
    /// The label of the window's transaction.
    label: Option<String>,

    /// The last table version that the window reads.
    target: i64,
}

impl DeltaResumeInfo {
    /// Checkpoint taken before the connector started ingesting data.
    fn initial() -> Self {
        Self {
            version: None,
            snapshot_timestamp: None,
            eoi: false,
            snapshot_pending: false,
            snapshot_started: false,
            snapshot_skips_files: true,
            snapshot_guards_floats: true,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken after the connector reached the end-of-input state.
    fn eoi() -> Self {
        Self {
            version: None,
            snapshot_timestamp: None,
            eoi: true,
            snapshot_pending: false,
            snapshot_started: false,
            snapshot_skips_files: false,
            snapshot_guards_floats: false,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken in follow mode, after the connector has ingested the initial snapshot
    /// (if any).
    ///
    /// * `version` - the last processed version of the table.
    /// * `eoi` - true if the connector reached the end-of-input state
    ///   (can happen if `end_version` is set in the configuration or if the connector is
    ///   configured to ingest the initial snapshot only).
    fn follow_mode(version: i64, eoi: bool) -> Self {
        Self {
            version: Some(version),
            snapshot_timestamp: None,
            eoi,
            snapshot_pending: false,
            snapshot_started: false,
            snapshot_skips_files: false,
            snapshot_guards_floats: false,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken while the connector is ingesting the initial snapshot.
    ///
    /// * `version` is the version of the table being snapshotted.
    /// * `timestamp` is the raw start of the next slice to ingest.
    fn snapshot_mode(version: i64, timestamp: &str) -> Self {
        Self {
            version: Some(version),
            snapshot_timestamp: Some(timestamp.to_string()),
            eoi: false,
            snapshot_pending: false,
            snapshot_started: false,
            snapshot_skips_files: false,
            snapshot_guards_floats: false,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken after a distributed connector opened the table at
    /// `version` to read the initial snapshot, before it read any of it.
    fn snapshot_pending(version: i64) -> Self {
        Self {
            version: Some(version),
            snapshot_timestamp: None,
            eoi: false,
            snapshot_pending: true,
            snapshot_started: false,
            snapshot_skips_files: true,
            snapshot_guards_floats: true,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: None,
            snapshot_transaction: None,
        }
    }

    /// Checkpoint taken after the snapshot read the files up to `last_file`,
    /// inside the open transaction `transaction`, if any.
    fn snapshot_chunk(version: i64, last_file: String, transaction: Option<String>) -> Self {
        Self {
            version: Some(version),
            snapshot_timestamp: None,
            eoi: false,
            snapshot_pending: false,
            snapshot_started: false,
            snapshot_skips_files: true,
            snapshot_guards_floats: true,
            snapshot_files: None,
            catchup: None,
            snapshot_last_file: Some(last_file),
            snapshot_transaction: transaction,
        }
    }

    fn to_resume(&self) -> Resume {
        let mut seek = serde_json::to_value(self).unwrap();
        // A runtime older than v0.393.0 does not check `required_features`.
        // It takes `version` as a finished snapshot and skips the unread files.
        if self.snapshot_last_file.is_some() {
            require_resume_features(&mut seek, &[SNAPSHOT_CHUNKS_FEATURE]);
        }
        Resume::Seek { seek }
    }
}

/// Default for `snapshot_chunk_size`.
const DEFAULT_SNAPSHOT_CHUNK_SIZE: ConfigSize = ConfigSize::from_gib(10);

/// The DataFusion table that holds one group of the snapshot's files.
const SNAPSHOT_CHUNK_TABLE: &str = "snapshot_chunk";

/// Most groups in one snapshot. Each group plans its query against all the
/// files of the table, so the total cost grows with groups times files.
const MAX_SNAPSHOT_GROUPS: usize = 1000;

/// Splits files of `sizes` bytes into at most [`MAX_SNAPSHOT_GROUPS`] groups
/// of at least `min_bytes` and `min_files`. Only the last group can be smaller.
fn chunk_ranges(sizes: &[u64], min_bytes: u64, min_files: usize) -> Vec<Range<usize>> {
    let min_files = min_files.max(sizes.len().div_ceil(MAX_SNAPSHOT_GROUPS));
    let mut ranges = Vec::new();
    let mut begin = 0;
    let mut bytes = 0u64;
    for (index, size) in sizes.iter().enumerate() {
        bytes = bytes.saturating_add(*size);
        if bytes >= min_bytes && index + 1 - begin >= min_files {
            ranges.push(begin..index + 1);
            begin = index + 1;
            bytes = 0;
        }
    }
    if begin < sizes.len() {
        ranges.push(begin..sizes.len());
    }
    ranges
}

/// Resume feature of a checkpoint between two groups of snapshot files (see
/// [`DeltaResumeInfo::snapshot_last_file`]).
const SNAPSHOT_CHUNKS_FEATURE: &str = "delta_snapshot_chunks";

/// Current phase of a delta table input connector.
#[derive(Copy, Clone, NoUninit)]
#[repr(u8)]
enum DeltaPhase {
    LoadingSnapshot = 0,
    Follow = 1,
    Completed = 2,
}

struct DeltaTableMetrics {
    /// Current phase of the connector (see [DeltaPhase]).
    phase: Atomic<DeltaPhase>,
    /// Unix epoch seconds when this run finished reading the snapshot; 0 if
    /// it has not, including after a resume past the snapshot.
    snapshot_completed_ts: AtomicU64,
    /// Total records this run loaded from the snapshot.
    snapshot_records_total: AtomicU64,
    /// Number of Feldera follow transactions started (`follow-*` labels allocated).
    follow_transaction_starts: AtomicU64,
    /// Number of Feldera snapshot transactions actually started: incremented when a `snapshot-*`
    /// label is propagated to a queue entry, not merely when the label is allocated.
    snapshot_transaction_starts: AtomicU64,
    /// Last ingested Delta table version; [`VERSION_METRIC_UNSET`] until the
    /// first successful ingest.
    last_ingested_version: AtomicU64,
    /// Target Delta table version for the in-flight catchup window;
    /// [`VERSION_METRIC_UNSET`] when no catchup window is active.
    catchup_target_version: AtomicU64,
    /// Commits read from the change data files they recorded.
    commits_from_change_data: AtomicU64,
    /// Commits that recorded no change data and were read from the files they
    /// added and removed instead.
    commits_from_file_actions: AtomicU64,
}

/// Sentinel stored in version gauges before a value is available.
const VERSION_METRIC_UNSET: u64 = u64::MAX;

impl DeltaTableMetrics {
    fn new() -> Self {
        Self {
            phase: Atomic::new(DeltaPhase::LoadingSnapshot),
            snapshot_completed_ts: AtomicU64::new(0),
            snapshot_records_total: AtomicU64::new(0),
            follow_transaction_starts: AtomicU64::new(0),
            snapshot_transaction_starts: AtomicU64::new(0),
            last_ingested_version: AtomicU64::new(VERSION_METRIC_UNSET),
            catchup_target_version: AtomicU64::new(VERSION_METRIC_UNSET),
            commits_from_change_data: AtomicU64::new(0),
            commits_from_file_actions: AtomicU64::new(0),
        }
    }

    fn version_metric(value: u64) -> f64 {
        match value {
            VERSION_METRIC_UNSET => -1.0,
            version => version as f64,
        }
    }

    fn set_last_ingested_version(&self, version: i64) {
        debug_assert!(version >= 0, "Delta table version must be non-negative");
        self.last_ingested_version
            .store(version as u64, Ordering::Relaxed);
    }

    fn set_catchup_target_version(&self, version: i64) {
        debug_assert!(version >= 0, "Delta table version must be non-negative");
        self.catchup_target_version
            .store(version as u64, Ordering::Relaxed);
    }

    fn clear_catchup_target_version(&self) {
        self.catchup_target_version
            .store(VERSION_METRIC_UNSET, Ordering::Relaxed);
    }

    fn last_ingested_version_metric(&self) -> f64 {
        Self::version_metric(self.last_ingested_version.load(Ordering::Relaxed))
    }

    fn catchup_target_version_metric(&self) -> f64 {
        Self::version_metric(self.catchup_target_version.load(Ordering::Relaxed))
    }
}

impl ConnectorMetrics for DeltaTableMetrics {
    fn metrics(&self) -> Vec<(&'static str, &'static str, ValueType, f64)> {
        vec![
            (
                "input_connector_delta_phase",
                "Current phase: 0=loading_snapshot, 1=follow/streaming, 2=completed.",
                ValueType::Gauge,
                self.phase.load(Ordering::Relaxed) as u8 as f64,
            ),
            (
                "input_connector_delta_snapshot_completed_seconds",
                "Unix epoch seconds when this run finished reading the snapshot (0 if it has not, including after a resume past the snapshot).",
                ValueType::Gauge,
                self.snapshot_completed_ts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_delta_snapshot_records_total",
                "Total records this run loaded from the snapshot (0 after a resume past the snapshot).",
                ValueType::Counter,
                self.snapshot_records_total.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_delta_follow_transaction_starts",
                "Number of Feldera follow transactions started by this connector.",
                ValueType::Counter,
                self.follow_transaction_starts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_delta_snapshot_transaction_starts",
                "Number of Feldera snapshot transactions started by this connector.",
                ValueType::Counter,
                self.snapshot_transaction_starts.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_delta_last_ingested_version",
                "Last Delta table version processed by this connector (-1 if none yet).",
                ValueType::Gauge,
                self.last_ingested_version_metric(),
            ),
            (
                "input_connector_delta_catchup_target_version",
                "Target Delta table version for the in-flight catchup window (-1 if none).",
                ValueType::Gauge,
                self.catchup_target_version_metric(),
            ),
            (
                "input_connector_delta_commits_from_change_data",
                "Commits read from the change data files they recorded.",
                ValueType::Counter,
                self.commits_from_change_data.load(Ordering::Relaxed) as f64,
            ),
            (
                "input_connector_delta_commits_from_file_actions",
                "Commits that recorded no change data and were read from the files they added \
                 and removed.",
                ValueType::Counter,
                self.commits_from_file_actions.load(Ordering::Relaxed) as f64,
            ),
        ]
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// In-flight catchup transaction state for follow/CDC modes.
#[derive(Debug, Default)]
struct CatchupFollowState {
    /// Latest Delta version to include in the current Feldera transaction.
    target: Option<i64>,
    /// Label for the current Feldera transaction, if one has been started.
    transaction: Option<Option<String>>,
}

/// A CDC file read straight from the object store rather than through a
/// listing: one carrying an active deletion vector, or any file of a location
/// with no directory to list.
type DirectCdcFile<'a> = (&'a CdcFile<'a>, Option<&'a DeletionVectorDescriptor>);

/// A file's partition values in `partition_value_keys` order, as the key that
/// groups files reading together.
///
/// The outer `Option` is load-bearing: a log that omits a partition column is
/// not a log that records it as NULL, and grouping the two together would let
/// whichever file the log listed first decide the value for both.
type PartitionKey = Vec<Option<Option<String>>>;

/// One data file of a CDC transaction or a snapshot, as the log describes it.
struct CdcFile<'a> {
    path: &'a str,
    partition_values: Option<&'a HashMap<String, Option<String>>>,
    deletion_vector: Option<&'a DeletionVectorDescriptor>,
}

/// The column Delta Lake's change data files carry alongside the table's own
/// columns, naming the change each row represents.
const CHANGE_TYPE_COLUMN: &str = "_change_type";

/// The change types a change feed read applies as retractions, and its
/// complement. Written as a predicate and its negation rather than two lists,
/// so that every row falls in exactly one pass whatever its `_change_type`.
const RETRACTED_CHANGE_TYPES: &str = "_change_type IN ('update_preimage', 'delete')";
const INSERTED_CHANGE_TYPES: &str =
    "_change_type IS NULL OR _change_type NOT IN ('update_preimage', 'delete')";

/// Table property that makes a writer record change data files.
const ENABLE_CHANGE_DATA_FEED: &str = "delta.enableChangeDataFeed";

/// The column a table declares that collides with the change feed's
/// [`CHANGE_TYPE_COLUMN`], if it declares one.
///
/// Delta schemas carry no case-sensitivity information, so the name is matched
/// ignoring case, the way the rest of the connector matches column names (see
/// [`ColumnNameSet`]). Returns the name the table uses, which need not be the
/// spelling the feed uses.
fn reserved_change_type_column(schema: &ArrowSchema) -> Option<&str> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .find(|name| name.eq_ignore_ascii_case(CHANGE_TYPE_COLUMN))
}

/// Iterate a string column as `Option<&str>`, whichever width of string array
/// the read produced.
///
/// A read schema asks for view types ([`ReadSchema`]), so a string column
/// arrives as `Utf8View`; a reader that binds `Utf8` cannot read it. `None`
/// means the column is not a string at all.
fn string_column_iter(column: &ArrayRef) -> Option<Box<dyn Iterator<Item = Option<&str>> + '_>> {
    match column.data_type() {
        ArrowDataType::Utf8 => Some(Box::new(column.as_string::<i32>().iter())),
        ArrowDataType::LargeUtf8 => Some(Box::new(column.as_string::<i64>().iter())),
        ArrowDataType::Utf8View => Some(Box::new(column.as_string_view().iter())),
        _ => None,
    }
}

/// Split `batch` into its table columns and one polarity per row, taken from the
/// change feed's [`CHANGE_TYPE_COLUMN`].
///
/// The column is removed rather than left in place: it is not part of the SQL
/// table, and the record deserializer would otherwise carry a string it discards
/// for every row.
fn take_change_type_polarities(mut batch: RecordBatch) -> AnyResult<(RecordBatch, Vec<bool>)> {
    let index = batch.schema().index_of(CHANGE_TYPE_COLUMN).map_err(|_| {
        anyhow!(
            "internal error reading the Delta change data feed; {REPORT_ERROR}: column '{CHANGE_TYPE_COLUMN}' is missing from the batch"
        )
    })?;
    let column = batch.remove_column(index);
    let change_types = string_column_iter(&column).ok_or_else(|| {
        anyhow!(
            "internal error reading the Delta change data feed; {REPORT_ERROR}: column '{CHANGE_TYPE_COLUMN}' has type {:?}, expected a string column",
            column.data_type()
        )
    })?;

    let polarities = change_types
        .map(|change_type| match change_type {
            Some("insert") | Some("update_postimage") => Ok(true),
            Some("delete") | Some("update_preimage") => Ok(false),
            other => Err(anyhow!(
                "unexpected value {} in the '{CHANGE_TYPE_COLUMN}' column of a Delta change data file; expected one of 'insert', 'update_postimage', 'update_preimage', 'delete'",
                other.map_or_else(|| "NULL".to_string(), |v| format!("'{v}'"))
            )),
        })
        .collect::<AnyResult<Vec<bool>>>()?;

    Ok((batch, polarities))
}

/// How a read decides the polarity of each row it ingests.
#[derive(Clone)]
enum Polarity {
    /// Every row in the frame shares one polarity: `true` inserts, `false` retracts
    Fixed(bool),

    /// `cdc` mode: a predicate over the row decides, `true` meaning delete.
    /// The expression binds columns by index, so it is compiled against the
    /// frame it evaluates (see [`DeltaTableInputEndpointInner::compile_delete_filter`]).
    DeleteFilter(Arc<dyn PhysicalExpr>),

    /// A change feed read: the `_change_type` column decides.
    ChangeType,
}

/// Evaluate a compiled `cdc_delete_filter` against `batch`; returns one polarity
/// per row.
fn eval_delete_filter(expr: &dyn PhysicalExpr, batch: &RecordBatch) -> AnyResult<Vec<bool>> {
    let deletions = expr.evaluate(batch).map_err(|e| {
        anyhow!("internal error evaluating the delete filter expression; {REPORT_ERROR}: {e}")
    })?;

    let array = deletions
        .into_array(batch.num_rows())
        .map_err(|e| {
            anyhow!(
                "internal error converting the result of the delete filter expressions to array; {REPORT_ERROR}: {e}"
            )
        })?;
    let bitmask = array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| {
            anyhow!(
                "internal error converting the result of the delete filter expression to BooleanArray; {REPORT_ERROR}: expected Boolean, found {:?}", array.data_type()
            )
        })?;

    Ok(bitmask
        .into_iter()
        // treat NULLs as inserts.
        .map(|b| !b.unwrap_or(false))
        .collect())
}

/// Where a Delta table is stored.
struct TableSource {
    /// The URL of the table directory.
    url: url::Url,
    /// The object store to read the table from, with `/` at the root of the
    /// bucket or container. `None` if delta-rs derives the store from `url`
    /// and the storage options.
    store: Option<Arc<dyn ObjectStore>>,
}

struct DeltaTableInputEndpointInner {
    endpoint_name: String,
    schema: Relation,
    config: DeltaTableReaderConfig,
    consumer: Box<dyn InputConsumer>,
    datafusion: SessionContext,

    /// Index of the last transaction initiated by this connector.
    ///
    /// This is different from the transaction ID assigned to the transaction by the controller.
    /// Used for debugging to track the number of transactions initiated by this connector.
    transaction_index: AtomicUsize,

    /// The latest resume status of this endpoint:
    /// * Initialized to `None` or `Some(version)` (when resume_info is specified) on initialization.
    /// * Updated to `Some(new_version)` after advancing to the next table version in the transaction log
    ///   in follow mode or after ingesting the initial snapshot.
    last_resume_status: Mutex<Option<DeltaResumeInfo>>,

    /// The latest checkpointable status of this endpoint.
    last_checkpointable_status: Mutex<DeltaResumeInfo>,

    queue: Arc<InputQueue<QueueEntry, StagedInputBuffer>>,
    metrics: Arc<DeltaTableMetrics>,

    /// Active catchup Feldera transaction, shared between the follow loop and `execute_df`.
    catchup_follow_state: Mutex<CatchupFollowState>,

    /// SQL columns the connector actually reads (skippable unused columns
    /// removed when `skip_unused_columns` is set). One input to which Delta
    /// columns are kept; see [`needs_column`](DeltaTableInputEndpointInner::needs_column).
    /// Derived once from the immutable SQL schema.
    used_sql_columns: OnceLock<ColumnNameSet>,

    /// SQL columns named by the connector's own expressions -- `filter`,
    /// `snapshot_filter`, `cdc_delete_filter`, `cdc_order_by`. These are kept
    /// even when marked unused, so the expressions can resolve them. Derived
    /// once from the immutable config.
    config_referenced_columns: OnceLock<ColumnNameSet>,

    /// Table handle whose snapshot supplies the schema used to read the table's
    /// data files. Set to the open table once it is loaded, so it is always
    /// present before any data is read. The version it reflects only ever moves
    /// forward (see [`schema_snapshot`](Self::schema_snapshot)):
    ///
    /// * Snapshot mode leaves it at the opened version.
    /// * While following, each commit's data is read against the schema that was
    ///   active when that commit was written: [`advance_schema`](Self::advance_schema)
    ///   adopts the new schema whenever a commit carries a `metaData` action. A
    ///   renamed column keeps its physical `col-<uuid>` name, a column added
    ///   later null-fills for earlier commits, and a dropped column is ignored
    ///   once gone.
    schema_table: Mutex<Option<Arc<DeltaTable>>>,

    /// The object store of a table on a Delta Sharing server, which
    /// [`table_source`](Self::table_source) opens on its first call.
    shared_table: tokio::sync::OnceCell<SharedTableStorage>,

    /// Whether the table records a change feed, as of the last `metaData`
    /// action the connector read.
    ///
    /// Seeded at startup by [`validate_change_data_feed`](Self::validate_change_data_feed),
    /// so the warning below fires on the transition rather than on every commit
    /// of a table that never recorded one.
    change_data_feed_enabled: AtomicBool,

    /// For a distributed connector, this host's part of the input and the
    /// table version that host 0 chose.
    distributed: Option<DistributedInput>,
    redactor: Arc<SecretRedactor>,

    /// On host 0 of a distributed connector, the table version that it opened,
    /// for the other hosts to read the snapshot at (see
    /// [`InputReader::startup_choice`]).
    startup_choice: Mutex<Option<JsonValue>>,

    /// The label of the snapshot transaction that
    /// [`Self::start_distributed_snapshot_transaction`] requested, or that
    /// [`Self::continue_snapshot_transaction`] continues, until the snapshot
    /// query takes it.
    started_snapshot_transaction: Mutex<Option<Option<Option<String>>>>,

    /// The label of the last snapshot transaction that the metric
    /// `snapshot_transaction_starts` counted.
    counted_snapshot_transaction: Mutex<Option<Option<String>>>,

    /// In the manual transaction mode, the targets that the client sets with
    /// the `set_target_version` command.
    manual: ManualTargets,
}

#[derive(Debug, Clone)]
enum QueueEntry {
    /// Resume info for the connector after processing this queue entry.
    ResumeInfo(Option<DeltaResumeInfo>),

    /// Sent after failing to read a delta log entry, before retrying or
    /// declaring a fatal error. Makes sure that the connector can be checkpointed
    /// between retries.
    ///
    /// Note: this is not the actual transaction rollback: the current transaction,
    /// if any, will be committed, except for a transaction that must hold all
    /// of its input, which stays open (see
    /// [`DeltaTableInputEndpointInner::commits_transaction_on_error`]).
    Rollback,
}

impl DeltaTableInputEndpointInner {
    #[allow(clippy::too_many_arguments)]
    fn new(
        endpoint_name: &str,
        config: DeltaTableReaderConfig,
        datafusion: SessionContext,
        consumer: Box<dyn InputConsumer>,
        schema: Relation,
        resume_info: Option<DeltaResumeInfo>,
        distributed: Option<DistributedInput>,
        redactor: Arc<SecretRedactor>,
    ) -> Self {
        // A distributed connector that reads its snapshot in timestamp order
        // on more than one host orders its input with the other hosts.
        let mut queue = InputQueue::new(consumer.clone());
        if config.timestamp_column.is_some()
            && distributed
                .as_ref()
                .is_some_and(|distributed| distributed.shard.n_hosts() > 1)
        {
            queue = queue.synchronized();
        }
        let queue = Arc::new(queue);

        let metrics = Arc::new(DeltaTableMetrics::new());
        consumer.set_custom_metrics(Arc::clone(&metrics) as Arc<dyn ConnectorMetrics>);

        let resume_status = resume_info.unwrap_or_else(DeltaResumeInfo::initial);

        datafusion.add_analyzer_rule(Arc::new(GuardFloatFilters));

        let endpoint = Self {
            endpoint_name: endpoint_name.to_string(),
            schema,
            config,
            consumer,
            datafusion,
            transaction_index: AtomicUsize::new(0),

            // Set version to None by default so that the connector is checkpointable in the initial state.
            last_resume_status: Mutex::new(Some(resume_status.clone())),

            last_checkpointable_status: Mutex::new(resume_status),
            queue,
            metrics,
            catchup_follow_state: Mutex::new(CatchupFollowState::default()),
            used_sql_columns: OnceLock::new(),
            config_referenced_columns: OnceLock::new(),
            schema_table: Mutex::new(None),
            shared_table: tokio::sync::OnceCell::new(),
            change_data_feed_enabled: AtomicBool::new(false),
            distributed,
            redactor,
            startup_choice: Mutex::new(None),
            started_snapshot_transaction: Mutex::new(None),
            counted_snapshot_transaction: Mutex::new(None),
            manual: ManualTargets::new(),
        };
        // In a statement of its own, so that the lock is released before the window is
        // continued.
        let window = endpoint
            .last_checkpointable_status
            .lock()
            .unwrap()
            .catchup
            .clone();
        if let Some(window) = window {
            endpoint.continue_catchup_window(window);
        }
        let transaction = endpoint
            .last_checkpointable_status
            .lock()
            .unwrap()
            .snapshot_transaction
            .clone();
        if let Some(label) = transaction {
            endpoint.continue_snapshot_transaction(label);
        }
        endpoint
    }

    /// Continues the snapshot transaction `label` that the connector was
    /// reading in groups of files when the pipeline stopped, if the pipeline
    /// resumed it. Otherwise, the connector reads the rest of the snapshot, after
    /// its position, in a new transaction.
    fn continue_snapshot_transaction(&self, label: String) {
        let continues = self.config.transaction_mode != DeltaTableTransactionMode::None
            && self.distributed.is_none()
            && self.queue.resume_transaction(Some(&label));
        if !continues {
            info!(
                "delta_table {}: the snapshot transaction '{label}' is not open; reading the rest of the snapshot without it",
                &self.endpoint_name
            );
            self.last_checkpointable_status
                .lock()
                .unwrap()
                .snapshot_transaction = None;
            if let Some(status) = self.last_resume_status.lock().unwrap().as_mut() {
                status.snapshot_transaction = None;
            }
            return;
        }
        info!(
            "delta_table {}: continuing the snapshot transaction '{label}'",
            &self.endpoint_name
        );
        self.reserve_transaction_index(&label);
        // The metric counted this transaction when it started.
        *self.counted_snapshot_transaction.lock().unwrap() = Some(Some(label.clone()));
        *self.started_snapshot_transaction.lock().unwrap() = Some(Some(Some(label)));
    }

    /// Queues the position that the endpoint resumes at. The position is the
    /// endpoint's status, not the checkpoint's, because the status drops a
    /// transaction that the endpoint does not continue.
    fn push_resume_status(&self) {
        let status = self.last_resume_status.lock().unwrap().clone();
        self.queue.push_with_aux(
            (None, Vec::new()),
            Utc::now(),
            QueueEntry::ResumeInfo(status),
        );
    }

    /// Makes later transaction labels differ from `label`, which an earlier
    /// run of the connector took.
    fn reserve_transaction_index(&self, label: &str) {
        if let Some(index) = label
            .rsplit_once('-')
            .and_then(|(_, index)| index.parse::<usize>().ok())
        {
            self.transaction_index
                .fetch_max(index + 1, Ordering::AcqRel);
        }
    }

    /// The position after table version `version` in follow mode. A version inside a catch-up
    /// window leaves the window's transaction open, unless `commit_transaction`, and the
    /// position then names the window.
    fn follow_resume_info(&self, version: i64, commit_transaction: bool) -> DeltaResumeInfo {
        let mut resume_info =
            DeltaResumeInfo::follow_mode(version, self.config.end_version == Some(version));
        if !commit_transaction {
            resume_info.catchup = self.open_catchup_window();
        }
        resume_info
    }

    /// The catch-up window that the connector reads as a transaction of its own, if one is
    /// open.
    fn open_catchup_window(&self) -> Option<CatchupWindow> {
        if !self.reads_windows() {
            return None;
        }
        let state = self.catchup_follow_state.lock().unwrap();
        Some(CatchupWindow {
            label: state.transaction.clone()?,
            target: state.target?,
        })
    }

    /// Continues the catch-up window that the connector was reading when the pipeline stopped,
    /// with the window's target and label, if the pipeline resumed the window's transaction
    /// with what the connector had read of it: the connector is the initiator of the
    /// transaction again.
    ///
    /// A position can name a window whose transaction is not open: the pipeline restarted
    /// from a checkpoint, or the transaction ended without the connector. The connector then
    /// continues nothing, as in another transaction mode, and reads what follows its position
    /// as it does after any restart. Its position names no window until it starts one.
    ///
    /// # Arguments
    ///
    /// * `window` - The window that the position of the connector names.
    fn continue_catchup_window(&self, window: CatchupWindow) {
        let continues = self.reads_windows()
            && self.distributed.is_none()
            && self.queue.resume_transaction(window.label.as_deref());
        if !continues {
            info!(
                "delta_table {}: the catch-up transaction {:?} is not open; reading on without it",
                &self.endpoint_name, window.label
            );
            self.last_checkpointable_status.lock().unwrap().catchup = None;
            if let Some(status) = self.last_resume_status.lock().unwrap().as_mut() {
                status.catchup = None;
            }
            return;
        }
        info!(
            "delta_table {}: continuing the catch-up transaction {:?} up to table version {}",
            &self.endpoint_name, window.label, window.target
        );
        {
            let mut state = self.catchup_follow_state.lock().unwrap();
            state.target = Some(window.target);
            state.transaction = Some(window.label.clone());
        }
        self.metrics.set_catchup_target_version(window.target);
        // Later windows take labels of their own.
        if let Some(label) = window.label.as_deref() {
            self.reserve_transaction_index(label);
        }
    }

    /// Returns true in the manual transaction mode, in which the client sets
    /// the table version that the connector reads up to.
    fn is_manual(&self) -> bool {
        self.config.transaction_mode == DeltaTableTransactionMode::Manual
    }

    /// Returns true if the connector reads the table's log in windows: each
    /// window is the versions up to a target, in one transaction.  The
    /// `catchup` mode takes the table's latest version as the target, and the
    /// `manual` mode takes the target from the client.
    fn reads_windows(&self) -> bool {
        matches!(
            self.config.transaction_mode,
            DeltaTableTransactionMode::Catchup | DeltaTableTransactionMode::Manual
        )
    }

    /// Flushes queued input to the circuit, for [InputReaderCommand::Queue].
    ///
    /// The flush stops after the position that follows a group of snapshot
    /// files, so that the pipeline gets each such position. With
    /// `checkpoint_requested`, the flush also stops after any other position,
    /// and after a rollback.
    fn queue(&self, checkpoint_requested: bool) {
        let stop_at = |entry: &QueueEntry| match entry {
            QueueEntry::ResumeInfo(Some(position)) => {
                checkpoint_requested || position.snapshot_last_file.is_some()
            }
            QueueEntry::ResumeInfo(None) => false,
            QueueEntry::Rollback => checkpoint_requested,
        };

        let (total, _, resume_info) = self.queue.flush_with_aux_until(&stop_at);
        let resume_status = match resume_info.last() {
            None => self.last_resume_status.lock().unwrap().clone(),
            Some((_ts, QueueEntry::ResumeInfo(resume_info))) => resume_info.clone(),
            Some((_ts, QueueEntry::Rollback)) => {
                Some(self.last_checkpointable_status.lock().unwrap().clone())
            }
        };

        self.last_resume_status
            .lock()
            .unwrap()
            .clone_from(&resume_status);
        if let Some(resume_status) = &resume_status {
            self.last_checkpointable_status
                .lock()
                .unwrap()
                .clone_from(resume_status);
        }

        let resume = match resume_status {
            None => Resume::Barrier,
            Some(delta_resume_info) => delta_resume_info.to_resume(),
        };

        // We use the same format (DeltaResumeInfo) for resume info and watermark metadata.
        self.consumer.extended(
            total,
            Some(resume),
            resume_info
                .into_iter()
                .filter_map(|(timestamp, metadata)| match metadata {
                    QueueEntry::ResumeInfo(resume_info) => Some(Watermark::new(
                        timestamp,
                        resume_info.map(|mut m| {
                            // Between groups, the snapshot's version is not processed yet.
                            if m.snapshot_last_file.is_some() {
                                m.version = None;
                            }
                            serde_json::to_value(m).unwrap()
                        }),
                    )),
                    QueueEntry::Rollback => None,
                })
                .collect(),
        );
    }

    /// Returns true if this host follows the table's log after the snapshot.
    ///
    /// The log is a single sequence of commits, so only one host of a
    /// distributed connector follows it: the home host.  The other hosts stop
    /// after their part of the snapshot.
    fn follows(&self) -> bool {
        self.config.follow()
            && self
                .distributed
                .as_ref()
                .is_none_or(|distributed| distributed.shard.is_home())
    }

    /// On a host other than host 0 of a distributed connector, returns the
    /// table version that host 0 chose, which this host must read the snapshot
    /// at.  Returns `None` on host 0 and for a connector that is not
    /// distributed.
    ///
    /// Only a host that has no version to resume from may call this: a host
    /// that resumes uses its own version, and host 0 may then have chosen none.
    fn chosen_version(&self) -> Result<Option<u64>, ControllerError> {
        let Some(distributed) = &self.distributed else {
            return Ok(None);
        };
        if distributed.shard.is_leader() {
            return Ok(None);
        }
        let Some(choice) = &distributed.choice else {
            return Err(ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                "the coordinator did not provide the table version that host 0 chose for this distributed connector",
            ));
        };
        serde_json::from_value::<u64>(choice.clone())
            .map(Some)
            .map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!(
                        "invalid table version {choice} from host 0 for this distributed connector: {e}"
                    ),
                )
            })
    }

    fn catchup_target(&self) -> Option<i64> {
        self.catchup_follow_state.lock().unwrap().target
    }

    fn begin_catchup_window(&self, target: i64) {
        let mut state = self.catchup_follow_state.lock().unwrap();
        if state.target.is_none() {
            state.target = Some(target);
            state.transaction = self.new_follow_transaction_label();
            self.metrics.set_catchup_target_version(target);
        }
    }

    /// Return the label for the current catchup Feldera transaction, allocating a new one if
    /// the previous transaction was committed (for example after a `Rollback` queue entry).
    fn catchup_follow_start_transaction(&self) -> Option<Option<String>> {
        let mut state = self.catchup_follow_state.lock().unwrap();
        if state.transaction.is_none() {
            state.transaction = self.new_follow_transaction_label();
        }
        state.transaction.clone()
    }

    fn reset_catchup_follow_state(&self) {
        *self.catchup_follow_state.lock().unwrap() = CatchupFollowState::default();
        self.metrics.clear_catchup_target_version();
    }

    /// The current catchup Feldera transaction was committed after a partial failure; drop its
    /// label so the next ingest attempt starts a new transaction for the same catchup window.
    fn abandon_catchup_follow_transaction(&self) {
        self.catchup_follow_state.lock().unwrap().transaction = None;
    }

    fn is_snapshot_transaction_label(label: &Option<Option<String>>) -> bool {
        label
            .as_ref()
            .and_then(|l| l.as_ref())
            .is_some_and(|l| l.starts_with("snapshot-"))
    }

    fn follow_start_transaction(
        &self,
        fallback: &Option<Option<String>>,
    ) -> Option<Option<String>> {
        match self.config.transaction_mode {
            // Snapshot ingest passes a `snapshot-*` label via `fallback`; follow/CDC use catchup
            // state to batch Delta log versions.
            DeltaTableTransactionMode::Catchup | DeltaTableTransactionMode::Manual => {
                if Self::is_snapshot_transaction_label(fallback) {
                    self.count_snapshot_transaction_start(fallback);
                    fallback.clone()
                } else {
                    self.catchup_follow_start_transaction()
                }
            }
            DeltaTableTransactionMode::Always | DeltaTableTransactionMode::Snapshot => {
                if Self::is_snapshot_transaction_label(fallback) {
                    self.count_snapshot_transaction_start(fallback);
                }
                fallback.clone()
            }
            DeltaTableTransactionMode::None => None,
        }
    }

    /// Record that a `snapshot-*` Feldera transaction was actually started, i.e., its label was
    /// propagated to a queue entry (and thence to the controller). Counted here rather than where
    /// the label is allocated, so the metric reflects transactions the connector truly started, not
    /// merely intended to start.
    ///
    /// Counts each label once, because each group of snapshot files starts
    /// the same transaction (see [`Self::read_snapshot_chunks`]).
    fn count_snapshot_transaction_start(&self, label: &Option<Option<String>>) {
        let mut counted = self.counted_snapshot_transaction.lock().unwrap();
        if *counted != *label {
            *counted = label.clone();
            self.metrics
                .snapshot_transaction_starts
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn skip_unused_columns(&self) -> bool {
        // Old-style: property in the connector configuration.
        // New-style: property in the table definition.
        self.config.skip_unused_columns || self.schema.skip_unused_columns()
    }

    fn new_follow_transaction_label(&self) -> Option<Option<String>> {
        if matches!(
            self.config.transaction_mode,
            DeltaTableTransactionMode::Always | DeltaTableTransactionMode::Catchup
        ) {
            self.metrics
                .follow_transaction_starts
                .fetch_add(1, Ordering::Relaxed);
            Some(Some(format!(
                "follow-{}",
                self.transaction_index.fetch_add(1, Ordering::Release)
            )))
        } else {
            None
        }
    }

    /// Latest Delta table version to ingest in the current catchup Feldera transaction,
    /// capped by `end_version` when configured.
    async fn catchup_target_version(&self, table: Arc<DeltaTable>) -> Result<i64, AnyError> {
        let latest = self
            .retry(
                "error reading the latest table version for catchup transaction",
                Some("delta-latest-version"),
                move || {
                    let table = Arc::clone(&table);
                    async move { table.get_latest_version().await }
                },
            )
            .await?;
        let latest = latest as i64;
        Ok(match self.config.end_version {
            Some(end_version) => min(latest, end_version),
            None => latest,
        })
    }

    /// Returns true if we haven't completed a snapshot before the checkpoint
    /// that `resume_status` came from was taken, that is, if:
    /// - there is no checkpoint,
    /// - the checkpoint was taken in the initial state,
    /// - the checkpoint was taken mid-snapshot (`snapshot_timestamp` is set), or
    /// - the checkpoint was taken before the snapshot started
    ///   (`snapshot_pending` is set), or
    /// - the checkpoint was taken between two file groups of the snapshot
    ///   (`snapshot_last_file` is set).
    fn snapshot_incomplete(resume_status: &Option<DeltaResumeInfo>) -> bool {
        matches!(
            resume_status,
            None | Some(DeltaResumeInfo { version: None, .. })
                | Some(DeltaResumeInfo {
                    snapshot_timestamp: Some(_),
                    ..
                })
                | Some(DeltaResumeInfo {
                    snapshot_pending: true,
                    ..
                })
                | Some(DeltaResumeInfo {
                    snapshot_last_file: Some(_),
                    ..
                })
        )
    }

    /// For a distributed connector that has not started its snapshot, records
    /// that it opened `table` for the snapshot, so that a checkpoint taken
    /// before it reads anything holds the version.
    ///
    /// Without this, such a checkpoint would hold no version.  On resume, the
    /// host would then need host 0's choice, which a host 0 at end of input
    /// does not make, or which names a newer version than the one that the
    /// hosts that finished their shares read.
    fn record_snapshot_version(&self, table: &DeltaTable) {
        let mut last_resume_status = self.last_resume_status.lock().unwrap();
        if self.distributed.is_some()
            && self.config.snapshot()
            && matches!(
                *last_resume_status,
                Some(DeltaResumeInfo {
                    version: None,
                    eoi: false,
                    ..
                })
            )
        {
            // We verified that the table version is not None in `open_table`.
            let pending = DeltaResumeInfo {
                snapshot_skips_files: last_resume_status
                    .as_ref()
                    .is_some_and(|status| status.snapshot_skips_files),
                snapshot_guards_floats: last_resume_status
                    .as_ref()
                    .is_some_and(|status| status.snapshot_guards_floats),
                ..DeltaResumeInfo::snapshot_pending(table.version().unwrap() as i64)
            };
            *last_resume_status = Some(pending.clone());
            *self.last_checkpointable_status.lock().unwrap() = pending;
        }
    }

    /// For a distributed connector that reads its snapshot in a transaction,
    /// waits until the connector runs, through `receiver`, and then requests
    /// the transaction, before this host reads.  A paused connector does not
    /// request it, because the transaction would stay open, holding back
    /// output and checkpoints, until the connector reads its part.
    ///
    /// For testing only, setting [PER_HOST_SNAPSHOT_TRANSACTIONS_ENV] in the
    /// environment skips this, so that each host requests an ordinary
    /// transaction when it reads its first records.
    ///
    /// Otherwise, a host requests the transaction only when it reads its first
    /// records, and a host whose part of the snapshot has no files never
    /// requests it.  The request marks the transaction as one that every host
    /// requests, so the coordinator commits it only after every host has
    /// committed its part of the snapshot.  The snapshot query reuses the label (see
    /// [`Self::snapshot_transaction_label`]), and the snapshot's final queue
    /// entry commits the transaction as usual.
    async fn start_distributed_snapshot_transaction(&self, receiver: &mut Receiver<PipelineState>) {
        // In the manual transaction mode, the command that sets the first
        // target requests the transaction.
        if self.distributed.is_none()
            || self.is_manual()
            || std::env::var_os(PER_HOST_SNAPSHOT_TRANSACTIONS_ENV).is_some()
            || !self.config.snapshot()
            || !Self::snapshot_incomplete(&self.last_resume_status.lock().unwrap())
            || self
                .last_resume_status
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|status| status.snapshot_started)
        {
            return;
        }
        wait_running(receiver).await;
        let Some(label) = self.allocate_snapshot_transaction_label() else {
            return;
        };
        self.mark_snapshot_started();
        // Every host makes this request, so the coordinator keeps the
        // transaction open until every host has committed its part.  During a
        // snapshot, every queue entry's resume info is `None`.
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(Utc::now(), QueueEntry::ResumeInfo(None))
                .with_start_transaction_on_all_hosts(label.clone()),
            Vec::new(),
        );
        *self.started_snapshot_transaction.lock().unwrap() = Some(Some(label));
    }

    /// Records in the position of a distributed connector that this host
    /// requested the snapshot's transaction.
    ///
    /// A checkpoint taken after the transaction commits without this host's
    /// share records that this host started it.  Both copies of the status get
    /// the flag: a flush that consumes nothing, because the queue holds the
    /// request until the host joins the transaction, copies the last status
    /// over the checkpointable one.
    fn mark_snapshot_started(&self) {
        let mark_started = |status: &mut DeltaResumeInfo| {
            if status.snapshot_pending {
                status.snapshot_started = true;
            }
        };
        mark_started(&mut self.last_checkpointable_status.lock().unwrap());
        if let Some(status) = self.last_resume_status.lock().unwrap().as_mut() {
            mark_started(status);
        }
    }

    /// Returns the label of the transaction for the snapshot query: the one
    /// that [`Self::start_distributed_snapshot_transaction`] requested, if any,
    /// or a new one.
    fn snapshot_transaction_label(&self) -> Option<Option<String>> {
        self.started_snapshot_transaction
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| self.allocate_snapshot_transaction_label())
    }

    fn allocate_snapshot_transaction_label(&self) -> Option<Option<String>> {
        if matches!(
            self.config.transaction_mode,
            DeltaTableTransactionMode::Always
                | DeltaTableTransactionMode::Snapshot
                | DeltaTableTransactionMode::Catchup
                | DeltaTableTransactionMode::Manual
        ) {
            // The metric is incremented in `follow_start_transaction` when the label is actually
            // propagated, not here where it is merely allocated.
            Some(Some(format!(
                "snapshot-{}",
                self.transaction_index.fetch_add(1, Ordering::Release),
            )))
        } else {
            None
        }
    }

    fn validate_cdc_config(&self) -> Result<(), ControllerError> {
        if self.config.is_cdc() {
            if self.config.cdc_order_by.is_none() {
                return Err(ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    "the DeltaLake connector is configured in 'cdc' mode, but the 'cdc_order_by' property is not set",
                ));
            };

            self.validate_cdc_order_by()?;

            if self.config.cdc_delete_filter.is_none() {
                return Err(ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    "the DeltaLake connector is configured in 'cdc' mode, but the 'cdc_delete_filter' property is not set",
                ));
            }
        } else {
            if self.config.cdc_delete_filter.is_some() {
                return Err(ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    "the 'cdc_delete_filter' property can only be used when 'mode=cdc'",
                ));
            }
            if self.config.cdc_order_by.is_some() {
                return Err(ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    "the 'cdc_order_by' property can only be used with 'mode=cdc'",
                ));
            }
        }

        Ok(())
    }

    async fn worker_task(
        self: Arc<Self>,
        input_stream: Box<dyn ArrowStream>,
        receiver: Receiver<PipelineState>,
        init_status_sender: mpsc::Sender<Result<(), ControllerError>>,
    ) {
        let mut receiver_clone = receiver.clone();
        select! {
            _ = Self::worker_task_inner(self.clone(), input_stream, receiver, init_status_sender) => {
                debug!("delta_table {}: worker task terminated",
                    &self.endpoint_name,
                );
            }
            _ = receiver_clone.wait_for(|state| state == &PipelineState::Terminated) => {
                debug!("delta_table {}: received termination command; worker task canceled",
                    &self.endpoint_name,
                );
            }
        }
        // No worker is left to read a target.
        self.manual.stop();
    }

    /// SQL columns the connector reads, matched case-insensitively against Delta
    /// column names. When `skip_unused_columns` is set, skippable unused columns
    /// are removed. Derived once from the immutable SQL schema and cached.
    fn used_sql_columns(&self) -> &ColumnNameSet {
        self.used_sql_columns.get_or_init(|| {
            ColumnNameSet::from_names(
                self.schema
                    .fields
                    .iter()
                    .filter(|f| !self.skip_unused_columns() || !self.can_skip_column(f))
                    .map(|f| f.name.name()),
            )
        })
    }

    /// Compute the subset of columns in the Delta table schema that occur in the SQL
    /// table declaration.
    ///
    /// Delta schemas carry no case-sensitivity information, so column names are
    /// matched both as-is and lowercased (see [`ColumnNameSet`]).
    fn used_columns(&self) -> Vec<String> {
        let used = self.used_sql_columns();
        self.schema_snapshot()
            .snapshot()
            .expect("Delta table snapshot must be loaded before computing used columns")
            .schema()
            .fields()
            .filter(|f| used.contains(f.name()))
            .map(|f| f.name().to_string())
            .collect()
    }

    fn used_column_list(&self) -> String {
        let columns = self.used_columns();

        columns
            .iter()
            .map(quote_sql_identifier)
            .collect::<Vec<_>>()
            .join(", ")
    }

    /// True if a column's *shape* allows omitting it: no user-visible result
    /// depends on it (`unused`), and omitting it lets us substitute NULL or its
    /// default value (it is nullable or has a default).
    ///
    /// This is the shape-only rule; [`can_skip_column`](Self::can_skip_column)
    /// adds the connector-config check before a column is actually skipped.
    fn is_unused_and_omittable(field: &Field) -> bool {
        field.unused && (field.columntype.nullable || field.default.is_some())
    }

    /// SQL columns named by the connector's own expressions (`filter`,
    /// `snapshot_filter`, `cdc_delete_filter`, `cdc_order_by`), case-folded for
    /// matching. Derived once and cached.
    ///
    /// Endpoint initialization parses these strings first, in every mode, so a
    /// parse error is unreachable here.
    fn config_referenced_columns(&self) -> &ColumnNameSet {
        self.config_referenced_columns.get_or_init(|| {
            let mut columns = BTreeSet::new();
            for expr in [
                &self.config.filter,
                &self.config.snapshot_filter,
                &self.config.cdc_delete_filter,
            ]
            .into_iter()
            .flatten()
            {
                columns.extend(columns_referenced_by_expression(expr).unwrap_or_default());
            }
            if let Some(order_by) = &self.config.cdc_order_by {
                columns.extend(columns_referenced_by_order_by(order_by).unwrap_or_default());
            }
            ColumnNameSet::from_names(columns)
        })
    }

    /// Validate the filter expressions that apply in every mode: 'filter' and
    /// 'snapshot_filter'. The CDC expressions are validated by
    /// [`validate_cdc_config`](Self::validate_cdc_config) and
    /// [`validate_cdc_delete_filter`](Self::validate_cdc_delete_filter).
    fn validate_config_expressions(&self) -> Result<(), ControllerError> {
        self.validate_snapshot_filter()?;
        self.validate_filter()
    }

    /// True if a column may actually be skipped: its shape permits omitting it
    /// ([`is_unused_and_omittable`](Self::is_unused_and_omittable)) *and* no
    /// connector expression references it. A referenced column must be read and
    /// must survive projection, or expressions like `cdc_delete_filter` cannot
    /// resolve it.
    fn can_skip_column(&self, field: &Field) -> bool {
        Self::is_unused_and_omittable(field)
            && !self
                .config_referenced_columns()
                .contains(&field.name.name())
    }

    /// True if the connector reads the column `name`: the circuit uses it, or a
    /// connector expression names it -- including Delta columns the SQL table
    /// never declares (`__feldera_op`, a filter-only column), which the
    /// projection then drops.
    fn needs_column(&self, name: &str) -> bool {
        self.used_sql_columns().contains(name) || self.config_referenced_columns().contains(name)
    }

    /// Project `df` to [`needs_column`](Self::needs_column), like the snapshot
    /// path's `SELECT <used_columns>`. Both CDC read sides use this predicate,
    /// so their `UNION ALL` lines up by position.
    fn project_cdc_columns(&self, df: DataFrame) -> AnyResult<DataFrame> {
        // Filter `df`'s own field list (not the SQL schema) so the projection
        // tracks the read schema if column mapping ever varies it across
        // versions. Own the kept names before consuming `df`; `select_columns`
        // takes `df` by value, so the `df.schema()` borrow must end first.
        let kept: Vec<String> = df
            .schema()
            .fields()
            .iter()
            .filter(|f| self.needs_column(f.name()))
            .map(|f| f.name().to_string())
            .collect();
        let kept: Vec<&str> = kept.iter().map(String::as_str).collect();

        df.select_columns(&kept)
            .map_err(|e| anyhow!("error projecting CDC columns: {e}"))
    }

    /// Load the entire table snapshot with `select * where <filter>`, in one
    /// query or in groups of data files (see [`Self::snapshot_groups`]).
    /// Returns the total number of records processed.
    ///
    /// Fails if the snapshot, or a group, still fails to read after
    /// [`DeltaTableReaderConfig::max_retries`] retries. Each retry runs the
    /// query again.
    async fn read_unordered_snapshot(
        &self,
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> AnyResult<usize> {
        let column_names = self.used_column_list();
        let filter = self.effective_snapshot_filter();
        let query = |from: &str| match &filter {
            Some(filter) => format!("select {column_names} from {from} where {filter}"),
            None => format!("select {column_names} from {from}"),
        };

        // Use the time when we started reading the snapshot as the ingestion timestamp for the snapshot.
        let timestamp = Utc::now();

        let groups = self
            .snapshot_groups(table, &query(SNAPSHOT_CHUNK_TABLE))
            .await?;
        let record_count = if let Some((adds, ranges)) = groups {
            self.read_snapshot_chunks(
                table,
                &adds,
                ranges,
                &query(SNAPSHOT_CHUNK_TABLE),
                timestamp,
                input_stream,
                receiver,
            )
            .await?
        } else {
            self.check_share_resume()?;
            let snapshot_query = query("snapshot");
            // Execute the snapshot query; push snapshot data to the circuit.
            // The filter can hold SQL literals with values of the data: `debug` only.
            info!(
                "delta_table {}: reading the initial snapshot{}",
                &self.endpoint_name,
                if filter.is_some() {
                    " with the snapshot filter (filter withheld, see the debug level)"
                } else {
                    ""
                },
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "delta_table {}: snapshot query: {}",
                &self.endpoint_name,
                debug_detail(&snapshot_query),
            );
            let record_count = self
                .execute_snapshot_query(
                    &snapshot_query,
                    "initial snapshot",
                    input_stream,
                    receiver,
                    self.snapshot_transaction_label(),
                    self.config.max_retries(),
                )
                .await?;
            self.metrics
                .snapshot_records_total
                .fetch_add(record_count as u64, Ordering::Relaxed);
            record_count
        };
        self.metrics
            .set_last_ingested_version(table.version().unwrap() as i64);

        // Empty buffer to indicate checkpointable state.
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(
                timestamp,
                QueueEntry::ResumeInfo(Some(DeltaResumeInfo::follow_mode(
                    // We verified that the table version is not None in the open_table method.
                    table.version().unwrap() as i64,
                    !self.follows(),
                ))),
            )
            // If we started a transaction while processing the snapshot, commit it now.
            .with_commit_transaction(true),
            Vec::new(),
        );

        //let _ = self.datafusion.deregister_table("snapshot");
        info!(
            "delta_table {}: snapshot load completed (records: {}, version: {})",
            &self.endpoint_name,
            record_count,
            table.version().unwrap() as i64
        );
        Ok(record_count)
    }

    /// Fails if a distributed connector resumes from a checkpoint between two
    /// groups. Only one host has the cursor, so the hosts would divide all the
    /// files again and read some of them twice.
    fn check_share_resume(&self) -> AnyResult<()> {
        if let Some(last_file) = self.resume_last_file() {
            bail!(
                "cannot resume the initial snapshot of a distributed connector: one host took the checkpoint after it read the data files up to '{last_file}', and the hosts would divide all of the files again"
            );
        }
        Ok(())
    }

    /// The cursor of the checkpoint that we resume from, if any (see
    /// [`DeltaResumeInfo::snapshot_last_file`]).
    fn resume_last_file(&self) -> Option<String> {
        self.last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|status| status.snapshot_last_file.clone())
    }

    /// The least total size, in bytes, of the data files in a group of the
    /// snapshot: `snapshot_chunk_size`, or no limit if the snapshot reads into
    /// a transaction that a restart cannot resume.
    fn snapshot_group_bytes(&self) -> u64 {
        if self.config.transaction_mode != DeltaTableTransactionMode::None
            && !self.consumer.resumes_open_transactions()
        {
            return u64::MAX;
        }
        self.config
            .snapshot_chunk_size
            .unwrap_or(DEFAULT_SNAPSHOT_CHUNK_SIZE)
            .as_bytes()
    }

    /// Returns the unread snapshot files and their groups, or `None` to read
    /// the snapshot in one query.
    ///
    /// Groups help only without `distributed`, and with more than one group
    /// (see [`Self::snapshot_group_bytes`]). A resume between groups uses
    /// groups, even when one group is left.
    async fn snapshot_groups(
        &self,
        table: &DeltaTable,
        query: &str,
    ) -> AnyResult<Option<(Vec<AddAction>, Vec<Range<usize>>)>> {
        if self.distributed.is_some() {
            return Ok(None);
        }
        let resuming = self.resume_last_file().is_some();
        let chunk_bytes = self.snapshot_group_bytes();
        // All the files are one group: one query, with no need to list them.
        if !resuming && chunk_bytes == u64::MAX {
            return Ok(None);
        }
        let adds = self.unread_snapshot_files(table).await?;
        let sizes = adds
            .iter()
            .map(|add| add.size.max(0) as u64)
            .collect::<Vec<_>>();
        let min_files = self.datafusion.copied_config().target_partitions();
        let ranges = chunk_ranges(&sizes, chunk_bytes, min_files);
        if !resuming && ranges.len() <= 1 {
            return Ok(None);
        }

        // Groups select files by path. Plan all the files once, so that a bad
        // path fails here and not halfway through the snapshot. A resume skips
        // this: the first run planned the same files, and a group read retries.
        if !resuming
            && !adds.is_empty()
            && let Err(e) = self.plan_snapshot_files(table, &adds, query).await
        {
            // The error text can quote a data file path or the filter: `debug` only.
            info!(
                "delta_table {}: reading the initial snapshot in one query, because it cannot select its data files by path; the error text is in the log at the debug level",
                &self.endpoint_name,
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "delta_table {}: {}",
                &self.endpoint_name,
                debug_detail(&self.redactor.redact(&e.to_string())),
            );
            return Ok(None);
        }
        Ok(Some((adds, ranges)))
    }

    /// Registers `adds` as [`SNAPSHOT_CHUNK_TABLE`] and plans `query` on it,
    /// without reading data.
    async fn plan_snapshot_files(
        &self,
        table: &DeltaTable,
        adds: &[AddAction],
        query: &str,
    ) -> AnyResult<()> {
        self.register_snapshot_chunk(table, adds).await?;
        let plan = self.datafusion.sql(query).await;
        let plan = match plan {
            Ok(df) => df.create_physical_plan().await.map(|_| ()),
            Err(e) => Err(e),
        };
        self.datafusion.deregister_table(SNAPSHOT_CHUNK_TABLE)?;
        Ok(plan?)
    }

    /// Registers the data files `adds` of `table` as [`SNAPSHOT_CHUNK_TABLE`].
    async fn register_snapshot_chunk(
        &self,
        table: &DeltaTable,
        adds: &[AddAction],
    ) -> AnyResult<()> {
        let provider = table
            .table_provider()
            .with_adds(adds.iter().cloned())
            .await
            .map_err(|e| anyhow!("failed to obtain Delta table provider for snapshot: {e}"))?;
        self.datafusion.deregister_table(SNAPSHOT_CHUNK_TABLE)?;
        self.datafusion
            .register_table(SNAPSHOT_CHUNK_TABLE, provider)?;
        Ok(())
    }

    /// Lists the snapshot files that are not read yet, in path order.
    ///
    /// File skipping is the same as in a read in one query. It drops only
    /// files that cannot match the filter. So a resume that skips different
    /// files still reads each matching row once.
    async fn unread_snapshot_files(&self, table: &DeltaTable) -> AnyResult<Vec<AddAction>> {
        let snapshot = table
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?;
        #[allow(deprecated)]
        let mut adds = table
            .get_active_add_actions_by_predicate(self.snapshot_skipping_predicate(snapshot))
            .map_ok(|file| file.add_action())
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| anyhow!("error listing the files of the Delta table snapshot: {e}"))?;
        adds.sort_by(|a, b| a.path.cmp(&b.path));
        if let Some(last_file) = self.resume_last_file() {
            let read = adds.partition_point(|add| add.path <= last_file);
            // Delta changed its path format before. A cursor that is not a
            // table file cannot tell which files were read. File skipping can
            // drop the cursor's file, so look for it without the filter.
            let listed = read > 0 && adds[read - 1].path == last_file;
            if !listed && !Self::has_active_file(table, &last_file).await? {
                bail!(
                    "cannot resume the initial snapshot: the checkpoint names the file '{last_file}', but the table at version {} does not contain this file",
                    table.version().unwrap_or_default()
                );
            }
            adds.drain(..read);
        }
        Ok(adds)
    }

    /// Whether `path` is an active file of `table`'s snapshot.
    async fn has_active_file(table: &DeltaTable, path: &str) -> AnyResult<bool> {
        #[allow(deprecated)]
        let mut files = table.get_active_add_actions_by_predicate(None);
        while let Some(file) = files
            .try_next()
            .await
            .map_err(|e| anyhow!("error listing the files of the Delta table snapshot: {e}"))?
        {
            if file.path() == path {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Reads the snapshot one group at a time. Queues a resume point after
    /// each group except the last.
    #[allow(clippy::too_many_arguments)]
    async fn read_snapshot_chunks(
        &self,
        table: &DeltaTable,
        adds: &[AddAction],
        ranges: Vec<Range<usize>>,
        query: &str,
        timestamp: DateTime<Utc>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> AnyResult<usize> {
        // We verified that the table version is not None in the open_table method.
        let version = table.version().unwrap() as i64;
        // The query can hold the snapshot filter, with values of the data: `debug` only.
        info!(
            "delta_table {}: reading the initial snapshot in {} groups of data files (query withheld, see the debug level)",
            &self.endpoint_name,
            ranges.len(),
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "delta_table {}: snapshot query: {}",
            &self.endpoint_name,
            debug_detail(query),
        );

        // All groups read into one transaction, if any.
        let transaction = self.snapshot_transaction_label();
        let mut record_count = 0;
        for range in ranges {
            let files = &adds[range.clone()];
            self.register_snapshot_chunk(table, files).await?;
            let count = self
                .execute_snapshot_query(
                    query,
                    &format!(
                        "initial snapshot (files {} to {} of {})",
                        range.start + 1,
                        range.end,
                        adds.len()
                    ),
                    input_stream,
                    receiver,
                    transaction.clone(),
                    self.config.max_retries(),
                )
                .await?;
            self.metrics
                .snapshot_records_total
                .fetch_add(count as u64, Ordering::Relaxed);
            record_count += count;

            // After the last group, the end of the snapshot is the resume point.
            if range.end < adds.len() {
                let last_file = files.last().unwrap().path.clone();
                // The snapshot's ingestion time, so that `ingested_at` does not go back.
                self.queue.push_entry(
                    InputQueueEntry::new_with_aux(
                        timestamp,
                        QueueEntry::ResumeInfo(Some(DeltaResumeInfo::snapshot_chunk(
                            version,
                            last_file,
                            transaction.clone().flatten(),
                        ))),
                    ),
                    Vec::new(),
                );
            }
        }
        self.datafusion.deregister_table(SNAPSHOT_CHUNK_TABLE)?;
        Ok(record_count)
    }

    /// Load the initial snapshot by issuing a sequence of queries for monotonically
    /// increasing timestamp ranges.
    /// Returns the total number of records processed.
    ///
    /// Fails with an error if the function fails to complete one of the range queries
    /// after retrying `self.config.max_retries` times.
    async fn read_ordered_snapshot(
        &self,
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> AnyResult<usize> {
        // Use the time when we started reading the snapshot as the ingestion timestamp for the snapshot.
        let timestamp = Utc::now();

        let total_records = self
            .read_ordered_snapshot_inner(table, input_stream, receiver)
            .await?;
        self.metrics
            .set_last_ingested_version(table.version().unwrap() as i64);

        // Empty buffer to indicate checkpointable state.
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(
                timestamp,
                QueueEntry::ResumeInfo(Some(DeltaResumeInfo::follow_mode(
                    // We verified that the table version is not None in the open_table method.
                    table.version().unwrap() as i64,
                    !self.follows(),
                ))),
            )
            // If we started a transaction while processing the snapshot, commit it now.
            .with_commit_transaction(true),
            Vec::new(),
        );

        info!(
            "delta_table {}: snapshot load completed (records: {}, version: {})",
            &self.endpoint_name,
            total_records,
            table.version().unwrap() as i64
        );
        Ok(total_records)
    }

    async fn read_ordered_snapshot_inner(
        &self,
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
    ) -> Result<usize, AnyError> {
        let timestamp_column = self.config.timestamp_column.as_ref().unwrap();

        let timestamp_field = self.schema.field(timestamp_column).unwrap();

        // The following unwraps are safe, as validated in `validate_timestamp_column`.
        let lateness = timestamp_field.lateness.as_ref().unwrap();

        // Query the table for min and max values of the timestamp column that satisfy the filter.
        let bounds_query = format!(
            "select * from (select cast(min({timestamp_column}) as string) as start_ts, cast(max({timestamp_column}) as string) as end_ts from snapshot {}) where start_ts is not null",
            if let Some(filter) = &self.effective_snapshot_filter() {
                format!("where {filter}")
            } else {
                String::new()
            }
        );

        // The log only saves a scan, so an error reading it falls back to the query.
        let from_log = self
            .timestamp_bounds_from_log(table, timestamp_field)
            .unwrap_or_else(|e| {
                // The error text can quote a timestamp value, so it goes to `debug`.
                warn!(
                    "delta_table {}: cannot read the timestamp bounds from the Delta log, so querying the table instead; the error text is in the log at the debug level",
                    &self.endpoint_name
                );
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: {}",
                    &self.endpoint_name,
                    debug_detail(&self.redactor.redact(&e.to_string()))
                );
                None
            });
        let bounds = match from_log {
            Some(bounds) => {
                info!(
                    "delta_table {}: reading the min and max timestamp values from the Delta log",
                    &self.endpoint_name,
                );
                bounds.collect().await?
            }
            None => {
                info!(
                    "delta_table {}: querying the table for the min and max timestamp values",
                    &self.endpoint_name,
                );
                execute_query_collect(&self.datafusion, &bounds_query).await?
            }
        };

        if bounds.len() != 1 || bounds[0].num_rows() != 1 {
            info!(
                "delta_table {}: initial snapshot is empty; the Delta table contains no records{}",
                &self.endpoint_name,
                if self.effective_snapshot_filter().is_some() {
                    " that satisfy the snapshot filter (filter withheld)".to_string()
                } else {
                    String::new()
                }
            );
            return Ok(0);
        }

        if bounds[0].num_columns() != 2 {
            // Should never happen.
            return Err(anyhow!(
                "internal error: query '{bounds_query}' returned a result with {} columns; expected 2 columns",
                bounds[0].num_columns()
            ));
        }

        // If the connector is restarting from a checkpoint where the initial snapshot has been partially ingested,
        // resume from the checkpointed timestamp value; otherwise use the earliest timestamp in the table.
        let min = match &*self.last_resume_status.lock().unwrap()
        { Some(DeltaResumeInfo {
            snapshot_timestamp: Some(snapshot_timestamp),
            ..
        }) => {
            raw_resume_timestamp(snapshot_timestamp).to_string()
        } _ => {
            array_to_string(bounds[0].column(0))
            .ok_or_else(|| anyhow!("internal error: cannot retrieve the first column in the output of query '{bounds_query}' as a string"))?
        }};

        let max = array_to_string(bounds[0].column(1)).ok_or_else(|| {
            anyhow!(
                "internal error: cannot retrieve the second column in the output of query '{bounds_query}' as a string"
            )
        })?;

        let columns = self.used_columns();
        let column_names = columns
            .iter()
            .map(quote_sql_identifier)
            .collect::<Vec<_>>()
            .join(", ");

        // The bounds are values of the timestamp column, so they go to `debug`.
        info!(
            "delta_table {}: reading table snapshot in ranges of '{timestamp_column}' (bounds withheld, see the debug level)",
            &self.endpoint_name,
        );
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "delta_table {}: {}",
            &self.endpoint_name,
            debug_detail(&format!(
                "the snapshot range is '{min} <= {timestamp_column} < {max}'"
            ))
        );

        // `start_raw` is `start` as DataFusion casts it to a string, from which
        // a synchronized connector takes the range's key.
        let mut start_raw = min.clone();
        let min = timestamp_to_sql_expression(&timestamp_field.columntype, &min);
        let max = timestamp_to_sql_expression(&timestamp_field.columntype, &max);

        let mut start = min.clone();
        let mut total_records = 0usize;

        loop {
            // Evaluate SQL expression for the new end of the interval.
            let end_raw = execute_singleton_query(
                &self.datafusion,
                &format!("select cast(({start} + {lateness}) as string)"),
            )
            .await?;
            let end = timestamp_to_sql_expression(&timestamp_field.columntype, &end_raw);

            // Query the table for the range.
            let mut range_query = format!(
                "select {column_names} from snapshot where {timestamp_column} >= {start} and {timestamp_column} < {end}"
            );
            if let Some(filter) = &self.effective_snapshot_filter() {
                range_query = format!("{range_query} and {filter}");
            }

            let done = execute_singleton_query(
                &self.datafusion,
                &format!("select cast({end} > {max} as string)"),
            )
            .await?
                == "true";

            // A synchronized connector tags the range's records with the
            // range's start (see `InputQueue::read_synchronized_range`).  The
            // range is no wider than the column's `LATENESS`, as the
            // synchronization requires.
            let read = async {
                let range_record_count = self
                    .execute_snapshot_query(
                        &range_query,
                        "range",
                        input_stream,
                        receiver,
                        self.snapshot_transaction_label(),
                        self.config.max_retries(),
                    )
                    .await?;
                // Queue the resume entry as part of the range, so that a
                // synchronized connector admits it with the range's records.
                if !done {
                    self.queue.push_entry(
                        InputQueueEntry::new_with_aux(
                            Utc::now(),
                            QueueEntry::ResumeInfo(Some(DeltaResumeInfo::snapshot_mode(
                                // We verified that the table version is not None in the open_table method.
                                table.version().unwrap() as i64,
                                &end_raw,
                            ))),
                        )
                        // If we started a transaction while processing the range query, commit it now.
                        .with_commit_transaction(true),
                        Vec::new(),
                    );
                }
                Ok::<_, anyhow::Error>(range_record_count)
            };
            let range_record_count = if self.queue.input_floor().is_some() {
                let lower = timestamp_order_key(timestamp_field, &start_raw)?;
                self.queue.read_synchronized_range(lower, read).await
            } else {
                read.await
            }?;
            self.metrics
                .snapshot_records_total
                .fetch_add(range_record_count as u64, Ordering::Relaxed);
            total_records += range_record_count;

            start = end.clone();
            start_raw = end_raw.clone();

            if done {
                break;
            }

            self.metrics
                .set_last_ingested_version(table.version().unwrap() as i64);
        }

        Ok(total_records)
    }

    /// The min and max of the timestamp column, as `start_ts` and `end_ts`, from the Delta log's
    /// per-file statistics, so that no data file is read. No rows when no file has a non-NULL
    /// value. `None` when the connector has a filter, or when a file has no statistics for the
    /// column.
    fn timestamp_bounds_from_log(
        &self,
        table: &DeltaTable,
        timestamp_field: &Field,
    ) -> AnyResult<Option<DataFrame>> {
        // With a filter, the bounds of all files can be much wider than those of the rows it keeps,
        // and each extra range is one more query, so let the query find them.
        if self.effective_snapshot_filter().is_some() {
            return Ok(None);
        }
        let snapshot = table.snapshot()?;
        let name = ColumnNameSet::from_names([timestamp_field.name.name()]);
        let schema = snapshot.schema();
        let Some(field) = schema.fields().find(|f| name.contains(f.name())) else {
            return Ok(None);
        };
        let partitioned = snapshot
            .metadata()
            .partition_columns()
            .contains(field.name());
        // Read the statistics of this column only.
        let log = snapshot.log_data();
        if log.num_files() == 0 {
            // Without loaded files, `log_data` is also empty. This call then returns an error.
            snapshot.add_actions_batches(false)?;
            return Ok(Some(self.empty_bounds()?));
        }
        let column = Column::from_name(field.name());
        // The log can truncate timestamps to milliseconds, so `max_values` adds 1 ms to such a
        // max. A truncated min is still a lower bound. If delta-rs cannot read the statistics, the
        // caller computes the bounds with a query.
        let (Some(lo), Some(hi)) = (log.min_values(&column), log.max_values(&column)) else {
            return Ok(self.warn_no_statistics(field.name()));
        };
        // Drop files with only NULL values: their bounds are NULL and no range covers them.
        let all_null = if partitioned {
            is_null(&lo)?
        } else if let (Some(nulls), Some(records)) = (log.null_counts(&column), log.row_counts()) {
            // An unknown count gives NULL. `prep_null_mask_filter` makes it false: keep the file.
            let all_null = eq(&nulls, &records)?;
            match all_null.null_count() {
                0 => all_null,
                _ => prep_null_mask_filter(&all_null),
            }
        } else {
            BooleanArray::from(vec![false; lo.len()])
        };
        let stats = filter_record_batch(
            &RecordBatch::try_from_iter([("lo", lo), ("hi", hi)])?,
            &not(&all_null)?,
        )?;
        if stats.column(0).null_count() + stats.column(1).null_count() > 0 {
            return Ok(self.warn_no_statistics(field.name()));
        }
        // No file has a non-NULL value, so the snapshot is empty.
        if stats.num_rows() == 0 {
            return Ok(Some(self.empty_bounds()?));
        }

        let bounds = self
            .datafusion
            .read_batch(stats)?
            .aggregate(
                vec![],
                vec![
                    datafusion::functions_aggregate::expr_fn::min(ident("lo")).alias("lo"),
                    datafusion::functions_aggregate::expr_fn::max(ident("hi")).alias("hi"),
                ],
            )?
            .select(vec![
                cast(ident("lo"), ArrowDataType::Utf8).alias("start_ts"),
                cast(ident("hi"), ArrowDataType::Utf8).alias("end_ts"),
            ])?;
        Ok(Some(bounds))
    }

    /// Returns bounds with no rows, for a snapshot with no non-NULL value.
    fn empty_bounds(&self) -> AnyResult<DataFrame> {
        let schema = ArrowSchema::new(vec![
            ArrowField::new("start_ts", ArrowDataType::Utf8, true),
            ArrowField::new("end_ts", ArrowDataType::Utf8, true),
        ]);
        let empty = RecordBatch::new_empty(Arc::new(schema));
        Ok(self.datafusion.read_batch(empty)?)
    }

    /// Warns that the connector cannot read the statistics of `column`, and returns `None`.
    fn warn_no_statistics(&self, column: &str) -> Option<DataFrame> {
        warn!(
            "delta_table {}: the connector cannot read the statistics of column '{column}' from the Delta log, so it reads all data files to find the range of the column. We recommend keeping statistics for this column.",
            &self.endpoint_name,
        );
        None
    }

    /// Runs `operation` until it succeeds or [`DeltaTableReaderConfig::max_retries`] is exhausted.
    ///
    /// On failure before the limit: sets connector health to unhealthy, logs a warning with
    /// `description` as the message prefix, sleeps using [`calculate_backoff_delay`], then retries.
    /// On final failure it reports a fatal error and returns `Err`.
    async fn retry<F, Fut, T, E>(
        &self,
        description: &str,
        error_tag: Option<&'static str>,
        operation: F,
    ) -> Result<T, AnyError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: Display,
    {
        self.retry_with(description, description, error_tag, operation)
            .await
    }

    /// [`Self::retry`], with `log_description` in place of `description` in the log line at
    /// the `warn` level, for a `description` that holds pipeline data, such as a data file
    /// path.  The error text goes to the `debug` level only, as it can quote data.
    async fn retry_with<F, Fut, T, E>(
        &self,
        description: &str,
        log_description: &str,
        error_tag: Option<&'static str>,
        mut operation: F,
    ) -> Result<T, AnyError>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: Display,
    {
        let max_retries = self.config.max_retries();
        let mut retry_count = 0u32;
        loop {
            match operation().await {
                Ok(value) => {
                    self.consumer
                        .update_connector_health(ConnectorHealth::healthy());
                    return Ok(value);
                }
                Err(e) => {
                    retry_count += 1;
                    if retry_count - 1 == max_retries {
                        // The connector stops, so its health no longer changes.
                        let message = format!("{description} after {retry_count} attempts: {e}");
                        self.consumer.report_diagnostic(
                            true,
                            ConnectorDiagnostic::from_anyhow(
                                anyhow!(message.clone()),
                                &self.redactor,
                            ),
                            error_tag,
                        );
                        return Err(anyhow!(message));
                    }
                    let backoff_delay = calculate_backoff_delay(retry_count - 1);
                    let message = format!(
                        "{description} after {retry_count} attempts: {e}; retrying in {:?}",
                        backoff_delay
                    );
                    let message = self.redactor.redact(&message);
                    self.consumer
                        .update_connector_health(ConnectorHealth::unhealthy(&message));
                    log_retry(
                        &self.endpoint_name,
                        log_description,
                        retry_count,
                        backoff_delay,
                        &message,
                    );
                    sleep(backoff_delay).await;
                }
            }
        }
    }

    async fn worker_task_inner(
        self: Arc<Self>,
        mut input_stream: Box<dyn ArrowStream>,
        mut receiver: Receiver<PipelineState>,
        init_status_sender: mpsc::Sender<Result<(), ControllerError>>,
    ) {
        // Validate before opening the table: 'filter' applies to follow reads
        // too, so an invalid expression must fail startup rather than the first
        // commit.
        if let Err(e) = self.validate_config_expressions() {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        }

        let table = match self.open_table().await {
            Err(e) => {
                let _ = init_status_sender.send(Err(e)).await;
                return;
            }
            Ok(table) => table,
        };

        let mut table = Arc::new(table);
        // In the manual transaction mode, the first target names the version
        // of the snapshot, so the table that is open now only serves the
        // checks of the configuration below.
        let awaits_snapshot_target = self.awaits_snapshot_target();
        if !awaits_snapshot_target {
            self.record_snapshot_version(&table);
        }

        if let Some(distributed) = &self.distributed
            && distributed.shard.is_leader()
        {
            // We verified that the table version is not None in `open_table`.
            *self.startup_choice.lock().unwrap() = Some(JsonValue::from(table.version().unwrap()));
        }

        // The opened table is the schema source until following pins it to the
        // latest version; this makes it available to the snapshot reads below.
        *self.schema_table.lock().unwrap() = Some(Arc::clone(&table));

        if let Err(e) = self.validate_change_data_feed(&table) {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        }

        if let Err(e) = self.validate_timestamp_columns() {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        }

        if !awaits_snapshot_target && let Err(e) = self.prepare_snapshot_query(&table).await {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        };

        if let Err(e) = self.prepare_cdc().await {
            let _ = init_status_sender.send(Err(e)).await;
            return;
        }

        // Code before this point is part of endpoint initialization.
        // After this point, the thread should continue running until it receives a
        // shutdown command from the controller.
        let _ = init_status_sender.send(Ok(())).await;

        self.start_distributed_snapshot_transaction(&mut receiver)
            .await;

        // The connector takes a target also while it does not run, and reads
        // up to it when it runs.
        let snapshot_window = if awaits_snapshot_target {
            Some(self.manual.next_window(None).await)
        } else {
            None
        };

        // Wait for the pipeline to start before reading.  In the manual
        // transaction mode, a connector that has no snapshot to read waits
        // for a target first, which it takes also while it does not run.
        let reads_snapshot = self.config.snapshot()
            && Self::snapshot_incomplete(&self.last_resume_status.lock().unwrap());
        if !self.is_manual() || reads_snapshot {
            wait_running(&mut receiver).await;
        }

        if let Some(window) = snapshot_window {
            table = match self.open_manual_snapshot(&window).await {
                Ok(table) => table,
                Err(e) => {
                    self.consumer.report_diagnostic(
                        true,
                        ConnectorDiagnostic::from_anyhow(anyhow!(e), &self.redactor),
                        None,
                    );
                    return;
                }
            };
        }

        let last_resume_status = self.last_resume_status.lock().unwrap().clone();

        if let Some(DeltaResumeInfo {
            version: Some(version),
            snapshot_pending: false,
            snapshot_last_file: None,
            ..
        }) = &last_resume_status
        {
            self.metrics.set_last_ingested_version(*version);
        }

        // We verified that the table version is not None in the open_table method.
        let mut version = table.version().unwrap() as i64;

        let snapshot_incomplete = Self::snapshot_incomplete(&last_resume_status);

        let snapshot_record_count = if snapshot_incomplete
            && self.config.snapshot()
            && self.config.timestamp_column.is_none()
        {
            // Read snapshot chunk-by-chunk.
            self.read_unordered_snapshot(&table, input_stream.as_mut(), &mut receiver)
                .await
        } else if snapshot_incomplete && self.config.snapshot() {
            // Read the entire snapshot in one query.
            self.read_ordered_snapshot(&table, input_stream.as_mut(), &mut receiver)
                .await
        } else {
            Ok(0)
        };

        let snapshot_record_count = match snapshot_record_count {
            Ok(snapshot_record_count) => snapshot_record_count,
            Err(e) => {
                self.consumer.report_diagnostic(
                    true,
                    ConnectorDiagnostic::from_anyhow(e, &self.redactor),
                    None,
                );
                return;
            }
        };

        // A synchronized connector orders only its snapshot, so after the
        // snapshot it holds back none of the other hosts.
        self.queue.set_reading_floor(InputFloor::Done);

        // Start following the table if required by the configuration.
        if self.follows() {
            // The home host of a distributed connector follows the log alone,
            // so it gets the connector's whole queue.
            if self.distributed.is_some() {
                self.consumer.set_input_share(1, 1);
            }

            // The schema source stays at the version we opened at; each commit's
            // schema change advances it as the loop reaches that commit (see
            // `advance_schema`), so every commit's data is read against the
            // schema that was active when it was written.

            // Log the appropriate message based on whether we just completed a snapshot
            if self.config.snapshot() && snapshot_incomplete {
                // We just completed reading a snapshot, now switching to follow mode
                self.metrics
                    .snapshot_completed_ts
                    .store(now_unix_secs(), Ordering::Relaxed);
                self.metrics
                    .phase
                    .store(DeltaPhase::Follow, Ordering::Relaxed);
                info!(
                    "delta_table {}: snapshot phase completed, switching to '{}' mode (records: {}, version: {})",
                    &self.endpoint_name, self.config.mode, snapshot_record_count, version
                );
            } else if !self.config.snapshot() {
                // Following the log without an initial snapshot.
                self.metrics
                    .phase
                    .store(DeltaPhase::Follow, Ordering::Relaxed);
                info!(
                    "delta_table {}: '{}' mode started (from version: {})",
                    &self.endpoint_name, self.config.mode, version
                );
            } else {
                // Resumed from a checkpoint taken after the snapshot completed.
                self.metrics
                    .phase
                    .store(DeltaPhase::Follow, Ordering::Relaxed);
            }

            // If we haven't previously read a snapshot of the table, report initial frontier.
            // This makes sure that even if the current version of the table is the final version,
            // we will report the frontier.
            if !self.config.snapshot() {
                self.queue.push_with_aux(
                    (None, Vec::new()),
                    Utc::now(),
                    QueueEntry::ResumeInfo(Some(DeltaResumeInfo::follow_mode(version, false))),
                );
            }

            loop {
                // The connector takes a target also while it does not run.
                if self.is_manual() {
                    self.next_manual_window(version).await;
                }
                wait_running(&mut receiver).await;
                let new_version = version + 1;

                let table_for_retry = Arc::clone(&table);
                let entry = match self
                    .retry(
                        &format!(
                            "error reading the next log entry (current table version: {version})"
                        ),
                        Some("delta-next-log"),
                        move || {
                            let table = Arc::clone(&table_for_retry);
                            async move {
                                table
                                    .log_store()
                                    .read_commit_entry(new_version as u64)
                                    .await
                            }
                        },
                    )
                    .await
                {
                    Ok(entry) => entry,
                    Err(_) => break,
                };

                match entry {
                    // The command checked that the table has the target
                    // version, so the log has every entry of the window,
                    // unless something removed it.
                    None if self.is_manual() => {
                        self.reset_catchup_follow_state();
                        self.consumer.report_diagnostic(
                            true,
                            ConnectorDiagnostic::from_anyhow(
                                anyhow!(
                                    "the log of the table has no entry for version {new_version}, which the target version includes; the log may have been cleaned up"
                                ),
                                &self.redactor,
                            ),
                            None,
                        );
                        break;
                    }
                    None => sleep(POLL_INTERVAL).await,
                    Some(bytes)
                        if self.config.end_version.is_none()
                            || self.config.end_version.unwrap() >= new_version =>
                    {
                        let actions = match logstore::get_actions(new_version as u64, &bytes) {
                            Ok(actions) => actions,
                            Err(e) => {
                                self.consumer.report_diagnostic(
                                    true,
                                    ConnectorDiagnostic::from_anyhow(anyhow!(
                                        "error parsing log entry for table version {new_version}: {e}"
                                    ), &self.redactor),
                                    None,
                                );
                                break;
                            }
                        };

                        let (start_transaction, commit_transaction) = match self
                            .config
                            .transaction_mode
                        {
                            DeltaTableTransactionMode::Always => {
                                (self.new_follow_transaction_label(), true)
                            }
                            DeltaTableTransactionMode::Catchup => {
                                if self.catchup_target().is_none() {
                                    // A catchup window batches every commit up to the table's latest version into a transaction, so open
                                    // it only while the connector is running; otherwise it can latch the table version from before it was paused.
                                    wait_running(&mut receiver).await;

                                    let target =
                                        match self.catchup_target_version(Arc::clone(&table)).await
                                        {
                                            Ok(target) => target,
                                            Err(_) => break,
                                        };
                                    // A pause during the listing makes `target` stale: commits written while paused belong in this window too.
                                    if *receiver.borrow() != PipelineState::Running {
                                        continue;
                                    }
                                    debug!(
                                        "delta_table {}: starting catchup transaction (current version: {version}, target version: {target})",
                                        &self.endpoint_name,
                                    );
                                    self.begin_catchup_window(target);
                                }
                                let target = self.catchup_target().unwrap();
                                (
                                    self.catchup_follow_start_transaction(),
                                    new_version >= target,
                                )
                            }
                            // The loop opened the window before it read this entry.
                            DeltaTableTransactionMode::Manual => {
                                let target = self.catchup_target().unwrap();
                                (
                                    self.catchup_follow_start_transaction(),
                                    new_version >= target,
                                )
                            }
                            _ => (None, false),
                        };

                        version = new_version;

                        if let Err(e) = self
                            .process_log_entry(
                                new_version,
                                &actions,
                                &table,
                                input_stream.as_mut(),
                                &mut receiver,
                                start_transaction,
                                commit_transaction,
                            )
                            .await
                        {
                            if self.reads_windows() {
                                self.reset_catchup_follow_state();
                            }
                            self.consumer.report_diagnostic(
                                true,
                                ConnectorDiagnostic::from_anyhow(e, &self.redactor),
                                None,
                            );
                            break;
                        };

                        if self.reads_windows() && commit_transaction {
                            self.reset_catchup_follow_state();
                        }

                        if let Some(end_version) = self.config.end_version
                            && end_version <= new_version
                        {
                            info!(
                                "delta_table {}: reached table version {} specified as 'end_version' in connector config: stopping the connector",
                                &self.endpoint_name, end_version
                            );
                            self.metrics
                                .phase
                                .store(DeltaPhase::Completed, Ordering::Relaxed);
                            self.consumer.eoi();
                            break;
                        }
                    }
                    Some(_bytes) => {
                        info!(
                            "delta_table {}: reached table version {new_version}, which is greater than the 'end_version' {} specified in connector config: stopping the connector",
                            &self.endpoint_name,
                            self.config.end_version.unwrap()
                        );
                        self.metrics
                            .phase
                            .store(DeltaPhase::Completed, Ordering::Relaxed);
                        self.consumer.eoi();

                        // Empty buffer to indicate eoi.
                        self.queue.push_with_aux(
                            (None, Vec::new()),
                            Utc::now(),
                            QueueEntry::ResumeInfo(Some(DeltaResumeInfo::eoi())),
                        );

                        break;
                    }
                }
            }
        } else {
            // Snapshot-only mode: record completion timestamp and transition to Completed.
            if self.config.snapshot() && snapshot_incomplete {
                self.metrics
                    .snapshot_completed_ts
                    .store(now_unix_secs(), Ordering::Relaxed);
            }
            self.metrics
                .phase
                .store(DeltaPhase::Completed, Ordering::Relaxed);
            self.manual.finish(Some(version), self.config.follow());
            self.consumer.eoi();
        }
    }

    /// Finds where the table that the configuration names is stored.
    ///
    /// For a table on a Delta Sharing server, the first call asks the server
    /// for the storage location of the table and opens its object store.
    /// Later calls return the same store, which keeps its credentials
    /// current.
    async fn table_source(&self) -> AnyResult<TableSource> {
        let Some(sharing) = self.config.delta_sharing().map_err(|e| anyhow!(e))? else {
            let url = ensure_table_uri(&self.config.uri).map_err(|e| {
                anyhow!(
                    "{}",
                    table_error_text("invalid Delta table uri", &self.config.uri, &e.to_string())
                )
            })?;
            return Ok(TableSource { url, store: None });
        };

        let shared = self
            .shared_table
            .get_or_try_init(|| async {
                let client = Arc::new(SharingClient::new(&sharing)?);
                let shared = open_storage(
                    client,
                    &self.config.object_store_config,
                    IORuntime::RT(TOKIO_DEDICATED_IO.handle().clone()),
                )
                .await?;
                info!(
                    "delta_table {}: shared table '{}' is stored at '{}'",
                    &self.endpoint_name,
                    self.config.display_uri(),
                    shared.location
                );
                AnyResult::<_>::Ok(shared)
            })
            .await?;
        Ok(TableSource {
            url: shared.location.clone(),
            store: Some(shared.store.clone()),
        })
    }

    /// Returns a builder for the table at `source`, with the storage settings
    /// of the connector.
    fn table_builder(&self, source: &TableSource) -> AnyResult<DeltaTableBuilder> {
        let builder = DeltaTableBuilder::from_url(source.url.clone())
            .map_err(|e| anyhow!("invalid Delta table URL '{}': {e}", source.url))?
            .with_storage_options(self.config.object_store_config.clone())
            .with_io_runtime(IORuntime::RT(TOKIO_DEDICATED_IO.handle().clone()));
        Ok(match &source.store {
            Some(store) => builder.with_storage_backend(store.clone(), source.url.clone()),
            None => builder,
        })
    }

    /// Returns true if the connector, in the manual transaction mode, must
    /// read a snapshot and has no version to read it at yet: the first target
    /// names the version.
    fn awaits_snapshot_target(&self) -> bool {
        self.is_manual()
            && self.config.snapshot()
            && self
                .last_resume_status
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|status| status.version.is_none())
    }

    /// Executes the `set_target_version` command: has the connector ingest
    /// the table up to and including version `target` in one transaction.
    ///
    /// The command opens a window only if the connector is idle: the user
    /// has not paused it, it reads no window, and the transaction of its last
    /// window has committed.
    /// The command then starts a transaction for the window, or joins the
    /// one that is open, and returns when the connector is in it.  The
    /// connector's worker reads the window and commits its part of the
    /// transaction.
    ///
    /// # Arguments
    ///
    /// * `target` - The table version to read up to.
    ///
    /// # Returns
    ///
    /// The answer to the client: `status` is `accepted` if the connector is in
    /// a transaction with a window up to `target`, and `unchanged` if the
    /// command has no effect, because the connector is at `target` already or
    /// because this host leaves the table's log to another host.  An error if
    /// the connector refuses the target, or if the pipeline did not put the
    /// connector in a transaction in time.
    async fn set_target_version(&self, target: i64) -> Result<JsonValue, InputCommandError> {
        if !self.is_manual() {
            return Err(InputCommandError::Invalid(
                "the connector accepts 'set_target_version' only if its 'transaction_mode' is 'manual'"
                    .to_string(),
            ));
        }
        let answer = |status: &str| json!({"target_version": target, "status": status});

        let deciding = self.manual.deciding.lock().await;
        let phase = self.manual.started_phase(MANUAL_START_TIMEOUT).await;
        match phase.decide(target) {
            TargetDecision::Refuse(error) => return Err(error),
            TargetDecision::Reached => return Ok(answer("unchanged")),
            TargetDecision::Open => {}
            TargetDecision::Accept => self.open_manual_window(target).await?,
        }
        // Another command with the same target can wait at the same time.
        drop(deciding);

        self.wait_for_join(target).await?;
        Ok(answer("accepted"))
    }

    /// Opens the window up to version `target` for the `set_target_version`
    /// command, if the connector can start the window's transaction now and
    /// the table has that version.
    ///
    /// # Arguments
    ///
    /// * `target` - The table version to read up to.
    ///
    /// # Returns
    ///
    /// An error, with nothing done, if the connector cannot open the window.
    async fn open_manual_window(&self, target: i64) -> Result<(), InputCommandError> {
        // The worker has read the last window, but the pipeline has not taken
        // all of it from the queue.
        if self.queue.transaction_in_progress.load(Ordering::Acquire) {
            return Err(InputCommandError::Conflict(
                "the pipeline has not ingested the connector's previous target version completely"
                    .to_string(),
            ));
        }
        // A connector that the user paused would keep the transaction open
        // until the user starts it.  The controller also stops the connector
        // for a short time for reasons of its own, as
        // `InputConsumer::paused_by_user` describes: the connector then takes
        // the target and reads up to it when it runs again.
        if self.consumer.paused_by_user() {
            return Err(Self::paused_error());
        }

        let latest = self.latest_table_version().await?;
        if target > latest {
            return Err(InputCommandError::Invalid(format!(
                "the table has no version {target}: its latest version is {latest}"
            )));
        }

        let snapshot = matches!(self.manual.phase(), ManualPhase::Idle { version: None });
        let index = self.transaction_index.fetch_add(1, Ordering::Release);
        let label = if snapshot {
            format!("snapshot-{index}")
        } else {
            format!("follow-{index}")
        };
        // Every host of a distributed connector reads its share of the
        // snapshot in the transaction.  After that, one host follows the log.
        let on_all_hosts = snapshot && self.distributed.is_some();
        self.queue
            .try_start_transaction(Some(&label), on_all_hosts)
            .map_err(|error| {
                InputCommandError::Conflict(format!(
                    "the connector cannot start a transaction for target version {target} now, because the transaction that holds its previous target version has not committed ({error})"
                ))
            })?;
        if !snapshot {
            self.metrics
                .follow_transaction_starts
                .fetch_add(1, Ordering::Relaxed);
        }
        info!(
            "delta_table {}: accepted target version {target} (transaction '{label}')",
            &self.endpoint_name
        );
        self.manual.open_window(ManualWindow { target, label });
        Ok(())
    }

    /// The answer of the `set_target_version` command to a connector that
    /// the user paused.
    fn paused_error() -> InputCommandError {
        InputCommandError::Conflict(
            "the connector is paused; start it before you set a target version".to_string(),
        )
    }

    /// Reads the latest version of the table, in one attempt, for the
    /// `set_target_version` command.
    async fn latest_table_version(&self) -> Result<i64, InputCommandError> {
        let table = self.schema_snapshot();
        match table.get_latest_version().await {
            Ok(latest) => Ok(latest as i64),
            Err(error) => {
                let message = format!(
                    "the connector did not accept the target version, because it could not read the latest version of the table: {error}"
                );
                Err(InputCommandError::Unavailable(
                    self.redactor.redact(&message).into_owned(),
                ))
            }
        }
    }

    /// Returns true if the pipeline counts the connector in the transaction
    /// that is open.  A single-host pipeline does so as soon as the connector
    /// starts a transaction.
    fn in_transaction(&self) -> bool {
        self.consumer
            .joined_transaction()
            .is_none_or(|joined| joined.is_some())
    }

    /// For the `set_target_version` command: waits, for at most
    /// [`MANUAL_JOIN_TIMEOUT`], until the connector is in a transaction with
    /// its window up to version `target`.
    ///
    /// # Returns
    ///
    /// An error if the wait ends first, or if the connector stops.  The
    /// window stays open then.
    async fn wait_for_join(&self, target: i64) -> Result<(), InputCommandError> {
        let deadline = Instant::now() + MANUAL_JOIN_TIMEOUT;
        loop {
            if self.in_transaction() {
                return Ok(());
            }
            match self.manual.phase() {
                ManualPhase::Window(window) if window.target == target => {}
                ManualPhase::Stopped => {
                    return Err(InputCommandError::Conflict(format!(
                        "the connector stopped before it ingested target version {target}"
                    )));
                }
                // The worker has read the window, which it does only in the
                // window's transaction.
                _ => return Ok(()),
            }
            if Instant::now() >= deadline {
                return Err(InputCommandError::Unavailable(format!(
                    "the connector accepted target version {target}, but the pipeline did not put it in a transaction within {} seconds; the target version stays in effect, and the same command waits for the transaction again",
                    MANUAL_JOIN_TIMEOUT.as_secs()
                )));
            }
            sleep(MANUAL_JOIN_POLL_INTERVAL).await;
        }
    }

    /// For the worker: waits until the connector is in the transaction of
    /// the window that a command opened.
    ///
    /// The worker reads nothing of a window before that.  In a multihost
    /// pipeline, the coordinator opens the transaction some time after the
    /// command, and the pipeline can checkpoint until then.  A position
    /// inside the window must not reach that checkpoint, because a pipeline
    /// that restarts from it has no transaction for the rest of the window.
    async fn wait_until_in_transaction(&self) {
        while !self.in_transaction() {
            sleep(MANUAL_JOIN_POLL_INTERVAL).await;
        }
    }

    /// In the manual transaction mode, prepares the snapshot that the
    /// connector's first window starts with: opens the table at the window's
    /// target version, and has the snapshot query read into the window's
    /// transaction.
    ///
    /// # Arguments
    ///
    /// * `window` - The window that the first `set_target_version` command
    ///   opened.
    ///
    /// # Returns
    ///
    /// The table at the target version.  An error if the connector cannot
    /// open that version.
    async fn open_manual_snapshot(
        &self,
        window: &ManualWindow,
    ) -> Result<Arc<DeltaTable>, ControllerError> {
        self.wait_until_in_transaction().await;

        let table = Arc::new(self.open_table_at(Some(window.target)).await?);
        *self.schema_table.lock().unwrap() = Some(Arc::clone(&table));
        self.validate_change_data_feed(&table)?;
        // The command requested the transaction on every host of a
        // distributed connector.
        self.record_snapshot_version(&table);
        self.mark_snapshot_started();
        *self.started_snapshot_transaction.lock().unwrap() = Some(Some(Some(window.label.clone())));
        self.prepare_snapshot_query(&table).await?;
        Ok(table)
    }

    /// In the manual transaction mode, makes sure that the follow loop has a
    /// window to read: waits for the `set_target_version` command to open
    /// one, unless the connector continues the window that it was reading
    /// when the pipeline stopped.
    ///
    /// # Arguments
    ///
    /// * `version` - The table version that the connector has ingested up to.
    async fn next_manual_window(&self, version: i64) {
        if let Some(window) = self.open_catchup_window() {
            // A window that the connector continues after a restart.  A
            // command with the same target then waits for nothing.
            let window = ManualWindow {
                target: window.target,
                label: window.label.unwrap_or_default(),
            };
            if self.manual.phase() != ManualPhase::Window(window.clone()) {
                self.manual.open_window(window);
            }
            return;
        }
        let window = self.manual.next_window(Some(version)).await;
        self.wait_until_in_transaction().await;
        debug!(
            "delta_table {}: starting manual transaction (current version: {version}, target version: {})",
            &self.endpoint_name, window.target
        );
        let mut state = self.catchup_follow_state.lock().unwrap();
        state.target = Some(window.target);
        state.transaction = Some(Some(window.label));
        self.metrics.set_catchup_target_version(window.target);
    }

    /// Open existing delta table.  Use the version that the connector resumes from, or else
    /// the version or timestamp specified in the configuration, if any.
    async fn open_table(&self) -> Result<DeltaTable, ControllerError> {
        self.open_table_at(None).await
    }

    /// Open existing delta table.
    ///
    /// # Arguments
    ///
    /// * `version` - The table version to open.  With `None`, the connector
    ///   opens the version that [`Self::open_table`] describes.
    async fn open_table_at(&self, version: Option<i64>) -> Result<DeltaTable, ControllerError> {
        debug!(
            "delta_table {}: opening delta table '{}'",
            &self.endpoint_name,
            self.config.display_uri()
        );

        let source = self.table_source().await.map_err(|e| {
            ControllerError::invalid_transport_configuration(&self.endpoint_name, &format!("{e:#}"))
        })?;

        let delta_table: DeltaTable = {
            let mut retry_count = 0;
            // We don't use config.max_retries here. Do we want unlimited retries opening the table?
            const MAX_RETRIES: u32 = 10;

            // We've seen the table builder get stuck forever in S3 authentication for some configurations
            // (see https://github.com/delta-io/delta-rs/issues/3768). So we add a timeout and retry logic
            // in that case.
            //
            // In other situations, the operation fails returning a timeout error. There is no easy way to
            // distinguish such errors from permanent failures such as incorrect credentials, we therefore
            // resort to checking the returned error message for the word "timeout".
            let mut operation_timeout: Duration = Duration::from_secs(60);

            loop {
                // DeltaTableBuilder doesn't implement Clone, so we need to create a new instance every time.
                let table_builder = self.table_builder(&source).map_err(|e| {
                    ControllerError::invalid_transport_configuration(
                        &self.endpoint_name,
                        &format!("{e:#}"),
                    )
                })?;

                let table_builder = if let Some(version) = version {
                    table_builder.with_version(version as u64)
                } else if let Some(DeltaResumeInfo {
                    version: Some(version),
                    ..
                }) = self.last_resume_status.lock().unwrap().clone()
                {
                    // If we are resuming from a checkpoint, use the version specified in the checkpoint.
                    table_builder.with_version(version as u64)
                } else if let Some(version) = self.chosen_version()? {
                    // Read the snapshot at the version that host 0 chose, so
                    // that the hosts together read one version's files.
                    table_builder.with_version(version)
                } else {
                    match &self.config {
                        DeltaTableReaderConfig {
                            version: Some(_),
                            datetime: Some(_),
                            ..
                        } => {
                            return Err(ControllerError::invalid_transport_configuration(
                                &self.endpoint_name,
                                "at most one of 'version' and 'datetime' options can be specified",
                            ));
                        }
                        DeltaTableReaderConfig {
                            version: None,
                            datetime: None,
                            ..
                        } => table_builder,
                        DeltaTableReaderConfig {
                            version: Some(version),
                            datetime: None,
                            ..
                        } => table_builder.with_version(*version as u64),
                        DeltaTableReaderConfig {
                            version: None,
                            datetime: Some(datetime),
                            ..
                        } => table_builder.with_datestring(datetime).map_err(|e| {
                            ControllerError::invalid_transport_configuration(
                                &self.endpoint_name,
                                &format!(
                            "invalid 'datetime' format (expected ISO-8601/RFC-3339 timestamp): {e}"
                        ),
                            )
                        })?,
                    }
                };

                match tokio::time::timeout(operation_timeout, table_builder.load()).await {
                    Ok(Ok(table)) => break table,
                    Ok(Err(e)) => {
                        if is_retryable_delta_load_error(&e) && retry_count < MAX_RETRIES {
                            retry_count += 1;
                            let backoff_ms = min(1000 * (1 << (retry_count - 1)), 10_000);
                            // The error text can quote a data file path, so it goes to `debug`.
                            warn!(
                                "delta_table {}: error loading delta table '{}' after {retry_count} attempts (retrying in {backoff_ms} ms); the error text is in the log at the debug level",
                                &self.endpoint_name,
                                self.config.display_uri(),
                            );
                            debug!(
                                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                                "delta_table {}: {}",
                                &self.endpoint_name,
                                debug_detail(&self.redactor.redact(&table_error_text(
                                    "error loading delta table",
                                    &self.config.uri,
                                    &format!("{e:?}")
                                ))),
                            );

                            sleep(Duration::from_millis(backoff_ms)).await;
                        } else {
                            let message = table_error_text(
                                "error opening delta table",
                                &self.config.uri,
                                &format!("{e:?}"),
                            ) + catalog_managed_load_hint(&e);
                            return Err(ControllerError::invalid_transport_configuration(
                                &self.endpoint_name,
                                &message,
                            ));
                        }
                    }
                    Err(_timeout) => {
                        if retry_count >= MAX_RETRIES {
                            return Err(ControllerError::invalid_transport_configuration(
                                &self.endpoint_name,
                                &format!(
                                    "timeout loading delta table '{}' after {retry_count} attempts",
                                    self.config.display_uri(),
                                ),
                            ));
                        } else {
                            warn!(
                                "delta_table {}: timeout loading delta table '{}' after {retry_count} attempts, retrying",
                                &self.endpoint_name,
                                self.config.display_uri(),
                            );
                            retry_count += 1;
                            if operation_timeout < Duration::from_secs(240) {
                                operation_timeout *= 2;
                            }
                        }
                    }
                }
            }
        };

        let version = delta_table.version().ok_or_else(|| {
            ControllerError::invalid_transport_configuration(
                &self.endpoint_name,
                "internal error: table version is not available",
            )
        })? as i64;

        check_no_variant_shredding(&self.endpoint_name, &delta_table)?;

        // If we are about to follow the table, set resume state to the current table version, otherwise
        // the connector will remain in the barrier state until at least one transaction is added to the log.
        if !self.config.snapshot() {
            *self.last_resume_status.lock().unwrap() =
                Some(DeltaResumeInfo::follow_mode(version, false));
            *self.last_checkpointable_status.lock().unwrap() =
                DeltaResumeInfo::follow_mode(version, false);
        }

        // Our snapshot scans and CDC listing tables both address files by the
        // table's `root_url()`, so register that store with datafusion.
        // Without it, `select ... from snapshot` fails with "No suitable object
        // store found for <root>". (delta-rs no longer uses the old
        // synthetic `delta-rs://` URL, so we don't register it anymore.)
        let log_store = delta_table.log_store();
        let runtime_env = self.datafusion.runtime_env();
        runtime_env.register_object_store(log_store.root_url(), log_store.root_object_store());

        // if let Some(schema) = delta_table.schema() {
        //     info!("Delta table schema: {schema:?}");
        // }

        info!(
            "delta_table {}: opened delta table '{}' (current table version {})",
            &self.endpoint_name,
            self.config.display_uri(),
            version
        );

        // TODO: Validate that table schema matches relation schema

        // TODO: Validate that timestamp is a valid column.

        Ok(delta_table)
    }

    /// Register `table` as a Datafusion table named "snapshot".
    async fn register_snapshot_table(
        &self,
        table: &Arc<DeltaTable>,
    ) -> Result<(), ControllerError> {
        trace!(
            "delta_table {}: registering table with Datafusion",
            &self.endpoint_name,
        );

        let provider = table.table_provider().await.map_err(|e| {
            ControllerError::input_transport_error(
                &self.endpoint_name,
                true,
                anyhow!("failed to obtain Delta table provider for snapshot: {e}"),
            )
        })?;
        let provider = match &self.distributed {
            Some(distributed) => self
                .snapshot_share(table, provider, &distributed.shard)
                .await
                .map_err(|e| {
                    ControllerError::input_transport_error(&self.endpoint_name, true, e)
                })?,
            None => provider,
        };
        self.datafusion
            .register_table("snapshot", provider)
            .map_err(|e| {
                ControllerError::input_transport_error(
                    &self.endpoint_name,
                    true,
                    anyhow!("failed to register table snapshot with datafusion: {e}"),
                )
            })?;

        Ok(())
    }

    /// Returns a table of this host's part of the snapshot of `table`, given
    /// the `whole` table.
    ///
    /// The hosts of a distributed connector divide the snapshot's data files:
    /// in order by path, the `i`th file goes to the host that `shard` says owns
    /// unit `i`.  Every host opened the same table version, so every host sees
    /// the same files in the same order, and each file goes to exactly one
    /// host.
    ///
    /// Before the division, the hosts drop the files that the snapshot filter
    /// cannot match, with the file skipping of Delta Kernel that the
    /// single-host reader uses (see [`Self::snapshot_skipping_predicate`]).
    /// Every host has the same filter, so every host drops the same files.
    async fn snapshot_share(
        &self,
        table: &DeltaTable,
        whole: Arc<dyn TableProvider>,
        shard: &InputShard,
    ) -> AnyResult<Arc<dyn TableProvider>> {
        let snapshot = table
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?;
        let n_table_files = snapshot.log_data().num_files();
        // `Add` supplies each file's partition values as the log's strings,
        // which `add_partition_columns` needs.
        #[allow(deprecated)]
        let mut adds = table
            .get_active_add_actions_by_predicate(self.snapshot_skipping_predicate(snapshot))
            .map_ok(|file| file.add_action())
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| anyhow!("error listing the files of the Delta table snapshot: {e}"))?;
        adds.sort_by(|a, b| a.path.cmp(&b.path));
        self.record_snapshot_files(SnapshotFiles::new(&adds))?;
        let n_files = adds.len();
        let files = adds
            .iter()
            .enumerate()
            .filter(|(index, _add)| shard.contains(*index as u64))
            .map(|(_index, add)| CdcFile {
                path: &add.path,
                partition_values: Some(&add.partition_values),
                deletion_vector: add.deletion_vector.as_ref(),
            })
            .collect::<Vec<_>>();
        if n_files < n_table_files {
            info!(
                "delta_table {}: host {} reads {} of the {n_files} files that can match the snapshot filter, of the table's {n_table_files} files",
                &self.endpoint_name,
                shard.host(),
                files.len(),
            );
        } else {
            info!(
                "delta_table {}: host {} reads {} of the snapshot's {n_files} files",
                &self.endpoint_name,
                shard.host(),
                files.len(),
            );
        }
        self.consumer.set_input_share(files.len(), n_files);

        let df = match self.files_dataframe(table, &files, "snapshot").await? {
            Some(df) => df,
            // No files: an empty table with the columns that the snapshot query
            // reads.
            None => self
                .project_cdc_columns(
                    self.datafusion
                        .read_table(whole)
                        .map_err(|e| anyhow!("error reading Delta table: {e}"))?,
                )?
                .limit(0, Some(0))
                .map_err(|e| anyhow!("error creating an empty snapshot: {e}"))?,
        };
        Ok(df.into_view())
    }

    /// True if [`Self::snapshot_share`] drops the files that the snapshot
    /// filter cannot match.  A host that resumes from a checkpoint of an older
    /// version, which divided all of the files, must divide them in the same
    /// way.
    fn snapshot_skips_files(&self) -> bool {
        self.last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|status| status.snapshot_skips_files)
    }

    /// True if [`Self::snapshot_skipping_predicate`] ignores the statistics
    /// of float columns.  A host that resumes from a checkpoint of an older
    /// version, which used them, must list the files as that version did.
    fn snapshot_guards_floats(&self) -> bool {
        self.last_resume_status
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(|status| status.snapshot_guards_floats)
    }

    /// Returns the Delta Kernel predicate with which [`Self::snapshot_share`]
    /// skips the files that the snapshot filter cannot match, or `None` to
    /// read every file.
    ///
    /// The single-host reader skips files with the same Delta Kernel code, so
    /// both read the same files.  There is no predicate if there is no filter,
    /// if the checkpoint came from a version that read every file (see
    /// [`Self::snapshot_skips_files`]), if Delta Kernel cannot use the filter,
    /// or if the filter calls a function such as `now()` whose result can
    /// differ between hosts, because then the hosts could list different
    /// files.
    fn snapshot_skipping_predicate(&self, snapshot: &DeltaTableState) -> Option<PredicateRef> {
        let filter = self.effective_snapshot_filter()?;
        if !self.snapshot_skips_files() {
            return None;
        }
        let predicate = || -> AnyResult<Option<PredicateRef>> {
            let df_schema =
                DFSchema::try_from(snapshot.log_data().input_schema().as_ref().clone())?;
            let expr = self.datafusion.parse_sql_expr(&filter, &df_schema)?;
            let varies = expr.exists(|expr| {
                Ok(matches!(expr, Expr::ScalarFunction(function)
                    if function.func.signature().volatility != Volatility::Immutable))
            })?;
            if varies {
                info!(
                    "delta_table {}: the snapshot reads every file, because the snapshot filter calls a function whose result can differ between hosts (filter withheld)",
                    &self.endpoint_name,
                );
                return Ok(None);
            }
            // DataFusion's optimizer coerces types and simplifies a filter
            // before it gives the filter to the single-host reader's table
            // provider, in conjuncts.  Do the same, so that delta-rs gets the
            // same expressions.  For example, this casts the literal in
            // `ts > timestamp '...'` to the type of `ts`.
            let expr = expr
                .rewrite(&mut TypeCoercionRewriter::new(&df_schema))
                .data()?;
            // As `GuardFloatFilters` does for the single-host reader.
            let expr = if self.snapshot_guards_floats() {
                guard_float_conjuncts(expr, &df_schema)
            } else {
                expr
            };
            let expr = ExprSimplifier::new(
                SimplifyContext::builder()
                    .with_schema(Arc::new(df_schema))
                    .build(),
            )
            .simplify(expr)?;
            Ok(file_skipping_predicate(
                &split_conjunction_owned(expr),
                snapshot.snapshot().table_configuration(),
            ))
        };
        predicate().unwrap_or_else(|e| {
            // The filter and the error can hold SQL literals: `debug` only.
            info!(
                "delta_table {}: the snapshot reads every file, because the snapshot filter cannot be prepared for file skipping; the error text is in the log at the debug level",
                &self.endpoint_name,
            );
            debug!(
                target: feldera_types::constants::USER_DATA_LOG_TARGET,
                "delta_table {}: {}",
                &self.endpoint_name,
                debug_detail(&format!(
                    "snapshot filter '{filter}': {}",
                    self.redactor.redact(&e.to_string())
                )),
            );
            None
        })
    }

    /// Records `files`, the files that the hosts divide, in the resume info of
    /// a distributed connector whose snapshot is pending, or checks them
    /// against the files that its checkpoint recorded (see
    /// [`DeltaResumeInfo::snapshot_files`]).
    fn record_snapshot_files(&self, files: SnapshotFiles) -> AnyResult<()> {
        let mut last_resume_status = self.last_resume_status.lock().unwrap();
        let Some(status) = last_resume_status
            .as_mut()
            .filter(|status| status.snapshot_pending)
        else {
            return Ok(());
        };
        match &status.snapshot_files {
            Some(recorded) if *recorded != files => bail!(
                "this host lists {} data files for the snapshot, but its checkpoint lists {} files with other paths or file skipping.  The other hosts may have read their parts of the checkpoint's list already, so this host cannot read its part of a different list.  Resume the pipeline with the version of Feldera that took the checkpoint.",
                files.count,
                recorded.count
            ),
            Some(_) => (),
            None => {
                status.snapshot_files = Some(files.clone());
                let mut checkpointable = self.last_checkpointable_status.lock().unwrap();
                if checkpointable.snapshot_pending {
                    checkpointable.snapshot_files = Some(files);
                }
            }
        }
        Ok(())
    }

    /// Validate the filter expression specified in the 'snapshot_filter' parameter.
    fn validate_snapshot_filter(&self) -> Result<(), ControllerError> {
        if let Some(filter) = &self.config.snapshot_filter {
            validate_sql_expression(filter).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error parsing 'snapshot_filter' expression '{filter}': {e}"),
                )
            })?;
        }

        Ok(())
    }

    /// Validate the filter expression specified in the 'filter' parameter.
    fn validate_filter(&self) -> Result<(), ControllerError> {
        if let Some(filter) = &self.config.filter {
            validate_sql_expression(filter).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error parsing 'filter' expression '{filter}': {e}"),
                )
            })?;
        }

        Ok(())
    }

    /// SQL expression that combines the snapshot filter and the filter is either or both are specified.
    fn effective_snapshot_filter(&self) -> Option<String> {
        match (&self.config.snapshot_filter, &self.config.filter) {
            (Some(snapshot_filter), Some(filter)) => {
                Some(format!("({snapshot_filter}) and ({filter})"))
            }
            (Some(snapshot_filter), None) => Some(snapshot_filter.to_string()),
            (None, Some(filter)) => Some(filter.to_string()),
            (None, None) => None,
        }
    }

    /// Validate the cdc_order_by expression.
    fn validate_cdc_order_by(&self) -> Result<(), ControllerError> {
        if let Some(order_by) = &self.config.cdc_order_by {
            validate_sql_order_by(order_by).map_err(|e| {
                ControllerError::invalid_transport_configuration(
                    &self.endpoint_name,
                    &format!("error parsing 'cdc_order_by' expression '{order_by}': {e}"),
                )
            })?;
        }

        Ok(())
    }

    /// Convert the delete filter SQL expression into a Datafusion PhysicalExpr.
    ///
    /// Compile `cdc_delete_filter`, if configured, against `schema`: the schema of
    /// the frame the filter will evaluate.
    fn compile_delete_filter(&self, schema: &DFSchema) -> AnyResult<Option<Arc<dyn PhysicalExpr>>> {
        let Some(delete_filter) = self.config.cdc_delete_filter.as_deref() else {
            return Ok(None);
        };

        let filter_expr = self
            .datafusion
            .parse_sql_expr(delete_filter, schema)
            .map_err(|e| {
                anyhow!("invalid 'cdc_delete_filter' expression '{delete_filter}': {e}")
            })?;

        // Coerce the expression's types the way the logical analyzer does for a
        // planned predicate. Compiling a physical expression directly skips that
        // pass, and then a literal keeps whatever type the parser gave it: a
        // `Utf8` literal compared against a `Utf8View` column reaches the Arrow
        // kernel as "Invalid comparison operation: Utf8View == Utf8".
        let filter_expr = filter_expr
            .rewrite(&mut TypeCoercionRewriter::new(schema))
            .data()
            .map_err(|e| {
                anyhow!("cannot compile 'cdc_delete_filter' expression '{delete_filter}': {e}")
            })?;

        let physical_expr = DefaultPhysicalPlanner::default()
            .create_physical_expr(
                &filter_expr,
                schema,
                &self.datafusion.state(),
                &PhysicalPlanningContext::default(),
            )
            .map_err(|e| {
                anyhow!("cannot compile 'cdc_delete_filter' expression '{delete_filter}': {e}")
            })?;

        Ok(Some(physical_expr))
    }

    /// Validate the filter expression specified in the 'cdc_delete_filter'
    /// parameter by compiling it against the snapshot schema. Each transaction
    /// compiles the expression again, against the frame it reads.
    async fn validate_cdc_delete_filter(&self) -> Result<(), ControllerError> {
        if self.config.cdc_delete_filter.is_none() {
            return Ok(());
        }

        let invalid_config =
            |e: String| ControllerError::invalid_transport_configuration(&self.endpoint_name, &e);

        let snapshot_df = self.datafusion.table("snapshot").await.map_err(|_e| {
            invalid_config(format!(
                "internal error validating 'cdc_delete_filter'; {REPORT_ERROR}: table 'snapshot' not found"
            ))
        })?;
        let snapshot_df = self
            .project_cdc_columns(snapshot_df)
            .map_err(|e| invalid_config(e.to_string()))?;

        self.compile_delete_filter(snapshot_df.schema())
            .map(|_| ())
            .map_err(|e| invalid_config(e.to_string()))
    }

    /// Prepare to read initial snapshot, if required by endpoint configuration.
    ///
    /// * register snapshot as a datafusion table
    /// * validate the timestamp column against the registered snapshot
    async fn prepare_snapshot_query(&self, table: &Arc<DeltaTable>) -> Result<(), ControllerError> {
        if !self.config.snapshot() && !self.config.is_cdc() {
            return Ok(());
        }

        self.register_snapshot_table(table).await?;

        if let Some(timestamp_column) = &self.config.timestamp_column {
            validate_timestamp_column(
                &self.endpoint_name,
                timestamp_column,
                &self.datafusion,
                &self.schema,
                "see DeltaLake connector documentation for more details: https://docs.feldera.com/connectors/sources/delta"
            )
            .await?;
        };

        Ok(())
    }

    /// Check at startup what a change feed read needs from the table.
    ///
    /// `change_feed = require` fails unless the table has `delta.enableChangeDataFeed` set.
    /// `auto` accepts either.
    /// Rejects a TIMESTAMP column that the table stores as anything but an
    /// Arrow timestamp, which `delta_input_serde_config` would read as
    /// microseconds.
    fn validate_timestamp_columns(&self) -> Result<(), ControllerError> {
        let invalid = |message: String| {
            ControllerError::invalid_transport_configuration(&self.endpoint_name, &message)
        };
        let schema = self.logical_schema().map_err(|e| invalid(e.to_string()))?;
        self.check_used_timestamp_columns(&schema).map_err(invalid)
    }

    /// Checks the TIMESTAMP columns that the connector reads. It does not read
    /// an unused column that `skip_unused_columns` skips, so the type of that
    /// column in the table does not matter.
    fn check_used_timestamp_columns(&self, schema: &ArrowSchema) -> Result<(), String> {
        let used = self.used_sql_columns();
        let fields: Vec<Field> = self
            .schema
            .fields
            .iter()
            .filter(|f| used.contains(&f.name.name()))
            .cloned()
            .collect();
        check_timestamp_columns(&fields, schema)
    }

    fn validate_change_data_feed(&self, table: &DeltaTable) -> Result<(), ControllerError> {
        if !self.config.reads_change_feed() {
            return Ok(());
        }

        let invalid = |message: String| {
            ControllerError::invalid_transport_configuration(&self.endpoint_name, &message)
        };

        let enabled = table
            .snapshot()
            .map_err(|e| invalid(format!("error accessing Delta table snapshot: {e}")))?
            .snapshot()
            .table_properties()
            .enable_change_data_feed();
        self.change_data_feed_enabled
            .store(enabled, Ordering::Relaxed);

        if !enabled {
            // `auto` is content either way: the fallback is what it is for.
            return if self.config.requires_change_feed() {
                Err(invalid(format!(
                    "'change_feed' is set to 'require', but the Delta table '{}' does not have \
                     the '{ENABLE_CHANGE_DATA_FEED}' property set to 'true', so it records no \
                     change data. Set the property on the table (changes committed before it is set \
                     are not recorded), or set 'change_feed' to 'auto'.",
                    self.config.display_uri(),
                )))
            } else {
                Ok(())
            };
        }

        // Delta reserves the name for the change feed, so a table recording one
        // cannot also declare it as a column.
        let schema = self.logical_schema().map_err(|e| invalid(e.to_string()))?;
        if let Some(column) = reserved_change_type_column(&schema) {
            return Err(invalid(format!(
                "the Delta table '{}' records a change data feed and also has a column named \
                 '{column}', which the feed reserves under the name \
                 '{CHANGE_TYPE_COLUMN}'; set 'change_feed' to 'off' to read this table from its \
                 file actions instead.",
                self.config.display_uri(),
            )));
        }

        Ok(())
    }

    /// Prepare to process CDC stream.
    async fn prepare_cdc(&self) -> Result<(), ControllerError> {
        self.validate_cdc_config()?;

        self.validate_cdc_delete_filter().await
    }

    /// Execute a SQL query to load a complete or partial snapshot of the DeltaTable.
    /// Returns the total number of records processed.
    ///
    /// `transaction` is the label of the transaction to read into, as from
    /// [`Self::snapshot_transaction_label`].
    ///
    /// Fails with an error if the function fails to read the snapshot after retrying
    /// `num_retries` times.
    async fn execute_snapshot_query(
        &self,
        query: &str,
        descr: &str,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        transaction: Option<Option<String>>,
        num_retries: u32,
    ) -> Result<usize, AnyError> {
        let descr = format!("{descr} query '{query}'");
        debug!(
            target: feldera_types::constants::USER_DATA_LOG_TARGET,
            "delta_table {}: {}",
            &self.endpoint_name,
            debug_detail(&format!(
                "retrieving data from the Delta table snapshot using {descr}"
            )),
        );

        let options: SQLOptions = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false);

        let df = match self.datafusion.sql_with_options(query, options).await {
            Ok(df) => df,
            Err(e) => {
                return Err(anyhow!("error compiling query '{query}': {e}"));
            }
        };

        // One-shot physical-plan dump for debugging ordering / parallelism
        // decisions. Enable with DELTA_SNAPSHOT_EXPLAIN=true and the `debug` log
        // level. The plan is logged once per snapshot query at DEBUG level: the
        // plan has the query's literals and data file paths.
        if matches!(
            std::env::var("DELTA_SNAPSHOT_EXPLAIN")
                .ok()
                .as_deref()
                .map(str::to_ascii_lowercase)
                .as_deref(),
            Some("true" | "1")
        ) {
            match df.clone().create_physical_plan().await {
                Ok(plan) => {
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {}: {}",
                        &self.endpoint_name,
                        debug_detail(&format!("physical plan for {descr}:"))
                    );
                    // One line per operator, each cut on its own: the tree stays whole, and
                    // a long list of data files does not.
                    for line in displayable(plan.as_ref()).indent(true).to_string().lines() {
                        debug!(
                            target: feldera_types::constants::USER_DATA_LOG_TARGET,
                            "delta_table {}: {}",
                            &self.endpoint_name,
                            debug_detail(line)
                        );
                    }
                }
                Err(e) => {
                    warn!(
                        "delta_table {}: failed to compute the physical plan of a snapshot query; the error text is in the log at the debug level",
                        &self.endpoint_name,
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {}: {}",
                        &self.endpoint_name,
                        debug_detail(
                            &self.redactor.redact(&format!(
                                "failed to compute physical plan for {descr}: {e}"
                            ))
                        )
                    );
                }
            }
        }

        self.execute_df(
            df,
            Polarity::Fixed(true),
            &descr,
            input_stream,
            receiver,
            transaction,
            num_retries,
            None,
            // The snapshot reads through delta-rs's table provider, which
            // states the log's totals in the plan, so the batch size is
            // derived from there.
            None,
        )
        .await
    }

    /// Execute a prepared dataframe and push data from it to the circuit.
    ///
    /// * `polarity` - determines whether records in the dataframe should be
    ///   inserted to or deleted from the table.
    ///
    /// * `descr` - dataframe description used to construct error message.
    ///
    /// * `input_stream` - handle to push updates to.
    ///
    /// * `receiver` - used to block the function until the endpoint is unpaused.
    ///
    /// * `transaction` - execute the dataframe as part of a transaction with the given label (is `Some`).
    ///
    /// * `max_retries` - the maximum number of retries to attempt if the function fails to read the log entry.
    ///
    /// * `version` - the table version whose data is being read, named in the
    ///   error message. `None` for the initial snapshot, which spans many.
    ///
    /// * `read_size` - how big the Delta log says this read is, used to bound
    ///   the decoded batch size. `None` falls back to what DataFusion derived
    ///   for the plan, and then to the configured batch size.
    ///
    /// Returns the total number of records processed.
    ///
    /// Returns an error if the function fails to read the log entry after performing the configured
    /// number of retries. Note that errors parsing table records are not reported here; they are
    /// reported by calling `consumer.error`.
    ///
    /// On error, the function commits the current transaction if any, unless the transaction must
    /// hold all of its input (see [`Self::commits_transaction_on_error`]). It is possible that some
    /// of the records have been processed and pushed to the circuit before the error.
    ///
    /// If `max_retries` is >0, the function can push duplicate inputs to the circuit as part of the
    /// retry loop.
    #[allow(clippy::too_many_arguments)]
    async fn execute_df(
        &self,
        dataframe: DataFrame,
        polarity: Polarity,
        descr: &str,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        transaction: Option<Option<String>>,
        max_retries: u32,
        version: Option<i64>,
        read_size: Option<ReadSize>,
    ) -> Result<usize, AnyError> {
        let mut retry_count = 0;
        loop {
            match self
                .execute_df_inner(
                    dataframe.clone(),
                    polarity.clone(),
                    input_stream,
                    receiver,
                    &transaction,
                    read_size,
                )
                .await
            {
                Ok(total_records) => {
                    self.consumer
                        .update_connector_health(ConnectorHealth::healthy());
                    return Ok(total_records);
                }
                Err(e) => {
                    retry_count += 1;
                    if retry_count - 1 == max_retries {
                        // The caller reports a fatal error, after which the health no
                        // longer changes.
                        let message = format!(
                            "error retrieving {descr} after {retry_count} attempts{}: {e}",
                            version_suffix(version)
                        );
                        return Err(anyhow!(message));
                    }
                    let backoff_delay = calculate_backoff_delay(retry_count - 1);

                    let message = format!(
                        "error retrieving {descr} after {retry_count} attempts{}: {e}; retrying in {backoff_delay:?}",
                        version_suffix(version)
                    );
                    let message = self.redactor.redact(&message);
                    self.consumer
                        .update_connector_health(ConnectorHealth::unhealthy(&message));
                    // `descr` can hold a query with timestamp bounds or a data file path, and
                    // the error text can quote a value, so both go to `debug`.
                    warn!(
                        "delta_table {}: error reading the table after {retry_count} attempts{}; retrying in {backoff_delay:?}. What was read and the error text are in the log at the debug level",
                        &self.endpoint_name,
                        version_suffix(version)
                    );
                    debug!(
                        target: feldera_types::constants::USER_DATA_LOG_TARGET,
                        "delta_table {}: {}",
                        &self.endpoint_name,
                        debug_detail(&message)
                    );
                    sleep(backoff_delay).await;
                }
            }
        }
    }

    /// Execute `dataframe`, with the decoded batch bounded in bytes rather than
    /// only in rows.
    ///
    /// The plan is built to derive the batch size from, since that needs the
    /// scan's statistics and its partition count, and then built again once the
    /// size is known. Setting the size on the task context alone is not enough:
    /// `FilterExec` takes its batch size when it is planned
    /// (`physical_planner.rs` hands it `session_state.config().batch_size()`)
    /// and feeds that frozen value to a coalescer, so it would buffer the
    /// smaller batches back up to the size the first plan was built with. One
    /// is in the plan whenever `filter` or `snapshot_filter` is set, and it
    /// survives planning because `parquet.pushdown_filters` is off by default.
    ///
    /// Planning twice is why the second pass is conditional: a read that keeps
    /// the configured size, which is the common one, is planned once.
    async fn execute_stream(
        &self,
        dataframe: DataFrame,
        read_size: Option<ReadSize>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let (mut state, logical) = dataframe.into_parts();

        let plan = state.create_physical_plan(&logical).await?;
        let partitions = scan_partitions(&plan);
        let default_rows = state.config().batch_size();
        let rows = read_size
            .or_else(|| plan_read_size(plan.as_ref()))
            .and_then(|size| size.batch_rows(partitions, default_rows))
            .filter(|rows| *rows < default_rows);

        if let Some(rows) = rows {
            debug!(
                "delta_table {}: reading {rows} rows per batch instead of {default_rows}, to \
                 keep {partitions} concurrent readers within {} MB of decoded data",
                &self.endpoint_name,
                DECODE_BUDGET_BYTES / 1024 / 1024,
            );
            state.config_mut().options_mut().execution.batch_size =
                ConfigNonZeroUsize::try_new(rows)?;
        }
        let plan = if rows.is_some() {
            state.create_physical_plan(&logical).await?
        } else {
            plan
        };

        execute_stream(plan, state.task_ctx())
    }

    /// Returns true if a read that fails commits the transaction that it reads
    /// into, so that the transaction does not stay open until the read
    /// succeeds.
    ///
    /// Two kinds of transaction stay open instead, and the retry reads into
    /// them again:
    ///
    /// - A distributed snapshot's transaction must contain every host's whole
    ///   part of the snapshot, so that the home host's changes to the table
    ///   cannot reach the circuit before rows that this host reads again
    ///   after an error.
    /// - In the manual transaction mode, the transaction must contain all of
    ///   the table versions up to the target that the client set.
    ///
    /// # Arguments
    ///
    /// * `transaction` - The label of the transaction that the read starts or
    ///   continues, if any.
    fn commits_transaction_on_error(&self, transaction: &Option<Option<String>>) -> bool {
        !self.is_manual()
            && !(self.distributed.is_some() && Self::is_snapshot_transaction_label(transaction))
    }

    // A single attempt of the `execute_df` retry loop.
    #[allow(clippy::too_many_arguments)]
    async fn execute_df_inner(
        &self,
        dataframe: DataFrame,
        polarity: Polarity,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        transaction: &Option<Option<String>>,
        read_size: Option<ReadSize>,
    ) -> Result<usize, String> {
        wait_running(receiver).await;
        let transaction = self.follow_start_transaction(transaction);

        let commit_on_error = self.commits_transaction_on_error(&transaction);

        // Limit the number of connectors simultaneously reading from Delta Lake.
        let mut token = Some(DELTA_READER_SEMAPHORE.acquire().await.unwrap());

        let mut stream = match self.execute_stream(dataframe, read_size).await {
            Err(e) => {
                return Err(error_with_sources(&e));
            }
            Ok(stream) => stream,
        };

        // We declare the connector healthy at this point.
        self.consumer
            .update_connector_health(ConnectorHealth::healthy());

        let mut num_batches = 0;
        let mut total_records = 0usize;

        let queue = self.queue.clone();

        let num_parsers = self.config.num_parsers() as usize;
        let fields = Arc::new(self.schema.fields.clone());

        // Create a job queue to efficiently parse record batches retrieved by the query.
        let job_queue = JobQueue::<
            (RecordBatch, DateTime<Utc>),
            (Option<StagedInputBuffer>, Vec<ParseError>, DateTime<Utc>),
        >::new(
            num_parsers,
            move || {
                let polarity = polarity.clone();
                let fields = fields.clone();
                let mut input_stream = input_stream.fork();

                Box::new(move |(batch, timestamp)| {
                    let (parsed_buffer, errors) =
                        Self::parse_record_batch(batch, &polarity, &fields, input_stream.as_mut());
                    let staged_buffer = parsed_buffer.map(|buffer| {
                        let len = buffer.len();
                        StagedInputBuffer::new(input_stream.stage(vec![buffer]), len)
                    });
                    (staged_buffer, errors, timestamp)
                })
            },
            move |(buffer, errors, timestamp)| {
                queue.push_entry(
                    InputQueueEntry::new_with_aux(timestamp, QueueEntry::ResumeInfo(None))
                        .with_buffer(buffer)
                        .with_start_transaction(transaction.clone()),
                    errors,
                )
            },
        );

        // Use the timestamp when we start retrieving the next batch as the ingestion timestamp.
        let mut timestamp = Utc::now();

        while let Some(batch) = stream.next().await {
            if *receiver.borrow() != PipelineState::Running {
                // A paused reader may not be drained until other readers finish, so it
                // must not hold a permit while it waits.
                drop(token.take());
                wait_running(receiver).await;
                token = Some(DELTA_READER_SEMAPHORE.acquire().await.unwrap());
            }
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    drop(job_queue);
                    // We don't have a way to rollback the transaction at this point. The best
                    // we can do is commit the transaction so it doesn't block the pipeline.
                    // This means that the connector will generate duplicate inputs on a retry.
                    //
                    // In catchup mode the committed transaction may cover only part of the
                    // current catchup window. Drop the transaction label so the next retry (or
                    // the next loop iteration for the same Delta version) starts a new Feldera
                    // transaction while the catchup target stays unchanged.
                    if self.config.transaction_mode == DeltaTableTransactionMode::Catchup {
                        self.abandon_catchup_follow_transaction();
                    }
                    self.queue.push_entry(
                        InputQueueEntry::new_with_aux(timestamp, QueueEntry::Rollback)
                            // If we started a transaction while processing the log entry, commit it now.
                            .with_commit_transaction(commit_on_error),
                        Vec::new(),
                    );
                    // The retry starts a new transaction.
                    if commit_on_error {
                        *self.counted_snapshot_transaction.lock().unwrap() = None;
                    }

                    return Err(format_datafusion_error(
                        &self.datafusion,
                        &format!("error retrieving batch {num_batches}"),
                        &e,
                    ));
                }
            };
            num_batches += 1;
            total_records += batch.num_rows();

            // Use the timestamp when the batch was retrieved as the ingestion timestamp.
            job_queue.push_job((batch, timestamp)).await;
            timestamp = Utc::now();
        }

        job_queue.flush().await;
        Ok(total_records)
    }

    fn parse_record_batch(
        batch: RecordBatch,
        polarity: &Polarity,
        fields: &[Field],
        input_stream: &mut dyn ArrowStream,
    ) -> (Option<Box<dyn InputBuffer>>, Vec<ParseError>) {
        // `ChangeType` takes its polarities out of the batch, so resolve the
        // polarity vector first and rebind `batch` to what is left.
        let (batch, polarities) = match polarity {
            Polarity::Fixed(_) => (batch, None),
            Polarity::DeleteFilter(expr) => match eval_delete_filter(expr.as_ref(), &batch) {
                Ok(polarities) => (batch, Some(polarities)),
                Err(e) => {
                    return (
                        None,
                        vec![ParseError::bin_envelope_error(e.to_string(), &[], None)],
                    );
                }
            },
            Polarity::ChangeType => match take_change_type_polarities(batch) {
                Ok(split) => (split.0, Some(split.1)),
                Err(e) => {
                    return (
                        None,
                        vec![ParseError::bin_envelope_error(e.to_string(), &[], None)],
                    );
                }
            },
        };

        // `delta_input_serde_config` reads timestamps as microseconds. The startup
        // check is not sufficient: the schema of the table can change later.
        let batch = match check_timestamp_columns(fields, batch.schema_ref())
            .map_err(|e| e.to_string())
            .and_then(|()| timestamps_to_micros(batch, fields).map_err(|e| e.to_string()))
        {
            Ok(batch) => batch,
            Err(e) => {
                return (None, vec![ParseError::bin_envelope_error(e, &[], None)]);
            }
        };
        // Columns in declaration order are read by position, which is faster.
        let (batch, by_name) = order_columns(batch, fields);
        if let Some(reason) = by_name {
            debug!("reading the records of a batch by field name: {reason}");
        }

        let result = match (polarity, &polarities) {
            (_, Some(polarities)) => input_stream.insert_with_polarities(&batch, polarities, &None),
            (Polarity::Fixed(true), None) => input_stream.insert(&batch, &None),
            (Polarity::Fixed(false), None) => input_stream.delete(&batch, &None),
            // The other two variants always produce a polarity vector above.
            (_, None) => unreachable!("only Polarity::Fixed reaches the deserializer unpolarized"),
        };
        let errors = result.map_or_else(
            |e| {
                vec![ParseError::bin_envelope_error(
                    format!("error deserializing table records from Parquet data: {e}"),
                    &[],
                    None,
                )]
            },
            |()| Vec::new(),
        );

        (input_stream.take_all(), errors)
    }

    /// Apply actions from a transaction log entry.
    ///
    /// Only `Add` and `Remove` actions are picked up.
    ///
    /// Returns an error if the connector failed to read the log entry after performing the `self.config.max_retries`
    /// number of retries. Note that errors parsing table records are not reported here; they are
    /// reported in the `execute_df` method by calling `consumer.error`.
    ///
    /// On error, the function commits the current transaction if any, unless the transaction must
    /// hold all of its input (see [`Self::commits_transaction_on_error`]). It is possible that some
    /// of the records have been processed and pushed to the circuit before the error.
    ///
    /// If `self.config.max_retries` is >0, the function can push duplicate inputs to the circuit as part of the
    /// retry loop.
    #[allow(clippy::too_many_arguments)]
    async fn process_log_entry(
        &self,
        new_version: i64,
        actions: &[Action],
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
        commit_transaction: bool,
    ) -> AnyResult<()> {
        if self.config.verbose > 0 {
            // Don't log actions we ignore to limit spurious logging. E.g., delta lake
            // optimization passes can generate thousand of noop actions.
            let data_change_actions = actions
                .iter()
                .filter(|action| match action {
                    Action::Add(add) if add.data_change => true,
                    Action::Remove(remove) if remove.data_change => true,
                    Action::Cdc(_) => self.config.reads_change_feed(),
                    _ => false,
                })
                .collect::<Vec<_>>();
            // The actions name data files and hold their statistics, which are pipeline data:
            // `info` has their number, and `debug` the start of each one.
            info!(
                "delta_table {}: log entry for table version {new_version}: {} data change action(s){}; the start of each action is in the log at the debug level",
                &self.endpoint_name,
                data_change_actions.len(),
                if actions.len() > data_change_actions.len() {
                    format!(
                        " ({} other action(s))",
                        actions.len() - data_change_actions.len()
                    )
                } else {
                    "".to_string()
                }
            );
            for action in &data_change_actions {
                debug!(
                    target: feldera_types::constants::USER_DATA_LOG_TARGET,
                    "delta_table {}: {}",
                    &self.endpoint_name,
                    debug_detail(&format!(
                        "log entry for table version {new_version}: {action:?}"
                    ))
                );
            }
        }

        // A commit can turn VARIANT shredding on while we follow the table.
        for action in actions {
            if let Action::Protocol(protocol) = action {
                refuse_variant_shredding(&self.endpoint_name, protocol)?;
            }
        }

        // Adopt a schema change carried by this commit before reading its data,
        // so the files are interpreted against the right schema.
        self.advance_schema(new_version, actions).await?;

        // Use the time when we _started_ reading transaction data as the ingestion timestamp.
        let timestamp = Utc::now();

        if self.config.is_cdc() {
            self.process_cdc_transaction(
                actions,
                new_version,
                table,
                input_stream,
                receiver,
                start_transaction,
            )
            .await?;
        } else if self.config.reads_change_feed() {
            self.process_change_feed_log_entry(
                new_version,
                actions,
                table,
                input_stream,
                receiver,
                start_transaction,
            )
            .await?;
        } else {
            self.process_follow_actions(
                actions,
                new_version,
                table,
                input_stream,
                receiver,
                start_transaction,
            )
            .await?;
        }

        // Empty buffer to indicate checkpointable state.
        let resume_info = self.follow_resume_info(new_version, commit_transaction);
        self.queue.push_entry(
            InputQueueEntry::new_with_aux(timestamp, QueueEntry::ResumeInfo(Some(resume_info)))
                // If we started a transaction while processing the log entry, commit it now.
                .with_commit_transaction(commit_transaction),
            Vec::new(),
        );

        self.metrics.set_last_ingested_version(new_version);

        Ok(())
    }

    /// Apply one commit's `Add` and `Remove` actions as a ZSet delta: every added
    /// file's rows are inserted, every removed file's rows retracted.
    ///
    /// This is what a `change_feed = off` connector does with every commit, and
    /// what any connector does with a commit that recorded no change data.
    async fn process_follow_actions(
        &self,
        actions: &[Action],
        version: i64,
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        // Compute the projected read set once for the whole transaction; each
        // `process_action` borrows the `&str` view rather than re-collecting it
        // per Add/Remove. `used_column_names` owns the strings the view points at.
        let used_column_names = self.used_columns();
        let used_columns: Vec<&str> = used_column_names.iter().map(String::as_str).collect();

        // TODO: consider processing all Add actions and all Remove actions in one
        // go using `ListingTable`, which understands partitioning and can probably
        // parallelize the load.

        // A same-path Add+Remove is a deletion-vector rewrite (DELETE/MERGE):
        // Delta files are immutable and path-addressed, so the bytes are
        // unchanged and only the DV differs. Its logical change is just the
        // rows the DV newly masks (deleted) or un-masks (restored), so we
        // read only those rows rather than re-reading the whole file.
        //
        // Index the data-change `Add` actions by path (a metadata-only
        // rewrite has data_change == false and never pairs). The Delta
        // protocol allows at most one `Add` per path in a commit.
        let adds_by_path: BTreeMap<&str, &AddAction> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Add(add) if add.data_change => Some((add.path.as_str(), add)),
                _ => None,
            })
            .collect();

        // Row-position delta of each same-path rewrite, keyed by file path.
        // The pair is (newly deleted = rows the new DV masks but the old did
        // not, restored = rows the old DV masked but the new does not).
        let mut dv_deltas: BTreeMap<&str, (RoaringTreemap, RoaringTreemap)> = BTreeMap::new();
        for action in actions {
            let Action::Remove(remove) = action else {
                continue;
            };
            if !remove.data_change {
                continue;
            }
            if let Some(add) = adds_by_path.get(remove.path.as_str()) {
                let description = format!("file '{}'", remove.path);
                let old_dv = self
                    .decode_dv(table, remove.deletion_vector.as_ref(), &description)
                    .await?;
                let new_dv = self
                    .decode_dv(table, add.deletion_vector.as_ref(), &description)
                    .await?;
                // newly deleted = in the new DV but not the old; restored = the reverse.
                dv_deltas.insert(remove.path.as_str(), (&new_dv - &old_dv, &old_dv - &new_dv));
            }
        }

        // Process deletes before inserts. Semantically, delete actions are
        // applied before insert actions; however the delta standard doesn't
        // guarantee that actions occur in any particular order in the transaction log
        // entry.
        //
        // Each pass hands `process_follow_action` the row-index delta for its
        // side of a same-path pair (the `Remove` retracts the newly-deleted
        // rows; the `Add` inserts the restored rows) or `None` for an unpaired
        // action, which is then read whole. `dv_deltas` is keyed only by
        // data-change pairs, so a metadata-only action never matches.
        for action in actions {
            if let Action::Remove(remove) = action {
                let newly_deleted = dv_deltas
                    .get(remove.path.as_str())
                    .map(|(newly_deleted, _)| newly_deleted);
                self.process_follow_action(
                    action,
                    &remove.path,
                    remove.partition_values.as_ref(),
                    newly_deleted,
                    false,
                    version,
                    // The `Remove` side of a same-path rewrite reads the file
                    // its paired `Add` names: one immutable file, two deletion
                    // vectors, so the same bytes and the same rows. Only the
                    // `Add` records a row count, which is why the ratio comes
                    // from there. An unpaired `Remove` finds nothing here and
                    // is read whole below, unmeasured.
                    adds_by_path
                        .get(remove.path.as_str())
                        .copied()
                        .and_then(add_read_size),
                    table,
                    &used_columns,
                    input_stream,
                    receiver,
                    start_transaction.clone(),
                )
                .await?;
            }
        }

        for action in actions {
            if let Action::Add(add) = action {
                let restored = dv_deltas
                    .get(add.path.as_str())
                    .map(|(_, restored)| restored);
                self.process_follow_action(
                    action,
                    &add.path,
                    Some(&add.partition_values),
                    restored,
                    true,
                    version,
                    add_read_size(add),
                    table,
                    &used_columns,
                    input_stream,
                    receiver,
                    start_transaction.clone(),
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Ingest one commit from the change data files it recorded.
    ///
    /// A commit that recorded none is read from its `add` and `remove` actions
    /// instead: the Delta protocol lets a writer skip change data files when a
    /// commit only adds or only removes rows, so an append never writes one.
    /// That path also covers a table whose `delta.enableChangeDataFeed` was
    /// turned off after the connector started, and it applies deletion vectors,
    /// which a change data file never carries.
    async fn process_change_feed_log_entry(
        &self,
        new_version: i64,
        actions: &[Action],
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        self.warn_if_change_data_feed_disabled(new_version, actions);

        // `cdc` actions carry `dataChange: false` by protocol -- they describe a
        // change rather than making one -- so, unlike `add` and `remove`, they
        // are not filtered on that flag.
        let change_files: Vec<&AddCdcAction> = actions
            .iter()
            .filter_map(|action| match action {
                Action::Cdc(file) => Some(file),
                _ => None,
            })
            .collect();

        if change_files.is_empty() {
            self.metrics
                .commits_from_file_actions
                .fetch_add(1, Ordering::Relaxed);
            return self
                .process_follow_actions(
                    actions,
                    new_version,
                    table,
                    input_stream,
                    receiver,
                    start_transaction,
                )
                .await;
        }
        self.metrics
            .commits_from_change_data
            .fetch_add(1, Ordering::Relaxed);

        // The commit's `add` and `remove` actions are deliberately ignored: the
        // protocol requires a reader that finds change data files to take the
        // row-level changes from them alone. Reading both would double-count.
        let description = format!(
            "change data files {}",
            describe_paths(change_files.iter().map(|f| f.path.as_str()))
        );

        // Group files based on the values of partition columns (extracted from filenames).
        let partition_keys = self.partition_value_keys()?;
        let mut groups: BTreeMap<Vec<Option<Option<String>>>, Vec<&AddCdcAction>> = BTreeMap::new();
        for file in &change_files {
            let key = partition_keys
                .iter()
                .map(|key| file.partition_values.get(key).cloned())
                .collect();
            groups.entry(key).or_default().push(file);
        }

        let read_schema = self.change_data_read_schema()?;
        let mut dfs: Vec<DataFrame> = Vec::new();
        for group in groups.values() {
            let df = self
                .change_data_group_dataframe(table, group, &read_schema, &description)
                .await?;
            let df = self.project_physical_to_logical(df)?;
            dfs.push(self.add_partition_columns(
                df,
                Some(&group[0].partition_values),
                &[CHANGE_TYPE_COLUMN],
                &description,
            )?);
        }

        let mut dfs = dfs.into_iter();
        // `change_files` is non-empty, so grouping produced at least one frame.
        let df = dfs.next().expect("at least one change data file group");
        let df = dfs.try_fold(df, |acc, df| {
            acc.union(df).map_err(|e| {
                anyhow!("internal error processing {description}; {REPORT_ERROR}; error combining change data files: {e}")
            })
        })?;

        // Filter first: it may name Delta columns the SQL table never declares,
        // which the projection then drops. This is the order `emit_provider`
        // uses, so a row is admitted on the same terms in both modes.
        let df = apply_filter(df, self.config.filter.as_deref(), &description, None)?;

        let mut columns = self.used_columns();
        columns.push(CHANGE_TYPE_COLUMN.to_string());
        let columns: Vec<&str> = columns.iter().map(String::as_str).collect();
        let df = df.select_columns(&columns).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error selecting columns: {e}")
        })?;

        // Retractions must reach the circuit before the insertions of the same
        // commit.
        for (half, predicate) in [
            ("retractions", RETRACTED_CHANGE_TYPES),
            ("insertions", INSERTED_CHANGE_TYPES),
        ] {
            let pass = apply_filter(df.clone(), Some(predicate), &description, None)?;
            self.execute_df(
                pass,
                Polarity::ChangeType,
                &format!("{description} ({half})"),
                input_stream,
                receiver,
                start_transaction.clone(),
                self.config.max_retries(),
                Some(new_version),
                // A `cdc` action carries the file's size but no row count, so
                // there is no ratio to size the batch from, and the table it is
                // read through has no statistics. The read keeps the configured
                // batch size.
                None,
            )
            .await?;
        }

        Ok(())
    }

    /// One frame over the change data files of a single partition.
    ///
    /// A `uc://` location has no directory to list, so its files are read
    /// through the object store; every other location reads them through one
    /// [`ListingTable`], spread over at most `target_partitions` readers.
    ///
    /// Either way one provider covers the whole group. Reading each file
    /// through its own provider and unioning them gave the plan one partition
    /// per file, all of which DataFusion then drove at once, so a commit of a
    /// few hundred change data files held a few hundred Parquet readers open,
    /// each with per-column state that no batch size reaches.
    async fn change_data_group_dataframe(
        &self,
        table: &DeltaTable,
        group: &[&AddCdcAction],
        read_schema: &ReadSchema,
        description: &str,
    ) -> AnyResult<DataFrame> {
        let provider: Arc<dyn TableProvider> = if location_is_unlistable(table) {
            // An empty bitmap reads every row: a change data file never carries
            // a deletion vector, and the protocol gives it no field to carry one
            // in.
            self.file_provider(
                table,
                group
                    .iter()
                    .map(|file| (file.path.as_str(), RoaringTreemap::new())),
                ReadMode::NotInBitmap,
                read_schema.clone(),
            )
            .await?
        } else {
            let urls = group
                .iter()
                .map(|file| file_listing_url(table, &file.path))
                .collect::<AnyResult<Vec<_>>>()?;
            Arc::new(
                self.create_parquet_table(urls, read_schema.clone(), description)
                    .await?,
            )
        };

        self.datafusion.read_table(provider).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error reading change data files: {e}")
        })
    }

    /// Arrow schema for reading a change data file: the columns the connector
    /// needs, plus the [`CHANGE_TYPE_COLUMN`] that only these files carry.
    ///
    /// A file read through a [`StreamingTable`](datafusion::catalog::streaming::StreamingTable)
    /// rather than a listing has no projection pushdown, so this schema is the
    /// only bound on what it decodes.
    fn change_data_read_schema(&self) -> AnyResult<ReadSchema> {
        let table_schema = self.physical_read_schema(|name| self.needs_column(name))?;
        let mut fields: Vec<FieldRef> = table_schema.schema().fields().to_vec();
        fields.push(Arc::new(ArrowField::new(
            CHANGE_TYPE_COLUMN,
            ArrowDataType::Utf8,
            true,
        )));
        Ok(ReadSchema::new(
            &ArrowSchema::new(fields).with_metadata(table_schema.schema().metadata().clone()),
        ))
    }

    /// Warn when a commit turns `delta.enableChangeDataFeed` off.
    ///
    /// Later commits then record no change data files and are read from their
    /// `add` and `remove` actions, which stays correct but costs what `follow`
    /// costs: whole rewritten files rather than the rows that changed.
    ///
    /// A `metaData` action carries the whole configuration, so the property is
    /// off both when it reads `false` and when it is absent, which is what
    /// `ALTER TABLE ... UNSET TBLPROPERTIES` leaves behind. Only a commit that
    /// changes the state warns, so a table that never recorded a change feed is
    /// silent and one that turns the property back on can warn again.
    fn warn_if_change_data_feed_disabled(&self, version: i64, actions: &[Action]) {
        let Some(enabled) = change_data_feed_state(actions) else {
            return;
        };

        if !self
            .change_data_feed_enabled
            .swap(enabled, Ordering::Relaxed)
            || enabled
        {
            return;
        }
        warn!(
            "delta_table {}: table version {version} turned the table property \
             '{ENABLE_CHANGE_DATA_FEED}' off; this and later commits record no change data \
             and are read from the files they add and remove, which reads more data than the \
             change feed would",
            &self.endpoint_name
        );
    }

    /// Process a DeltaLake transaction in CDC mode:
    ///
    /// * Subtract rows in Remove actions from rows in Add actions, so that
    ///   file rewrites that change no logical data (no-op UPDATE, MERGE,
    ///   etc.) don't re-emit unchanged rows as duplicate inserts.
    /// * Order the surviving rows by `cdc_order_by`, compute the polarity of
    ///   each row using `cdc_delete_filter` and insert the row with
    ///   appropriate polarity.
    async fn process_cdc_transaction(
        &self,
        actions: &[Action],
        version: i64,
        table: &DeltaTable,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        // CDC reads the table as an append-only log: added rows are events,
        // deletions are ignored.
        //
        // Delta files are immutable and addressed by path, so an Add and a Remove
        // on the same path are the same bytes with a different deletion vector:
        // a delete (with DVs, `DELETE` rewrites only the DV, not the file) or a
        // restore — never new rows. Since CDC ignores deletes, we skip both
        // without reading the file. We match on path alone; the DVs don't matter
        // because we never act on the delete they describe.
        //
        // Unmatched actions feed the `EXCEPT ALL` in `build_cdc_dataframe`, each
        // side masked by its DV so soft-deleted rows are neither emitted nor
        // used to cancel live rows.
        let adds: Vec<&AddAction> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Add(x) if x.data_change => Some(x),
                _ => None,
            })
            .collect();
        // `BTreeMap` keeps log and processing order deterministic.
        let mut removes_by_path: BTreeMap<&str, &RemoveAction> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Remove(x) if x.data_change => Some((x.path.as_str(), x)),
                _ => None,
            })
            .collect();

        // No Adds means no new rows to ingest (e.g. OPTIMIZE with
        // `data_change=false` on every action), so there is nothing to do.
        if adds.is_empty() {
            return Ok(());
        }

        let description = format!(
            "CDC transaction with {} adds {} and {} removes {}",
            adds.len(),
            describe_paths(adds.iter().map(|a| a.path.as_str())),
            removes_by_path.len(),
            describe_paths(removes_by_path.keys().copied()),
        );

        // How big this read is, from the log rather than from the files: an
        // `Add` carries its compressed size and its row count. A `Remove`
        // carries no row count, so the added files decide the bytes-per-row
        // ratio; both sides of the transaction come from the same table, so
        // that is the same ratio either way.
        // Every add counts as a file the scan will open, and one whose row
        // count the writer omitted still contributes its bytes, which skews the
        // ratio towards smaller batches rather than larger.
        let mut read_size = ReadSize::default();
        for add in &adds {
            read_size.add(add.size.max(0) as u64, add_records(add));
        }

        // Drop add/remove pairs on the same path (metadata-only rewrites).
        // This loop must run before the removes side is built below: it
        // drains `removes_by_path` of every matched path, leaving only the
        // unpaired removes there.
        let mut add_files: Vec<CdcFile<'_>> = Vec::new();
        for add in &adds {
            if removes_by_path.remove(add.path.as_str()).is_some() {
                continue;
            }
            add_files.push(CdcFile {
                path: add.path.as_str(),
                partition_values: Some(&add.partition_values),
                deletion_vector: add.deletion_vector.as_ref(),
            });
        }

        let Some(adds_df) = self
            .files_dataframe(table, &add_files, &description)
            .await?
        else {
            // Every add paired with a remove (a pure soft-delete commit):
            // no new rows, nothing to emit.
            return Ok(());
        };

        // The removes left unpaired by the loop above feed the `EXCEPT ALL`;
        // `files_dataframe` masks any with an active DV so only live rows
        // subtract.
        let remove_files: Vec<CdcFile<'_>> = removes_by_path
            .values()
            .map(|remove| CdcFile {
                path: remove.path.as_str(),
                partition_values: remove.partition_values.as_ref(),
                deletion_vector: remove.deletion_vector.as_ref(),
            })
            .collect();
        let removes_df = self
            .files_dataframe(table, &remove_files, &description)
            .await?;

        // The `cdc_order_by` expression is mandatory in CDC mode (enforced
        // by `validate_cdc_config`), so the unwrap is safe.
        let order_by = self.config.cdc_order_by.as_ref().unwrap();
        let df = build_cdc_dataframe(
            adds_df,
            removes_df,
            self.config.filter.as_deref(),
            order_by,
            &description,
        )?;

        // Compile against this transaction's frame: a schema change between
        // commits moves the columns the expression binds by index.  The
        // expression is mandatory in `cdc` mode (`validate_cdc_config`), so it
        // always compiles to `Some`.
        let delete_filter = self.compile_delete_filter(df.schema())?.ok_or_else(|| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; 'cdc_delete_filter' is unset in cdc mode")
        })?;

        let _record_count = self
            .execute_df(
                df,
                Polarity::DeleteFilter(delete_filter),
                &description,
                input_stream,
                receiver,
                start_transaction,
                self.config.max_retries(),
                Some(version),
                Some(read_size),
            )
            .await?;

        Ok(())
    }

    /// The table handle whose snapshot defines the current schema (see the
    /// [`schema_table`](Self#structfield.schema_table) field). Set before any
    /// data is read.
    fn schema_snapshot(&self) -> Arc<DeltaTable> {
        Arc::clone(
            self.schema_table
                .lock()
                .unwrap()
                .as_ref()
                .expect("schema table must be set before reading the table schema"),
        )
    }

    /// Reload the table at `version` and adopt it as the schema source, unless
    /// the current schema is already at `version`. Mirrors
    /// [`open_table`](Self::open_table)'s storage configuration without its
    /// resume/version-selection logic.
    async fn pin_schema_to_version(&self, version: u64) -> AnyResult<()> {
        if self.schema_snapshot().version() == Some(version) {
            return Ok(());
        }
        let source = self.table_source().await?;
        let table = self
            .retry(
                &format!("error loading Delta table schema at version {version}"),
                Some("delta-schema-load"),
                || async {
                    // DeltaTableBuilder isn't Clone, so build it anew on each retry.
                    self.table_builder(&source)?
                        .with_version(version)
                        .load()
                        .await
                        .map_err(|e| anyhow!("{e}"))
                },
            )
            .await?;
        *self.schema_table.lock().unwrap() = Some(Arc::new(table));
        Ok(())
    }

    /// Advance the schema source when a commit carries a schema change.
    ///
    /// A commit that changes the schema writes a `metaData` action holding the
    /// schema effective from that commit on. We reload the table at that version
    /// and adopt it, so this commit's data, and every later commit's, is read
    /// against the schema that was active when it was written. Commits without a
    /// `metaData` action leave the current schema in place. Moves forward only:
    /// the guard skips a version we already hold (the opened or resumed snapshot
    /// may already reflect it), since the schema never moves backward.
    async fn advance_schema(&self, new_version: i64, actions: &[Action]) -> AnyResult<()> {
        let changes_schema = actions.iter().any(|a| matches!(a, Action::Metadata(_)));
        let current_version = self.schema_snapshot().version();
        if !changes_schema || current_version.is_some_and(|v| new_version <= v as i64) {
            return Ok(());
        }
        self.pin_schema_to_version(new_version as u64).await
    }

    /// Returns the adapter that resolves a listing's columns by field id, for a
    /// `mode = 'id'` table whose files may name their columns logically, or
    /// `None` to leave the listing DataFusion's own matching by name.
    fn field_id_adapter_factory(&self) -> AnyResult<Option<FieldIdAdapterFactory>> {
        if self.column_mapping_mode()? != Some(ColumnMappingMode::Id) {
            return Ok(None);
        }
        Ok(Some(FieldIdAdapterFactory::new(&self.column_mapping()?)))
    }

    /// Returns the table's `delta.columnMapping.mode`, or `None` when the table
    /// declares none.
    fn column_mapping_mode(&self) -> AnyResult<Option<ColumnMappingMode>> {
        Ok(self
            .schema_snapshot()
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?
            .snapshot()
            .table_properties()
            .column_mapping_mode)
    }

    /// Logical-to-physical column-name pairs under Delta column mapping.
    ///
    /// With `delta.columnMapping.mode = 'name'` or `'id'` each column lives on
    /// disk under an opaque physical name (`col-<uuid>`, from the field's
    /// `physicalName` metadata) while the SQL schema and connector expressions
    /// use logical names. Returns one pair per renamed field; empty when mapping
    /// is off, so callers skip remapping.
    fn column_mapping(&self) -> AnyResult<Vec<(String, String)>> {
        let schema_table = self.schema_snapshot();
        let state = schema_table
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?;
        Ok(state
            .schema()
            .fields()
            .filter_map(|field| {
                match field.get_config_value(&ColumnMetadataKey::ColumnMappingPhysicalName) {
                    Some(MetadataValue::String(physical)) if physical != field.name() => {
                        Some((field.name().to_string(), physical.clone()))
                    }
                    _ => None,
                }
            })
            .collect())
    }

    /// Names of the table's partition columns.
    ///
    /// Delta keeps a partition column's value in the log action, never in the
    /// data file, so the reader must add it back (see
    /// [`add_partition_columns`](Self::add_partition_columns)).
    fn partition_columns(&self) -> AnyResult<Vec<String>> {
        Ok(self
            .schema_snapshot()
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?
            .metadata()
            .partition_columns()
            .to_vec())
    }

    /// The key the Delta log uses for each partition column: its physical name
    /// under column mapping, its logical name otherwise.
    fn partition_value_keys(&self) -> AnyResult<Vec<String>> {
        let partition_columns = self.partition_columns()?;
        Ok(self
            .logical_schema()?
            .fields()
            .iter()
            .filter(|field| partition_columns.contains(field.name()))
            .map(|field| physical_name(field))
            .collect())
    }

    /// Reproject `df` in table column order, supplying each partition column as
    /// a constant from the file's log action. Every read side lays its columns
    /// out the same way, so `UNION ALL` and `EXCEPT ALL` line up.
    ///
    /// `extra_columns` names columns to carry through that the table schema does
    /// not declare, appended after the table's own. A change data file's
    /// `_change_type` is the only one today; without it the reprojection, which
    /// walks the table schema, would drop the column that decides each row's
    /// polarity.
    fn add_partition_columns(
        &self,
        df: DataFrame,
        partition_values: Option<&HashMap<String, Option<String>>>,
        extra_columns: &[&str],
        description: &str,
    ) -> AnyResult<DataFrame> {
        let partition_columns = self.partition_columns()?;
        if partition_columns.is_empty() {
            return Ok(df);
        }

        let file_schema = df.schema().clone();
        let logical_schema = self.logical_schema()?;
        let projection = Self::partition_projection(
            &logical_schema,
            &partition_columns,
            partition_values,
            &file_schema,
            extra_columns,
            description,
        )?;

        df.select(projection).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error adding partition columns: {e}")
        })
    }

    /// The projection [`add_partition_columns`](Self::add_partition_columns)
    /// applies: every column the table declares, in schema order, with each
    /// partition column supplied as a literal from `partition_values`, followed
    /// by whichever `extra_columns` the data file's `file_schema` carries.
    ///
    /// Columns are named with `ident`, never `col`: `col` reads its argument as
    /// SQL and lowercases an unquoted identifier, so a table holding an uppercase
    /// column `ORDER_ID` would be projected through a reference to
    /// `order_id`, which matches nothing. `ident` takes the name verbatim, as
    /// does `alias`.
    fn partition_projection(
        logical_schema: &ArrowSchema,
        partition_columns: &[String],
        partition_values: Option<&HashMap<String, Option<String>>>,
        file_schema: &DFSchema,
        extra_columns: &[&str],
        description: &str,
    ) -> AnyResult<Vec<Expr>> {
        let mut projection: Vec<Expr> = Vec::new();
        for field in logical_schema.fields() {
            if partition_columns.contains(field.name()) {
                // The log keys partition values by physical name. The Hive
                // `key=value` directory layout is convention, not protocol, so
                // a missing key is an error rather than a guess from the path.
                let key = physical_name(field);
                let value = partition_values
                    .and_then(|values| values.get(&key))
                    .ok_or_else(|| {
                        anyhow!(
                            "error processing {description}: the Delta log action records no value for partition column '{}' (log key '{key}'); a partition column is not stored in the data file, so 'partitionValues' is the only source.",
                            field.name()
                        )
                    })?;
                // The log stores partition values as strings.
                let literal = match value {
                    Some(value) => lit(value.clone()),
                    None => lit(ScalarValue::Null),
                };
                projection.push(
                    literal
                        .cast_to(field.data_type(), file_schema)
                        .map_err(|e| {
                            anyhow!(
                                "error processing {description}: cannot read partition column '{}' as {}: {e}",
                                field.name(),
                                field.data_type()
                            )
                        })?
                        .alias(field.name()),
                );
            } else if file_schema.has_column_with_unqualified_name(field.name()) {
                projection.push(ident(field.name()));
            }
        }
        for name in extra_columns {
            if file_schema.has_column_with_unqualified_name(name) {
                projection.push(ident(*name));
            }
        }

        Ok(projection)
    }

    /// The Delta table's logical Arrow schema at the version being read.
    fn logical_schema(&self) -> AnyResult<SchemaRef> {
        Ok(self
            .schema_snapshot()
            .snapshot()
            .map_err(|e| anyhow!("error accessing Delta table snapshot: {e}"))?
            .snapshot()
            .arrow_schema())
    }

    /// Arrow schema for reading the raw data files, named as they appear on disk:
    /// the logical schema restricted to columns `keep` accepts (in schema order,
    /// so read sides line up), with each column-mapped field renamed to its
    /// physical (`col-<uuid>`) name so DataFusion matches by name. It recurses
    /// into nested struct, list, and map fields. Logical names are restored afterwards,
    /// at every level, in `project_physical_to_logical`.
    /// With column mapping off this is just the kept logical schema.
    ///
    /// Partition columns are always excluded: Delta never stores them in the data
    /// file.
    ///
    /// The result is a [`ReadSchema`], so string and binary columns are read as
    /// view types and a decoded batch is not capped at 2 GiB per column.
    fn physical_read_schema(&self, keep: impl Fn(&str) -> bool) -> AnyResult<ReadSchema> {
        let logical = self.logical_schema()?;
        let partition_columns = self.partition_columns()?;
        let fields: Vec<FieldRef> = logical
            .fields()
            .iter()
            .filter(|f| keep(f.name()) && !partition_columns.contains(f.name()))
            .map(field_to_physical)
            .collect();
        Ok(ReadSchema::new(
            &ArrowSchema::new(fields).with_metadata(logical.metadata().clone()),
        ))
    }

    /// Renames a DataFrame's physical columns back to their logical names.
    ///
    /// Follow/CDC reads apply [`physical_read_schema`](Self::physical_read_schema),
    /// so a column-mapped DataFrame arrives with physical (`col-<uuid>`) names,
    /// while the rest of the pipeline expects logical names. Unmapped columns
    /// (already logical, or Delta metadata like `__feldera_op`) pass through.
    /// This function is a no-op when column mapping is off.
    ///
    /// Nested field names are restored too, through [`RelabelNestedUdf`], so
    /// that a filter or ordering that follows can name them (#7657).
    ///
    /// Names are taken verbatim, with `ident`, for the reason
    /// [`partition_projection`](Self::partition_projection) gives.
    fn project_physical_to_logical(&self, df: DataFrame) -> AnyResult<DataFrame> {
        let pairs = self.column_mapping()?;
        if pairs.is_empty() {
            return Ok(df);
        }
        let to_logical: HashMap<&str, &str> = pairs
            .iter()
            .map(|(l, p)| (p.as_str(), l.as_str()))
            .collect();
        let nested_map = nested_physical_to_logical(self.logical_schema()?.as_ref());
        let has_nested =
            |f: &ArrowField| relabel_data_type(f.data_type(), &nested_map) != *f.data_type();
        let relabel = ScalarUDF::new_from_impl(RelabelNestedUdf::new(nested_map.clone()));
        let exprs: Vec<Expr> = df
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let logical = to_logical.get(f.name().as_str()).copied();
                if has_nested(f) {
                    relabel
                        .call(vec![ident(f.name())])
                        .alias(logical.unwrap_or(f.name()))
                } else if let Some(logical) = logical {
                    ident(f.name()).alias(logical)
                } else {
                    ident(f.name())
                }
            })
            .collect();
        df.select(exprs)
            .map_err(|e| anyhow!("error remapping column-mapped names: {e}"))
    }

    /// A [`ListingTable`] reading `urls` as `schema` describes them: on-disk
    /// (physical) column names, so the reader matches each file's columns;
    /// `project_physical_to_logical` renames them back afterwards. Change data
    /// files carry one column the table schema does not
    /// ([`Self::change_data_read_schema`]).
    ///
    /// Under `mode = 'id'` a file may name its columns logically instead, which
    /// no name matches, so those columns are resolved by field id
    /// ([`FieldIdAdapterFactory`]).
    async fn create_parquet_table(
        &self,
        urls: Vec<ListingTableUrl>,
        schema: ReadSchema,
        description: &str,
    ) -> AnyResult<CheckedListingTable> {
        let expected = urls.iter().map(|url| url.prefix().clone()).collect();
        // Each URL names one file that the Delta log names, whatever its
        // suffix, so the listing must not filter by extension.  Without this
        // call, it would keep only names that end in the format's extension,
        // "parquet".
        let listing_options =
            ListingOptions::new(Arc::new(delta_parquet_format())).with_file_extension("");

        let mut table_config = ListingTableConfig::new_with_multi_paths(urls)
            .with_listing_options(listing_options)
            .with_schema(Arc::clone(schema.schema()));
        if let Some(factory) = self.field_id_adapter_factory()? {
            table_config = table_config.with_expr_adapter_factory(Arc::new(factory));
        }

        let inner = ListingTable::try_new(table_config).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error creating Parquet table: {e}")
        })?;
        Ok(CheckedListingTable {
            inner,
            expected,
            description: description.to_string(),
        })
    }

    /// Build a streaming [`TableProvider`] over the data file at `path` (the
    /// object-store key relative to the table root, which delta-rs decoded when
    /// it read the log) that reads the
    /// rows `mode` picks out of `bitmap`: the file's live rows when applying a
    /// deletion vector ([`ReadMode::NotInBitmap`]), or a deletion-vector delta
    /// when following a same-path rewrite ([`ReadMode::InBitmap`]). The caller
    /// supplies the decoded bitmap: a deletion vector for the mask, or the
    /// difference of two deletion vectors for the delta.
    ///
    /// `read_schema` names the columns to read, under their physical names, and
    /// doubles as the Parquet projection (see [`filtered_parquet_table`]). It
    /// must match the columns of any file this one unions with, so the providers
    /// line up in one query, which is why the caller supplies it: every read
    /// keeps `needs_column`, and a change data file carries one column the table
    /// schema does not
    /// ([`change_data_read_schema`](Self::change_data_read_schema)).
    async fn file_provider(
        &self,
        table: &DeltaTable,
        files: impl IntoIterator<Item = (&str, RoaringTreemap)>,
        mode: ReadMode,
        read_schema: ReadSchema,
    ) -> AnyResult<Arc<dyn TableProvider>> {
        // delta-rs already decoded the log's URL-encoded path, so each path is
        // the object-store key as written.
        let files = files
            .into_iter()
            .map(|(path, bitmap)| {
                Ok(MaskedFile {
                    path: Path::parse(path).map_err(|e| {
                        anyhow!("invalid file path '{path}' in Delta log action: {e}")
                    })?,
                    bitmap,
                })
            })
            .collect::<AnyResult<Vec<_>>>()?;

        filtered_parquet_table(
            table.log_store().object_store(),
            files,
            read_schema,
            mode,
            self.datafusion.copied_config().target_partitions(),
        )
        .await
    }

    /// Decode a deletion vector into its bitmap of row positions, or the empty
    /// set when there is no active DV. Retries transient object-store failures.
    async fn decode_dv(
        &self,
        table: &DeltaTable,
        dv: Option<&DeletionVectorDescriptor>,
        description: &str,
    ) -> AnyResult<RoaringTreemap> {
        match dv.filter(|d| is_active_dv(d)) {
            None => Ok(RoaringTreemap::new()),
            Some(dv) => {
                // `description` names a data file, which can hold partition values.
                self.retry_with(
                    &format!(
                        "decoding deletion vector for {description} at table version {:?}",
                        table.version(),
                    ),
                    &format!(
                        "decoding a deletion vector at table version {:?}",
                        table.version(),
                    ),
                    None,
                    || read_deletion_vector(dv, table),
                )
                .await
            }
        }
    }

    /// Build the [`DataFrame`] for a set of data files, or `None` when there are
    /// no files: one side (adds or removes) of a CDC transaction, or a
    /// distributed host's part of the snapshot.
    ///
    /// Each file is `(path, deletion_vector)`. A file with an active DV streams
    /// through a [`filtered_parquet_table`] that drops its deleted rows, and so
    /// does every file of an unlistable `uc://` location; the rest are read
    /// together through one [`ListingTable`]. The pieces combine
    /// with `UNION ALL`, each restricted to the same CDC read set (the columns
    /// [`Self::project_cdc_columns`] keeps), so they line up by position for the
    /// `EXCEPT ALL` in `build_cdc_dataframe` and never decode unused columns.
    ///
    /// Plain files are addressed under the table root (see [`file_listing_url`]),
    /// not the synthetic `delta-rs://` URL from `object_store_url()`. The latter
    /// folds the table path into the URL host (slashes become dashes), which
    /// routes DataFusion's object store but is malformed once joined with
    /// `Add.path`. `start_input_endpoint` registers the store under `root_url()`.
    async fn files_dataframe(
        &self,
        table: &DeltaTable,
        files: &[CdcFile<'_>],
        description: &str,
    ) -> AnyResult<Option<DataFrame>> {
        // One schema for both sides, so the `EXCEPT ALL` below compares frames
        // that were read the same way.
        let read_schema = self.physical_read_schema(|name| self.needs_column(name))?;

        // Split by read strategy: a file with an active DV, and every file when
        // the location cannot be listed, goes through the object store; the rest
        // are read through a listing. Both sides group by partition values, so
        // each group's constant partition columns apply to all its files.
        let unlistable = location_is_unlistable(table);
        let mut plain: BTreeMap<PartitionKey, Vec<&CdcFile<'_>>> = BTreeMap::new();
        let mut direct: BTreeMap<PartitionKey, Vec<DirectCdcFile<'_>>> = BTreeMap::new();
        let partition_keys = self.partition_value_keys()?;
        for file in files {
            let dv = file.deletion_vector.filter(|d| is_active_dv(d));
            let key: PartitionKey = partition_keys
                .iter()
                .map(|key| {
                    file.partition_values
                        .and_then(|values| values.get(key))
                        .cloned()
                })
                .collect();
            if unlistable || dv.is_some() {
                direct.entry(key).or_default().push((file, dv));
            } else {
                plain.entry(key).or_default().push(file);
            }
        }

        let mut dfs: Vec<DataFrame> = Vec::new();

        for group in plain.values() {
            let urls = group
                .iter()
                .map(|f| file_listing_url(table, f.path))
                .collect::<AnyResult<Vec<_>>>()?;
            let listing_table = Arc::new(
                self.create_parquet_table(urls, read_schema.clone(), description)
                    .await?,
            );
            let df = self.datafusion.read_table(listing_table).map_err(|e| {
                anyhow!("internal error processing {description}; {REPORT_ERROR}; error reading Parquet files: {e}")
            })?;
            let df = self.project_physical_to_logical(df)?;
            let df = self.add_partition_columns(df, group[0].partition_values, &[], description)?;
            // Drop the columns the connector does not need.
            dfs.push(self.project_cdc_columns(df).map_err(|e| {
                anyhow!("internal error processing {description}; {REPORT_ERROR}; {e}")
            })?);
        }

        // Each direct group reads through one provider rather than one per
        // file, which is what bounds how many of their Parquet readers are open
        // at once: the plan drives every partition it has concurrently, so one
        // provider per file left the count unbounded. A file with no DV gets an
        // empty bitmap, which reads every row.
        for group in direct.values() {
            let mut files = Vec::with_capacity(group.len());
            for (file, dv) in group {
                files.push((file.path, self.decode_dv(table, *dv, description).await?));
            }
            let provider = self
                .file_provider(table, files, ReadMode::NotInBitmap, read_schema.clone())
                .await?;
            let df = self.datafusion.read_table(provider).map_err(|e| {
                anyhow!(
                    "internal error processing {description}; {REPORT_ERROR}; error reading files {}: {e}",
                    describe_paths(group.iter().map(|(file, _)| file.path))
                )
            })?;
            let df = self.project_physical_to_logical(df)?;
            // Every file in the group agrees on its partition values, so the
            // first one speaks for all of them, as on the plain side.
            let df =
                self.add_partition_columns(df, group[0].0.partition_values, &[], description)?;
            dfs.push(self.project_cdc_columns(df).map_err(|e| {
                anyhow!("internal error processing {description}; {REPORT_ERROR}; {e}")
            })?);
        }

        let mut dfs = dfs.into_iter();
        let Some(first) = dfs.next() else {
            return Ok(None);
        };
        // Every piece is already projected to the kept CDC columns.
        let df = dfs.try_fold(first, |acc, df| {
            acc.union(df).map_err(|e| {
                anyhow!("internal error processing {description}; {REPORT_ERROR}; error combining files: {e}")
            })
        })?;
        Ok(Some(df))
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_action(
        &self,
        action: &Action,
        version: i64,
        table: &DeltaTable,
        used_columns: &[&str],
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        match action {
            Action::Add(add) if add.data_change => {
                self.add_with_polarity(
                    &add.path,
                    true,
                    add.deletion_vector.as_ref(),
                    Some(&add.partition_values),
                    version,
                    add_read_size(add),
                    table,
                    used_columns,
                    input_stream,
                    receiver,
                    start_transaction,
                )
                .await
            }
            Action::Remove(remove)
                if remove.data_change && self.config.cdc_delete_filter.is_none() =>
            {
                self.add_with_polarity(
                    &remove.path,
                    false,
                    remove.deletion_vector.as_ref(),
                    remove.partition_values.as_ref(),
                    version,
                    // A `Remove` action carries no row count, so its read is
                    // unmeasured.
                    None,
                    table,
                    used_columns,
                    input_stream,
                    receiver,
                    start_transaction,
                )
                .await
            }
            _ => Ok(()),
        }
    }

    // NOTE: Column projection (follow here, CDC in `process_cdc_transaction`) runs against the
    // schema in `schema_table`, which every read path applies to the Parquet files it opens.
    // While following, that schema is the one active when the commit being read was written (see the
    // field's docs and `advance_schema`). Column-mapped physical names are stable across a rename, so
    // the reader handles each version's files against its own schema: DataFusion's schema adapter
    // null-fills columns absent from a file and ignores ones the schema drops; a type change produces
    // an error at read time when a value cannot be converted to the target type.
    #[allow(clippy::too_many_arguments)]
    async fn add_with_polarity(
        &self,
        path: &str,
        polarity: bool,
        deletion_vector: Option<&DeletionVectorDescriptor>,
        partition_values: Option<&HashMap<String, Option<String>>>,
        version: i64,
        read_size: Option<ReadSize>,
        table: &DeltaTable,
        used_columns: &[&str],
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        let description = format!("file '{path}'");
        let read_schema = self.physical_read_schema(|name| self.needs_column(name))?;

        // A DV file, or any file of an unlistable location, goes through the
        // object store; an empty bitmap reads every row.
        let provider: Arc<dyn TableProvider> =
            if deletion_vector.is_some_and(is_active_dv) || location_is_unlistable(table) {
                let bitmap = self.decode_dv(table, deletion_vector, &description).await?;
                self.file_provider(table, [(path, bitmap)], ReadMode::NotInBitmap, read_schema)
                    .await?
            } else {
                Arc::new(
                    self.create_parquet_table(
                        vec![file_listing_url(table, path)?],
                        read_schema,
                        &description,
                    )
                    .await?,
                )
            };

        self.emit_provider(
            provider,
            polarity,
            used_columns,
            partition_values,
            &description,
            version,
            read_size,
            input_stream,
            receiver,
            start_transaction,
        )
        .await
    }

    /// Ingest one follow-mode `Add`/`Remove` action with `polarity` (`true`
    /// inserts, `false` deletes), reading only the rows that changed when the
    /// action is one side of a same-path deletion-vector rewrite.
    #[allow(clippy::too_many_arguments)]
    async fn process_follow_action(
        &self,
        action: &Action,
        path: &str,
        partition_values: Option<&HashMap<String, Option<String>>>,
        dv_delta: Option<&RoaringTreemap>,
        polarity: bool,
        version: i64,
        read_size: Option<ReadSize>,
        table: &DeltaTable,
        used_columns: &[&str],
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        match dv_delta {
            // One side of a same-path rewrite: read only its delta rows. An
            // empty delta means the rewrite left this side unchanged, so there
            // is nothing to emit.
            Some(positions) if !positions.is_empty() => {
                let description = format!("file '{path}'");
                let provider = self
                    .file_provider(
                        table,
                        [(path, positions.clone())],
                        ReadMode::InBitmap,
                        self.physical_read_schema(|name| self.needs_column(name))?,
                    )
                    .await?;
                self.emit_provider(
                    provider,
                    polarity,
                    used_columns,
                    partition_values,
                    &description,
                    version,
                    read_size,
                    input_stream,
                    receiver,
                    start_transaction,
                )
                .await
            }
            Some(_) => Ok(()),
            // An unpaired action: a whole file enters or leaves the table. Read
            // it whole, applying the action's own deletion vector.
            None => {
                self.process_action(
                    action,
                    version,
                    table,
                    used_columns,
                    input_stream,
                    receiver,
                    start_transaction,
                )
                .await
            }
        }
    }

    /// Apply the connector's optional `filter` to `provider`, project to
    /// `used_columns`, and push the rows to the input stream with `polarity`.
    ///
    /// The filter runs first because it may name Delta columns `used_columns`
    /// does not carry, the ones the SQL table never declares.
    #[allow(clippy::too_many_arguments)]
    async fn emit_provider(
        &self,
        provider: Arc<dyn TableProvider>,
        polarity: bool,
        used_columns: &[&str],
        partition_values: Option<&HashMap<String, Option<String>>>,
        description: &str,
        version: i64,
        read_size: Option<ReadSize>,
        input_stream: &mut dyn ArrowStream,
        receiver: &mut Receiver<PipelineState>,
        start_transaction: Option<Option<String>>,
    ) -> AnyResult<()> {
        let df = self.datafusion.read_table(provider).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error reading Parquet file: {e}")
        })?;
        // Translate column-mapped physical names back to logical before any
        // logical-name projection or filter.
        let df = self.project_physical_to_logical(df)?;
        let df = self.add_partition_columns(df, partition_values, &[], description)?;

        let df = apply_filter(df, self.config.filter.as_deref(), description, None)?;

        let df = df.select_columns(used_columns).map_err(|e| {
            anyhow!("internal error processing {description}; {REPORT_ERROR}; error selecting columns: {e}")
        })?;

        let _record_count = self
            .execute_df(
                df,
                Polarity::Fixed(polarity),
                description,
                input_stream,
                receiver,
                start_transaction,
                self.config.max_retries(),
                Some(version),
                read_size,
            )
            .await?;

        Ok(())
    }
}

/// Block until the state is `Running`.
async fn wait_running(receiver: &mut Receiver<PipelineState>) {
    // An error indicates that the channel was closed.  It's ok to ignore
    // the error as this situation will be handled by the top-level select,
    // which will abort the worker thread.
    let _ = receiver
        .wait_for(|state| state == &PipelineState::Running)
        .await;
}

/// Logs a retry of [`DeltaTableInputEndpointInner::retry_with`]. `message` has the error
/// text, which can quote data, and can name a data file: it goes to `debug` only.
fn log_retry(
    endpoint_name: &str,
    log_description: &str,
    retry_count: u32,
    backoff_delay: Duration,
    message: &str,
) {
    warn!(
        "delta_table {endpoint_name}: {log_description} after {retry_count} attempts; retrying in {backoff_delay:?}. The error text is in the log at the debug level"
    );
    debug!(
        target: feldera_types::constants::USER_DATA_LOG_TARGET,
        "delta_table {endpoint_name}: {}",
        debug_detail(message)
    );
}

#[cfg(test)]
mod log_retry_test {
    use super::log_retry;
    use crate::test::log_capture::Log;
    use std::time::Duration;

    #[test]
    fn a_retry_logs_the_error_text_at_debug_only() {
        let log = Log::default();
        let _guard = log.set_default();
        log_retry(
            "in",
            "decoding a deletion vector at table version 7",
            2,
            Duration::from_secs(1),
            "decoding 'k=record-2136/dv.bin' after 2 attempts: not found",
        );
        let (info, debug) = (log.info_and_above(), log.debug());
        assert!(
            info.contains("decoding a deletion vector at table version 7 after 2 attempts"),
            "{info}"
        );
        assert!(!info.contains("2136"), "{info}");
        assert!(debug.contains("record-2136"), "{debug}");
    }
}

#[cfg(test)]
mod retryable_load_error_tests {
    use super::{catalog_managed_load_hint, is_retryable_delta_load_error};

    /// An empty `_delta_log` listing, as GCS sometimes returns, is retried.
    #[tokio::test]
    async fn empty_log_listing_is_retried() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
        let empty = deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
            .await
            .unwrap_err();

        assert!(is_retryable_delta_load_error(&empty), "{empty:?}");
    }

    /// A catalog-managed table opened without its catalog fails at once and says why.
    #[tokio::test]
    async fn catalog_managed_table_without_its_catalog_is_explained() {
        let dir = tempfile::tempdir().unwrap();
        super::super::merge::test::create_catalog_managed_table(dir.path()).await;
        let error = deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
            .await
            .unwrap_err();

        assert!(!is_retryable_delta_load_error(&error), "{error:?}");
        assert!(
            catalog_managed_load_hint(&error).contains("'catalogManaged'"),
            "{error:?}"
        );

        // The same variant for an unmanaged table must not claim it is catalog-managed.
        let unmanaged = deltalake::DeltaTableError::KernelError(delta_kernel::Error::Kernel(
            delta_kernel::KernelError::MaxCatalogVersion(
                "Max catalog version 3 must not be set for a non-catalog-managed table".into(),
            ),
        ));
        assert_eq!(catalog_managed_load_hint(&unmanaged), "");
    }
}

#[cfg(test)]
mod resume_timestamp_tests {
    use super::raw_resume_timestamp;

    #[test]
    fn raw_resume_timestamp_strips_only_a_sql_literal() {
        for (stored, raw) in [
            ("2024-01-02T03:00:00", "2024-01-02T03:00:00"),
            ("1704067200000", "1704067200000"),
            ("timestamp '2024-01-02T03:00:00'", "2024-01-02T03:00:00"),
            ("date '2024-01-02'", "2024-01-02"),
        ] {
            assert_eq!(raw_resume_timestamp(stored), raw);
        }
    }
}

#[cfg(test)]
mod format_datafusion_error_tests {
    use std::sync::Arc;

    use super::format_datafusion_error;
    use datafusion::{
        common::DataFusionError,
        execution::{
            SessionStateBuilder, memory_pool::GreedyMemoryPool, runtime_env::RuntimeEnvBuilder,
        },
        prelude::SessionContext,
    };

    #[test]
    fn appends_pool_hint_for_resources_exhausted() {
        let inner = DataFusionError::ResourcesExhausted(
            "Failed to allocate additional 64.0 MB ...".to_string(),
        );
        let wrapped = DataFusionError::Context("external sort".to_string(), Box::new(inner));
        let session_context = SessionContext::new();
        let msg = format_datafusion_error(&session_context, "error retrieving batch 0", &wrapped);
        assert!(
            msg.contains("DataFusion memory pool is exhausted"),
            "missing actionable hint; got: {msg}"
        );
        assert!(
            msg.contains("'datafusion_memory'"),
            "missing knob name; got: {msg}"
        );
    }

    #[test]
    fn passes_through_unrelated_errors() {
        let other = DataFusionError::Plan("bad column reference".to_string());
        let session_context = SessionContext::new();
        let msg = format_datafusion_error(&session_context, "error retrieving batch 0", &other);
        assert!(
            !msg.contains("memory pool"),
            "spurious pool hint on non-exhaustion error; got: {msg}"
        );
        assert!(
            msg.contains("bad column reference"),
            "lost the original error text; got: {msg}"
        );
    }

    #[test]
    fn logs_pool_size_correctly() {
        let inner = DataFusionError::ResourcesExhausted(
            "Failed to allocate additional 64.0 MB ...".to_string(),
        );
        let wrapped = DataFusionError::Context("external sort".to_string(), Box::new(inner));
        // restrict to using at most 10MB of memory
        let pool_size = 10 * 1024 * 1024;
        let runtime_env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(GreedyMemoryPool::new(pool_size)))
            .build()
            .unwrap();
        let state = SessionStateBuilder::new()
            .with_runtime_env(runtime_env.into())
            .with_default_features()
            .build();
        let session_context = SessionContext::new_with_state(state);
        let msg = format_datafusion_error(&session_context, "error retrieving batch 0", &wrapped);
        assert!(
            msg.contains("Current datafusion memory pool limit: 10 MB"),
            "missing actionable hint; got: {msg}"
        );
    }
}

#[cfg(test)]
mod change_type_tests {
    use super::*;
    use arrow::array::{Int64Array, LargeStringArray, StringArray, StringViewArray};
    use std::sync::Arc;

    /// Every width of string array a read can produce for `_change_type`.
    const STRING_TYPES: [ArrowDataType; 3] = [
        ArrowDataType::Utf8,
        ArrowDataType::LargeUtf8,
        ArrowDataType::Utf8View,
    ];

    /// A batch of `id` values tagged with `change_types`, shaped like a change
    /// data file: the table's columns followed by `_change_type` stored as
    /// `string_type`.
    fn batch_typed(change_types: Vec<Option<&str>>, string_type: &ArrowDataType) -> RecordBatch {
        let ids: Vec<i64> = (0..change_types.len() as i64).collect();
        let column: ArrayRef = match string_type {
            ArrowDataType::Utf8 => Arc::new(StringArray::from(change_types)),
            ArrowDataType::LargeUtf8 => Arc::new(LargeStringArray::from(change_types)),
            ArrowDataType::Utf8View => Arc::new(StringViewArray::from(change_types)),
            other => panic!("{other:?} is not a string type"),
        };
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new(CHANGE_TYPE_COLUMN, string_type.clone(), true),
            ])),
            vec![Arc::new(Int64Array::from(ids)), column],
        )
        .unwrap()
    }

    fn batch(change_types: Vec<Option<&str>>) -> RecordBatch {
        batch_typed(change_types, &ArrowDataType::Utf8)
    }

    /// The polarity mapping reads `_change_type` at any string width. A read
    /// schema asks for view types, so this column arrives as `Utf8View` and a
    /// reader bound to `Utf8` would reject every change data file.
    #[test]
    fn change_types_read_at_every_string_width() {
        for string_type in STRING_TYPES {
            let (batch, polarities) = take_change_type_polarities(batch_typed(
                vec![Some("insert"), Some("delete")],
                &string_type,
            ))
            .unwrap_or_else(|e| panic!("{string_type:?} column must be readable: {e}"));

            assert_eq!(polarities, vec![true, false], "at {string_type:?}");
            assert_eq!(batch.num_rows(), 2, "at {string_type:?}");
        }
    }

    /// A column that is not a string at all is an error naming its type, so
    /// widening the reader did not lose the type check.
    #[test]
    fn non_string_change_type_column_is_an_error() {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                CHANGE_TYPE_COLUMN,
                ArrowDataType::Int64,
                true,
            )])),
            vec![Arc::new(Int64Array::from(vec![1i64]))],
        )
        .unwrap();

        let error = take_change_type_polarities(batch)
            .expect_err("a non-string change type column must not be ingested")
            .to_string();
        assert!(
            error.contains(CHANGE_TYPE_COLUMN) && error.contains("Int64"),
            "the error must name the column and its type; got: {error}"
        );
    }

    /// Each `_change_type` the protocol defines maps to a polarity: `insert` and
    /// `update_postimage` insert, `delete` and `update_preimage` retract.
    ///
    /// The two images of an update therefore carry opposite polarities, so an
    /// update reaches the circuit as a retraction of the old row and an
    /// insertion of the new one.
    #[test]
    fn change_types_map_to_polarities() {
        let (batch, polarities) = take_change_type_polarities(batch(vec![
            Some("insert"),
            Some("update_postimage"),
            Some("update_preimage"),
            Some("delete"),
        ]))
        .unwrap();

        assert_eq!(polarities, vec![true, true, false, false]);
        // The polarity column is consumed here, not passed to the deserializer.
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["id"]
        );
        assert_eq!(batch.num_rows(), 4);
    }

    /// A `_change_type` the protocol does not define, and a NULL, are each an
    /// error naming the value that was rejected and the column it came from.
    #[test]
    fn unknown_change_type_is_an_error() {
        for (change_type, expected) in [(Some("upsert"), "'upsert'"), (None, "NULL")] {
            let error = take_change_type_polarities(batch(vec![change_type]))
                .expect_err("an unrecognized change type must not be ingested")
                .to_string();
            assert!(
                error.contains(expected) && error.contains(CHANGE_TYPE_COLUMN),
                "the error must name the value and the column; got: {error}"
            );
        }
    }

    /// A batch with no `_change_type` column is an error naming the missing
    /// column.
    #[test]
    fn missing_change_type_column_is_an_error() {
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "id",
                ArrowDataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1i64]))],
        )
        .unwrap();

        let error = take_change_type_polarities(batch)
            .expect_err("a batch without the change type column must not be ingested")
            .to_string();
        assert!(
            error.contains(CHANGE_TYPE_COLUMN),
            "the error must name the missing column; got: {error}"
        );
    }
}

#[cfg(test)]
mod change_type_split_tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// One row per `_change_type` worth telling apart: the protocol's four, a
    /// value outside them, and NULL.
    fn rows() -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new(CHANGE_TYPE_COLUMN, ArrowDataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2, 3, 4, 5, 6])),
                Arc::new(StringArray::from(vec![
                    Some("insert"),
                    Some("delete"),
                    Some("update_preimage"),
                    Some("update_postimage"),
                    Some("upsert"),
                    None,
                ])),
            ],
        )
        .expect("the batch is well formed")
    }

    async fn kept(batch: RecordBatch, predicate: &str) -> Vec<i64> {
        let df = SessionContext::new()
            .read_batch(batch)
            .expect("a batch reads as a frame");
        apply_filter(df, Some(predicate), "change type split", None)
            .expect("the predicate parses")
            .collect()
            .await
            .expect("the frame collects")
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("id is Int64")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    /// The retraction and insertion predicates place every row in exactly one
    /// pass: each of the protocol's four values, a value outside them, and NULL.
    ///
    /// Values the protocol does not define belong to the insertion pass, where
    /// `take_change_type_polarities` rejects them. The insertion predicate names
    /// NULL explicitly, since `NULL NOT IN (..)` is NULL rather than true.
    #[tokio::test]
    async fn the_two_passes_partition_every_row() {
        let retracted = kept(rows(), RETRACTED_CHANGE_TYPES).await;
        let inserted = kept(rows(), INSERTED_CHANGE_TYPES).await;

        assert_eq!(retracted, vec![2, 3], "'delete' and 'update_preimage'");
        assert_eq!(
            inserted,
            vec![1, 4, 5, 6],
            "the rest, including the unknown value and NULL, which \
             `take_change_type_polarities` then rejects"
        );

        let mut both: Vec<i64> = retracted.iter().chain(inserted.iter()).copied().collect();
        both.sort_unstable();
        assert_eq!(
            both,
            (1..=6).collect::<Vec<i64>>(),
            "the passes must cover every row exactly once"
        );
    }
}

#[cfg(test)]
mod reserved_change_type_column_tests {
    use super::*;

    fn schema(names: &[&str]) -> ArrowSchema {
        ArrowSchema::new(
            names
                .iter()
                .map(|name| ArrowField::new(*name, ArrowDataType::Int64, false))
                .collect::<Vec<_>>(),
        )
    }

    /// A table schema that declares no `_change_type` column reports no
    /// collision.
    #[test]
    fn a_table_without_the_reserved_column_is_accepted() {
        assert_eq!(reserved_change_type_column(&schema(&["id", "value"])), None);
    }

    /// A column named `_change_type` in any casing is reported as the collision,
    /// under the spelling the table itself uses.
    ///
    /// Delta schemas carry no case-sensitivity information, so the name is
    /// matched ignoring case.
    #[test]
    fn the_reserved_column_is_found_whatever_its_case() {
        for name in [CHANGE_TYPE_COLUMN, "_Change_Type", "_CHANGE_TYPE"] {
            assert_eq!(
                reserved_change_type_column(&schema(&["id", name])),
                Some(name),
                "a column named {name} collides with the change feed"
            );
        }
    }
}

#[cfg(test)]
mod is_skippable_tests {
    use super::DeltaTableInputEndpointInner;
    use feldera_types::program_schema::{ColumnType, Field};

    fn field(unused: bool, nullable: bool, default: Option<&str>) -> Field {
        let mut field = Field::new("c".into(), ColumnType::varchar(nullable)).with_unused(unused);
        field.default = default.map(str::to_string);
        field
    }

    #[test]
    fn skippable_only_when_unused_and_safely_omittable() {
        // A used column is never omittable, whatever its type.
        assert!(!DeltaTableInputEndpointInner::is_unused_and_omittable(
            &field(false, true, None)
        ));
        assert!(!DeltaTableInputEndpointInner::is_unused_and_omittable(
            &field(false, false, Some("0"))
        ));

        // An unused column is omittable only if substituting for it is
        // well-defined: it is nullable, or it carries a default.
        assert!(DeltaTableInputEndpointInner::is_unused_and_omittable(
            &field(true, true, None)
        ));
        assert!(DeltaTableInputEndpointInner::is_unused_and_omittable(
            &field(true, false, Some("0"))
        ));
        assert!(!DeltaTableInputEndpointInner::is_unused_and_omittable(
            &field(true, false, None)
        ));
    }
}

#[cfg(test)]
mod partition_projection_tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    /// The partition value the log action records for the file under test.
    const PARTITION_VALUE: &str = "EAST";

    /// Project one data file holding `data_column` from a table partitioned by
    /// `partition_column`, the way a follow-mode read does.
    ///
    /// Delta keeps a partition column in the log action alone, so the file holds
    /// every other column and the projection puts the partition value back.
    async fn project(data_column: &str, partition_column: &str) -> DataFrame {
        let table_schema = ArrowSchema::new(vec![
            ArrowField::new(data_column, ArrowDataType::Int64, false),
            ArrowField::new(partition_column, ArrowDataType::Utf8, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                data_column,
                ArrowDataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![1i64, 2]))],
        )
        .expect("the batch is well formed");

        let df = SessionContext::new()
            .read_batch(batch)
            .expect("a batch reads as a frame");
        let file_schema = df.schema().clone();
        let partition_values = HashMap::from([(
            partition_column.to_string(),
            Some(PARTITION_VALUE.to_string()),
        )]);
        let projection = DeltaTableInputEndpointInner::partition_projection(
            &table_schema,
            &[partition_column.to_string()],
            Some(&partition_values),
            &file_schema,
            &[],
            "a data file",
        )
        .expect("the projection is built");

        df.select(projection)
            .expect("the projection resolves against the file's columns")
    }

    fn column_names(df: &DataFrame) -> Vec<String> {
        df.schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect()
    }

    async fn partition_column_values(df: DataFrame, column: &str) -> Vec<String> {
        df.collect()
            .await
            .expect("the frame collects")
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name(column)
                    .expect("the partition column is projected")
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("the partition column reads as a string")
                    .iter()
                    .map(|value| value.expect("the log recorded a value").to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Uppercase column names, as a table loaded from a system that folds
    /// identifiers to upper case carries. Read as SQL, an unquoted `ID` names
    /// column `id`, which such a table does not have.
    #[tokio::test]
    async fn an_uppercase_column_keeps_its_case() {
        let df = project("ID", "REGION").await;

        assert_eq!(column_names(&df), vec!["ID", "REGION"]);
        assert_eq!(
            partition_column_values(df, "REGION").await,
            vec![PARTITION_VALUE; 2],
            "every row takes the partition value from the log action"
        );
    }

    /// A column name holding a dot. Read as SQL it splits into a table
    /// qualifier and a column, naming neither.
    #[tokio::test]
    async fn a_dotted_column_name_is_not_a_qualifier() {
        let df = project("src.id", "src.app").await;

        assert_eq!(column_names(&df), vec!["src.id", "src.app"]);
    }
}

#[cfg(test)]
mod change_data_feed_state_tests {
    use super::{ENABLE_CHANGE_DATA_FEED, change_data_feed_state};
    use deltalake::kernel::{Action, DataType, StructField, StructType, new_metadata};

    /// A `metaData` action carrying `configuration`.
    fn metadata(configuration: &[(&str, &str)]) -> Action {
        let schema =
            StructType::try_new(vec![StructField::new("id", DataType::LONG, true)]).unwrap();
        Action::Metadata(
            new_metadata(&schema, Vec::<String>::new(), configuration.iter().copied()).unwrap(),
        )
    }

    /// The property reads as on only when it is present and `true`.
    ///
    /// The absent case is the one that matters: `ALTER TABLE ... UNSET
    /// TBLPROPERTIES` writes a `metaData` whose configuration simply lacks the
    /// key, so reading it as "unchanged" leaves the connector reading every
    /// later commit from its file actions with nothing in the log to say why.
    #[test]
    fn absent_property_reads_as_off() {
        assert_eq!(
            change_data_feed_state(&[metadata(&[(ENABLE_CHANGE_DATA_FEED, "true")])]),
            Some(true)
        );
        assert_eq!(
            change_data_feed_state(&[metadata(&[(ENABLE_CHANGE_DATA_FEED, "false")])]),
            Some(false)
        );
        assert_eq!(change_data_feed_state(&[metadata(&[])]), Some(false));
        assert_eq!(
            change_data_feed_state(&[metadata(&[("delta.appendOnly", "true")])]),
            Some(false),
            "a metaData that sets other properties still drops this one"
        );
    }

    /// Delta writes the property lowercase, but the value is compared without
    /// regard to case, as the table property parser does.
    #[test]
    fn value_case_is_ignored() {
        assert_eq!(
            change_data_feed_state(&[metadata(&[(ENABLE_CHANGE_DATA_FEED, "TRUE")])]),
            Some(true)
        );
    }

    /// A commit with no `metaData` says nothing about the property, so the
    /// connector keeps what it knows rather than reading absence as off.
    #[test]
    fn commit_without_metadata_is_silent() {
        assert_eq!(change_data_feed_state(&[]), None);
    }

    /// The last `metaData` wins, since it is the state the commit leaves.
    #[test]
    fn last_metadata_wins() {
        assert_eq!(
            change_data_feed_state(&[
                metadata(&[(ENABLE_CHANGE_DATA_FEED, "true")]),
                metadata(&[]),
            ]),
            Some(false)
        );
        assert_eq!(
            change_data_feed_state(&[
                metadata(&[]),
                metadata(&[(ENABLE_CHANGE_DATA_FEED, "true")]),
            ]),
            Some(true)
        );
    }
}

#[cfg(test)]
mod read_size_tests {
    use super::*;

    /// 8192 rows is DataFusion's default and the ceiling here: the budget only
    /// shrinks a batch, it never asks for a bigger one than configured.
    const DEFAULT_ROWS: usize = 8192;

    fn rows(bytes: u64, records: u64, partitions: usize) -> Option<usize> {
        let mut size = ReadSize::default();
        size.add(bytes, records);
        size.batch_rows(partitions, DEFAULT_ROWS)
    }

    /// An ordinary table keeps the full batch, so bounding decode memory costs
    /// nothing until the rows are actually wide.
    #[test]
    fn ordinary_rows_keep_the_default_batch() {
        // 200 bytes per row compressed over 10M rows.
        assert_eq!(rows(2_000_000_000, 10_000_000, 32), Some(DEFAULT_ROWS));
        // Even a single reader is capped by the configured batch size.
        assert_eq!(rows(2_000_000_000, 10_000_000, 1), Some(DEFAULT_ROWS));
    }

    /// Wide rows shrink the batch, and the result stays inside the budget.
    #[test]
    fn wide_rows_shrink_the_batch() {
        const PARTITIONS: usize = 32;
        // 64 KiB per row compressed over 1000 rows.
        let bytes = 64 * 1024 * 1000;
        let per_row = 64 * 1024 * COMPRESSED_EXPANSION;

        // Spread over enough files to use every partition, so all of them
        // decode at once and the budget covers the sum.
        let rows = rows(bytes, 1000, PARTITIONS).expect("a sized read picks a batch");
        assert!(
            (MIN_BATCH_ROWS..DEFAULT_ROWS).contains(&rows),
            "expected a smaller batch inside the floor; got {rows}"
        );
        let held = rows as u64 * per_row * PARTITIONS as u64;
        assert!(
            held <= DECODE_BUDGET_BYTES,
            "{PARTITIONS} readers of {rows} rows hold {held} bytes, over the budget"
        );
    }

    /// More concurrent readers each get a smaller batch, since the budget covers
    /// the scan and not one reader.
    #[test]
    fn concurrency_divides_the_budget() {
        let bytes = 16 * 1024 * 1000;
        let few = rows(bytes, 1000, 4).unwrap();
        let many = rows(bytes, 1000, 64).unwrap();
        assert!(
            many < few,
            "64 readers must take smaller batches than 4; got {many} against {few}"
        );
    }

    /// Rows wide enough to make even the floor exceed the budget still get the
    /// floor: shrinking without limit costs more than it saves.
    #[test]
    fn the_floor_holds() {
        // 8 MiB per row.
        assert_eq!(rows(8 * 1024 * 1024, 1, 32), Some(MIN_BATCH_ROWS));
    }

    /// A configured batch size below the floor is honored rather than raised to
    /// it, and above all does not panic: `clamp` requires `min <= max`, so a
    /// floor above the configured size used to abort the connector task on the
    /// first sized read. A plain `"batch_size": 32` reaches this.
    #[test]
    fn a_batch_size_below_the_floor_is_honored() {
        for configured in [1, 32, MIN_BATCH_ROWS - 1] {
            let mut size = ReadSize::default();
            size.add(2_000_000_000, 10_000_000);
            assert_eq!(
                size.batch_rows(32, configured),
                Some(configured),
                "a configured {configured}-row batch must survive the budget"
            );
        }
    }

    /// A read the log did not measure falls back to the configured batch size
    /// rather than guessing. A writer that omits `stats` leaves `numRecords`
    /// absent, which is the common way this happens.
    #[test]
    fn an_unmeasured_read_picks_nothing() {
        assert_eq!(rows(0, 0, 32), None);
        assert_eq!(rows(1_000_000, 0, 32), None, "bytes without a row count");
        assert_eq!(rows(0, 1_000, 32), None, "rows without a byte count");
    }

    /// One `Add` action measures the file it adds, which is what makes a follow
    /// read sized: before this, follow mode passed nothing and every read fell
    /// back to the configured batch size.
    #[test]
    fn an_add_action_measures_its_file() {
        let add = AddAction {
            path: "part-00000.parquet".to_string(),
            size: 4_000_000,
            stats: Some(r#"{"numRecords":1000}"#.to_string()),
            ..Default::default()
        };
        assert_eq!(
            add_read_size(&add),
            Some(ReadSize {
                bytes: 4_000_000,
                records: 1000
            })
        );
    }

    /// A writer that omits `numRecords` leaves no ratio, so the read stays
    /// unmeasured rather than being sized from a guess.
    #[test]
    fn an_add_without_statistics_is_unmeasured() {
        let add = AddAction {
            path: "part-00000.parquet".to_string(),
            size: 4_000_000,
            stats: None,
            ..Default::default()
        };
        assert_eq!(add_read_size(&add), None);

        let malformed = AddAction {
            stats: Some("not json".to_string()),
            ..add.clone()
        };
        assert_eq!(add_read_size(&malformed), None);
    }

    /// Summing the log's files is what produces the ratio.
    #[test]
    fn sizes_accumulate() {
        let mut size = ReadSize::default();
        size.add(100, 10);
        size.add(200, 20);
        assert_eq!(
            size,
            ReadSize {
                bytes: 300,
                records: 30
            }
        );
    }
}

#[cfg(test)]
mod version_suffix_tests {
    use super::*;

    /// A version-scoped read names the commit it is reading. The follow loop
    /// never reloads its table handle, so reporting `DeltaTable::version()`
    /// here named the version the connector *started* from on every retry, and
    /// sent whoever read the log to the wrong commit.
    #[test]
    fn a_version_is_named() {
        assert_eq!(version_suffix(Some(107273)), " (table version: 107273)");
    }

    /// The initial snapshot spans many commits, so it names none.
    #[test]
    fn no_version_adds_nothing() {
        assert_eq!(version_suffix(None), "");
    }
}

#[cfg(test)]
mod error_with_sources_tests {
    use super::error_with_sources;
    use std::{error::Error, fmt};

    /// An error whose text is `text`, caused by `source`.
    #[derive(Debug)]
    struct Chained {
        text: &'static str,
        source: Option<Box<Chained>>,
    }

    impl fmt::Display for Chained {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.text)
        }
    }

    impl Error for Chained {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            self.source.as_deref().map(|source| source as _)
        }
    }

    fn chain(texts: &[&'static str]) -> Chained {
        let (text, rest) = texts.split_first().unwrap();
        Chained {
            text,
            source: (!rest.is_empty()).then(|| Box::new(chain(rest))),
        }
    }

    /// A cause that the error's own text leaves out is added, and one that it
    /// already includes is not repeated.
    #[test]
    fn causes_appear_once() {
        let error = chain(&[
            "Object Store error: HTTP error: error sending request",
            "HTTP error: error sending request",
            "error sending request",
            "dns error: no such host",
        ]);
        assert_eq!(
            error_with_sources(&error),
            "Object Store error: HTTP error: error sending request: dns error: no such host"
        );
    }
}

#[cfg(test)]
mod describe_paths_tests {
    use super::*;

    /// Up to `DESCRIBED_PATHS` paths are named in full.
    #[test]
    fn short_lists_are_named_in_full() {
        assert_eq!(describe_paths(Vec::<&str>::new()), "[]");
        assert_eq!(describe_paths(vec!["a", "b"]), r#"["a", "b"]"#);
        assert_eq!(
            describe_paths(vec!["a", "b", "c"]),
            r#"["a", "b", "c"]"#,
            "a list at the limit must not claim a remainder"
        );
    }

    /// Past the limit the description stays a fixed size whatever the commit
    /// touched, and still says how much it left out.
    #[test]
    fn long_lists_are_summarized() {
        assert_eq!(
            describe_paths(vec!["a", "b", "c", "d"]),
            r#"["a", "b", "c"] and 1 more"#
        );
        let many: Vec<String> = (0..100).map(|i| format!("part-{i:05}.parquet")).collect();
        let description = describe_paths(many.iter().map(String::as_str));
        assert!(
            description.ends_with("and 97 more"),
            "expected a remainder count; got: {description}"
        );
        assert!(
            description.len() < 120,
            "the description must stay short; got {} chars",
            description.len()
        );
    }
}

/// How the Parquet reader decides the Arrow type of a string column, which is
/// what bounds a decoded batch: `Utf8` carries 32-bit offsets and so caps one
/// batch at 2 GiB per column, `Utf8View` does not.
#[cfg(test)]
mod read_schema_tests {
    use super::*;
    use arrow::array::{ArrayRef, StringArray};
    use datafusion::prelude::SessionConfig;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::fs::File;
    use std::path::{Path, PathBuf};

    /// Write `values` as a single `Utf8` column named `s` and return the file's path.
    ///
    /// `rows_per_write` batches keep the writer's own buffers small while every
    /// row still lands in one row group, so what the reader decodes in one batch
    /// is decided by the read batch size alone.
    fn write_parquet(dir: &Path, values: &[&str], rows_per_write: usize) -> PathBuf {
        let path = dir.join("part-00000.parquet");
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "s",
            ArrowDataType::Utf8,
            false,
        )]));
        let props = WriterProperties::builder()
            .set_dictionary_enabled(true)
            .set_max_row_group_row_count(Some(values.len().max(1)))
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), Some(props))
                .unwrap();
        for chunk in values.chunks(rows_per_write) {
            let column: ArrayRef = Arc::new(StringArray::from_iter_values(chunk.iter().copied()));
            writer
                .write(&RecordBatch::try_new(schema.clone(), vec![column]).unwrap())
                .unwrap();
        }
        writer.close().unwrap();
        path
    }

    /// Read `path` the way the connector reads a data file: one `ListingTable`
    /// whose schema is supplied rather than inferred (see
    /// [`DeltaTableInputEndpointInner::create_parquet_table`]).
    ///
    /// `force_view_types` sets the session option of the same name, and
    /// `read_schema` is what the listing table declares.
    async fn read_one_batch(
        path: &Path,
        read_schema: SchemaRef,
        force_view_types: bool,
        batch_size: usize,
    ) -> Result<RecordBatch, DataFusionError> {
        let config = SessionConfig::new()
            .set_bool(
                "datafusion.execution.parquet.schema_force_view_types",
                force_view_types,
            )
            .set_usize("datafusion.execution.batch_size", batch_size);
        let ctx = SessionContext::new_with_config(config);

        let url = ListingTableUrl::parse(format!("file://{}", path.display())).unwrap();
        let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension_opt(Some(".parquet"));
        let table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(vec![url])
                .with_listing_options(listing_options)
                .with_schema(read_schema),
        )?;

        let mut stream = ctx.read_table(Arc::new(table))?.execute_stream().await?;
        stream
            .next()
            .await
            .expect("the file holds at least one row")
    }

    fn schema_of(data_type: ArrowDataType) -> SchemaRef {
        Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "s", data_type, false,
        )]))
    }

    /// A filter keeps the batch size it was planned with, whatever the task
    /// context says later. That is why `execute_stream` plans a second time
    /// once it knows the size rather than only setting it on the context.
    ///
    /// `FilterExec` takes the size at planning time and hands it to a
    /// coalescer, so it buffers the scan's smaller batches back up to it. The
    /// scan itself does follow the context, which is the weaker property
    /// `a_file_scan_takes_its_batch_size_from_the_task_context` pins; this test
    /// exists because that one is not enough to conclude anything about a plan.
    /// If DataFusion ever makes the filter read the context too, this fails and
    /// the second planning pass can go.
    #[tokio::test]
    async fn a_filter_keeps_the_batch_size_it_was_planned_with() {
        const ROWS: usize = 20_000;
        const PLANNED: usize = 8192;
        const AFTER: usize = 100;
        let dir = tempfile::tempdir().unwrap();
        let values: Vec<String> = (0..ROWS).map(|i| format!("row-{i:08}")).collect();
        let path = write_parquet(
            dir.path(),
            &values.iter().map(String::as_str).collect::<Vec<_>>(),
            1000,
        );

        // One partition, so every row passes through one filter and its
        // coalescer has enough input to reach the planned size.
        let config = SessionConfig::new()
            .set_usize("datafusion.execution.batch_size", PLANNED)
            .with_target_partitions(1);
        let ctx = SessionContext::new_with_config(config);
        let url = ListingTableUrl::parse(format!("file://{}", path.display())).unwrap();
        let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension_opt(Some(".parquet"));
        let table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(vec![url])
                .with_listing_options(listing_options)
                .with_schema(schema_of(ArrowDataType::Utf8)),
        )
        .unwrap();
        let df = ctx
            .read_table(Arc::new(table))
            .unwrap()
            .filter(ident("s").not_eq(lit("absent")))
            .unwrap();

        let (mut state, logical) = df.into_parts();
        let plan = state.create_physical_plan(&logical).await.unwrap();
        state.config_mut().options_mut().execution.batch_size =
            ConfigNonZeroUsize::try_new(AFTER).unwrap();

        let mut largest = 0;
        let mut stream = execute_stream(plan, state.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            largest = largest.max(batch.unwrap().num_rows());
        }
        assert_eq!(
            largest, PLANNED,
            "the filter must still be emitting the batch size it was planned with"
        );

        // Planning again with the smaller size is what actually bounds it.
        let plan = state.create_physical_plan(&logical).await.unwrap();
        let mut largest = 0;
        let mut rows = 0;
        let mut stream = execute_stream(plan, state.task_ctx()).unwrap();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            largest = largest.max(batch.num_rows());
            rows += batch.num_rows();
        }
        assert_eq!(
            largest, AFTER,
            "a replanned filter must follow the new size"
        );
        assert_eq!(rows, ROWS, "every row must still come through");
    }

    /// One file can become many scan partitions, which is why the budget reads
    /// the count off the plan instead of assuming one partition per file.
    ///
    /// DataFusion splits a scan's files into byte ranges once the scan reads at
    /// least `repartition_file_min_size` in total. The test lowers that
    /// threshold rather than writing a 10 MB file, and asserts both directions:
    /// above it one file yields several partitions, below it one.
    #[tokio::test]
    async fn a_scan_can_open_more_partitions_than_it_has_files() {
        let dir = tempfile::tempdir().unwrap();
        let values: Vec<String> = (0..20_000).map(|i| format!("row-{i:08}")).collect();
        let path = write_parquet(
            dir.path(),
            &values.iter().map(String::as_str).collect::<Vec<_>>(),
            1000,
        );
        let file_bytes = std::fs::metadata(&path).unwrap().len() as usize;

        // Below the threshold the one file stays one partition; above it, the
        // scan splits the file by byte range and runs several readers.
        for (min_size, expect_split) in [(file_bytes * 2, false), (file_bytes / 4, true)] {
            let config = SessionConfig::new()
                .with_target_partitions(8)
                .set_usize("datafusion.optimizer.repartition_file_min_size", min_size);
            let ctx = SessionContext::new_with_config(config);

            let url = ListingTableUrl::parse(format!("file://{}", path.display())).unwrap();
            let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
                .with_file_extension_opt(Some(".parquet"));
            let table = ListingTable::try_new(
                ListingTableConfig::new_with_multi_paths(vec![url])
                    .with_listing_options(listing_options)
                    .with_schema(schema_of(ArrowDataType::Utf8)),
            )
            .unwrap();

            let (state, plan) = ctx.read_table(Arc::new(table)).unwrap().into_parts();
            let plan = state.create_physical_plan(&plan).await.unwrap();
            let partitions = scan_partitions(&plan);

            if expect_split {
                assert!(
                    partitions > 1,
                    "one file over the threshold must split; got {partitions} partitions"
                );
            } else {
                assert_eq!(
                    partitions, 1,
                    "one file under the threshold must stay one partition"
                );
            }
        }
    }

    /// A NaN survives a listing-table read planned with the connector's session settings.
    ///
    /// parquet-rs leaves NaN out of min/max, so with statistics on DataFusion
    /// reads `[1.5, NaN]` as the constant 1.5.
    #[tokio::test]
    async fn a_nan_survives_a_listing_table_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("part-00000.parquet");
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "f",
            ArrowDataType::Float64,
            false,
        )]));
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), None).unwrap();
        let column: ArrayRef = Arc::new(datafusion::arrow::array::Float64Array::from(vec![
            1.5,
            f64::NAN,
        ]));
        writer
            .write(&RecordBatch::try_new(schema.clone(), vec![column]).unwrap())
            .unwrap();
        writer.close().unwrap();

        let config = super::plan_listing_without_statistics(SessionConfig::new());
        let ctx = SessionContext::new_with_config(config);
        let url = ListingTableUrl::parse(format!("file://{}", path.display())).unwrap();
        let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension_opt(Some(".parquet"));
        let table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(vec![url])
                .with_listing_options(listing_options)
                .with_schema(schema.clone()),
        )
        .unwrap();

        let (state, plan) = ctx.read_table(Arc::new(table)).unwrap().into_parts();
        let plan = state.create_physical_plan(&plan).await.unwrap();
        let mut stream = execute_stream(plan, state.task_ctx()).unwrap();
        let batch = stream.next().await.expect("the file holds rows").unwrap();
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Float64Array>()
            .unwrap();
        assert_eq!(column.value(0), 1.5);
        assert!(
            column.value(1).is_nan(),
            "the NaN read back as {}",
            column.value(1)
        );
    }

    /// The batch size a file scan uses comes from the task context at execution
    /// time, not from the session the plan was built with. `execute_stream`
    /// relies on that: it plans once, sizes the batch from the read, and then
    /// runs the same plan under a context carrying the size it chose. If
    /// DataFusion ever binds the size at planning time instead, the override
    /// becomes silent, so this pins the behavior rather than the API.
    #[tokio::test]
    async fn a_file_scan_takes_its_batch_size_from_the_task_context() {
        let dir = tempfile::tempdir().unwrap();
        let values: Vec<String> = (0..1000).map(|i| format!("row-{i}")).collect();
        let path = write_parquet(
            dir.path(),
            &values.iter().map(String::as_str).collect::<Vec<_>>(),
            1000,
        );

        let planned = SessionConfig::new().set_usize("datafusion.execution.batch_size", 8192);
        let ctx = SessionContext::new_with_config(planned);
        let url = ListingTableUrl::parse(format!("file://{}", path.display())).unwrap();
        let listing_options = ListingOptions::new(Arc::new(ParquetFormat::default()))
            .with_file_extension_opt(Some(".parquet"));
        let table = ListingTable::try_new(
            ListingTableConfig::new_with_multi_paths(vec![url])
                .with_listing_options(listing_options)
                .with_schema(schema_of(ArrowDataType::Utf8)),
        )
        .unwrap();

        let (mut state, plan) = ctx.read_table(Arc::new(table)).unwrap().into_parts();
        let plan = state.create_physical_plan(&plan).await.unwrap();
        state.config_mut().options_mut().execution.batch_size =
            ConfigNonZeroUsize::try_new(100).unwrap();

        let mut stream = execute_stream(plan, state.task_ctx()).unwrap();
        let batch = stream.next().await.expect("the file holds rows").unwrap();
        assert_eq!(
            batch.num_rows(),
            100,
            "the scan must use the task context's batch size, not the plan's"
        );
    }

    /// A `Utf8` read schema caps one batch at 2 GiB for that column: the reader
    /// gives up rather than build an array whose 32-bit offsets would overflow.
    /// `Utf8View` has no such ceiling.
    ///
    /// Ignored because it has to allocate past `i32::MAX` to prove it. Run with
    /// `cargo test -p dbsp_connectors --lib read_schema_lifts -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn read_schema_lifts_the_two_gib_ceiling() {
        let dir = tempfile::tempdir().unwrap();
        // 8192 x 300 KiB = 2.5 GiB decoded, from a 300 KB file: one distinct
        // value, dictionary-encoded, referenced by every row.
        let value = "x".repeat(300 * 1024);
        let values: Vec<&str> = vec![value.as_str(); 8192];
        let path = write_parquet(dir.path(), &values, 128);

        let error = read_one_batch(&path, schema_of(ArrowDataType::Utf8), false, 8192)
            .await
            .expect_err("2.5 GiB does not fit a Utf8 array");
        assert!(
            error
                .to_string()
                .contains("index overflow decoding byte array"),
            "expected the 32-bit offset overflow; got: {error}"
        );

        let batch = read_one_batch(&path, schema_of(ArrowDataType::Utf8View), false, 8192)
            .await
            .expect("a view array has no 2 GiB ceiling");
        assert_eq!(batch.num_rows(), 8192);
        assert_eq!(batch.column(0).data_type(), &ArrowDataType::Utf8View);
    }

    /// A view read schema does not copy a dictionary-encoded value once per row,
    /// it references the dictionary page's buffer. That is what keeps a small
    /// file from decoding into gigabytes, so the saving is the point, not an
    /// incidental optimization.
    ///
    /// Sized to stay small: 1024 rows of one 64 KiB value is 64 MiB inlined.
    #[tokio::test]
    async fn read_schema_does_not_expand_repeated_values() {
        let dir = tempfile::tempdir().unwrap();
        const ROWS: usize = 1024;
        const VALUE_LEN: usize = 64 * 1024;
        let value = "x".repeat(VALUE_LEN);
        let values: Vec<&str> = vec![value.as_str(); ROWS];
        let path = write_parquet(dir.path(), &values, 128);

        let inlined = read_one_batch(&path, schema_of(ArrowDataType::Utf8), false, ROWS)
            .await
            .unwrap();
        let viewed = read_one_batch(&path, schema_of(ArrowDataType::Utf8View), false, ROWS)
            .await
            .unwrap();

        assert_eq!(inlined.num_rows(), ROWS);
        assert_eq!(viewed.num_rows(), ROWS);
        assert_eq!(viewed.column(0).data_type(), &ArrowDataType::Utf8View);

        let inlined_bytes = inlined.column(0).get_array_memory_size();
        let viewed_bytes = viewed.column(0).get_array_memory_size();
        assert!(
            inlined_bytes >= ROWS * VALUE_LEN,
            "Utf8 must inline every repeat; got {inlined_bytes} bytes"
        );
        assert!(
            viewed_bytes < inlined_bytes / 50,
            "Utf8View must reference the dictionary page, not copy it; \
             got {viewed_bytes} bytes against {inlined_bytes} inlined"
        );
    }

    /// Every string and binary type becomes its view counterpart at every depth,
    /// and nothing else changes: the Parquet reader validates a supplied schema
    /// field by field, so a stray difference in name, nullability or any other
    /// type would be rejected outright.
    #[test]
    fn read_schema_rewrites_only_string_and_binary_types() {
        let element = Arc::new(ArrowField::new("item", ArrowDataType::Utf8, true));
        let nested = ArrowDataType::Struct(
            vec![
                Arc::new(ArrowField::new("s", ArrowDataType::LargeUtf8, false)),
                Arc::new(ArrowField::new("b", ArrowDataType::LargeBinary, true)),
                Arc::new(ArrowField::new("n", ArrowDataType::Int64, true)),
                Arc::new(ArrowField::new("l", ArrowDataType::List(element), true)),
            ]
            .into(),
        );
        let schema = ArrowSchema::new(vec![
            ArrowField::new("plain", ArrowDataType::Utf8, false),
            ArrowField::new("bin", ArrowDataType::Binary, true),
            ArrowField::new("num", ArrowDataType::Float64, true),
            ArrowField::new("nested", nested, true),
        ]);

        let viewed = ReadSchema::new(&schema);
        let viewed = viewed.schema();

        assert_eq!(viewed.field(0).data_type(), &ArrowDataType::Utf8View);
        assert!(!viewed.field(0).is_nullable());
        assert_eq!(viewed.field(1).data_type(), &ArrowDataType::BinaryView);
        assert_eq!(viewed.field(2).data_type(), &ArrowDataType::Float64);
        let ArrowDataType::Struct(fields) = viewed.field(3).data_type() else {
            panic!("the nested field must stay a struct");
        };
        assert_eq!(fields[0].data_type(), &ArrowDataType::Utf8View);
        assert_eq!(fields[1].data_type(), &ArrowDataType::BinaryView);
        assert_eq!(fields[2].data_type(), &ArrowDataType::Int64);
        let ArrowDataType::List(item) = fields[3].data_type() else {
            panic!("the list field must stay a list");
        };
        assert_eq!(item.data_type(), &ArrowDataType::Utf8View);
        assert_eq!(item.name(), "item");
        assert!(item.is_nullable());
    }

    /// `schema_force_view_types` cannot reach the connector's reads, whichever
    /// way it is set: DataFusion consults it only when `ParquetFormat` *infers*
    /// a schema, and every Delta read supplies one instead. The type follows the
    /// supplied schema, which is why setting the option was a no-op and
    /// [`DeltaTableInputEndpointInner::physical_read_schema`] is the real lever.
    #[tokio::test]
    async fn force_view_types_does_not_reach_a_supplied_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_parquet(dir.path(), &["a", "bb"], 2);

        for force_view_types in [false, true] {
            let batch = read_one_batch(
                &path,
                schema_of(ArrowDataType::Utf8),
                force_view_types,
                1024,
            )
            .await
            .unwrap();
            assert_eq!(
                batch.column(0).data_type(),
                &ArrowDataType::Utf8,
                "schema_force_view_types={force_view_types} must not change a supplied schema"
            );
        }
    }

    /// Follow and CDC read Spark's INT96 timestamps as the snapshot does since delta-rs
    /// 58b1957d: in microseconds, so 9999-12-31 does not wrap to 1816.
    #[tokio::test]
    async fn int96_past_2262_reads_as_in_the_snapshot() {
        use crate::test::MockInputConsumer;
        use deltalake::kernel::{DataType as KernelDataType, PrimitiveType, StructField};
        use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier};
        use serde_json::json;

        let dir = tempfile::tempdir().unwrap();
        let table = deltalake::operations::create::CreateBuilder::new()
            .with_location(dir.path().to_str().unwrap())
            .with_columns(vec![StructField::new(
                "BIG_DATE",
                KernelDataType::Primitive(PrimitiveType::Timestamp),
                true,
            )])
            .await
            .unwrap();
        // From delta-rs crates/test/tests/data/table_with_edge_timestamps (Spark, INT96).
        std::fs::copy(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/testdata/spark_int96_9999_12_31.parquet"
            ),
            dir.path().join("spark.parquet"),
        )
        .unwrap();

        let endpoint = DeltaTableInputEndpointInner::new(
            "test_endpoint",
            serde_json::from_value(json!({"uri": "/tmp/unused", "mode": "follow"})).unwrap(),
            SessionContext::new(),
            Box::new(MockInputConsumer::new()),
            Relation::new(
                SqlIdentifier::new("t", false),
                vec![Field::new(
                    SqlIdentifier::new("BIG_DATE", true),
                    ColumnType::timestamp(true),
                )],
                false,
                BTreeMap::new(),
            ),
            None,
            None,
            Arc::default(),
        );
        *endpoint.schema_table.lock().unwrap() = Some(Arc::new(table.clone()));
        let file = CdcFile {
            path: "spark.parquet",
            partition_values: None,
            deletion_vector: None,
        };
        let batches = endpoint
            .files_dataframe(&table, &[file], "test")
            .await
            .unwrap()
            .unwrap()
            .collect()
            .await
            .unwrap();

        let big_date = batches[0]
            .column(0)
            .as_primitive::<arrow::datatypes::TimestampMicrosecondType>()
            .value(0);
        let expected = chrono::NaiveDate::from_ymd_opt(9999, 12, 31)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros();
        assert_eq!(big_date, expected);
    }
}

/// Which columns a CDC read keeps, with and without `skip_unused_columns`.
#[cfg(test)]
mod cdc_projection_tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::DeltaTableInputEndpointInner;
    use crate::test::MockInputConsumer;
    use arrow::datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use datafusion::datasource::MemTable;
    use deltalake::datafusion::prelude::{DataFrame, SessionContext};
    use feldera_types::program_schema::{
        ColumnType, Field, PropertyValue, Relation, SourcePosition, SqlIdentifier,
    };
    use feldera_types::transport::delta_table::DeltaTableReaderConfig;
    use serde_json::json;

    /// SQL field named `name`. A nullable `unused` field is the only shape
    /// `skip_unused_columns` may skip.
    fn field(name: &str, unused: bool) -> Field {
        Field::new(SqlIdentifier::new(name, false), ColumnType::varchar(true)).with_unused(unused)
    }

    /// SQL table declaring `s` (read), `spare` (declared but unused).
    fn relation(skip_unused_columns: bool) -> Relation {
        let zero = SourcePosition {
            start_line_number: 0,
            start_column: 0,
            end_line_number: 0,
            end_column: 0,
        };
        let mut properties = BTreeMap::new();
        if skip_unused_columns {
            properties.insert(
                "skip_unused_columns".to_string(),
                PropertyValue {
                    value: "true".to_string(),
                    key_position: zero,
                    value_position: zero,
                },
            );
        }
        Relation::new(
            SqlIdentifier::new("test_table", false),
            vec![field("s", false), field("spare", true)],
            false,
            properties,
        )
    }

    /// CDC endpoint whose expressions name three columns the SQL table does not
    /// declare: `region` (`filter`) and the two CDC metadata columns.
    fn endpoint(skip_unused_columns: bool) -> DeltaTableInputEndpointInner {
        endpoint_ordered_by(skip_unused_columns, "__feldera_ts")
    }

    /// As [`endpoint`], with `cdc_order_by` under the caller's control.
    fn endpoint_ordered_by(
        skip_unused_columns: bool,
        cdc_order_by: &str,
    ) -> DeltaTableInputEndpointInner {
        let config: DeltaTableReaderConfig = serde_json::from_value(json!({
            "uri": "/tmp/does-not-exist",
            "mode": "cdc",
            "filter": "region = 'us'",
            "cdc_delete_filter": "__feldera_op = 'd'",
            "cdc_order_by": cdc_order_by,
        }))
        .unwrap();
        DeltaTableInputEndpointInner::new(
            "test_endpoint",
            config,
            SessionContext::new(),
            Box::new(MockInputConsumer::new()),
            relation(skip_unused_columns),
            None,
            None,
            Default::default(),
        )
    }

    /// A TIMESTAMP column stored as an integer stops the connector only when
    /// the connector reads the column.
    #[test]
    fn timestamp_check_skips_unread_columns() {
        let endpoint = |skip_unused_columns: bool| {
            let config: DeltaTableReaderConfig = serde_json::from_value(json!({
                "uri": "/tmp/does-not-exist",
                "mode": "snapshot",
                "skip_unused_columns": skip_unused_columns,
            }))
            .unwrap();
            let fields = vec![
                field("s", false),
                Field::new(SqlIdentifier::new("ts", false), ColumnType::timestamp(true))
                    .with_unused(true),
            ];
            DeltaTableInputEndpointInner::new(
                "test_endpoint",
                config,
                SessionContext::new(),
                Box::new(MockInputConsumer::new()),
                Relation::new(
                    SqlIdentifier::new("test_table", false),
                    fields,
                    false,
                    BTreeMap::new(),
                ),
                None,
                None,
                Default::default(),
            )
        };
        let table_schema = ArrowSchema::new(vec![
            ArrowField::new("s", ArrowDataType::Utf8, true),
            ArrowField::new("ts", ArrowDataType::Int64, true),
        ]);

        let read = endpoint(false).check_used_timestamp_columns(&table_schema);
        assert!(
            read.unwrap_err()
                .starts_with("column ts has SQL type TIMESTAMP")
        );
        endpoint(true)
            .check_used_timestamp_columns(&table_schema)
            .unwrap();
    }

    /// A frame shaped like one CDC read side: the declared columns, the columns
    /// the connector's expressions name, and `junk`, which nothing names.
    async fn cdc_side_frame() -> DataFrame {
        let schema = Arc::new(ArrowSchema::new(
            [
                "s",
                "spare",
                "region",
                "junk",
                "__feldera_op",
                "__feldera_ts",
            ]
            .iter()
            .map(|name| ArrowField::new(*name, ArrowDataType::Utf8, true))
            .collect::<Vec<_>>(),
        ));
        let ctx = SessionContext::new();
        ctx.register_table(
            "cdc_side",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
        )
        .unwrap();
        ctx.table("cdc_side").await.unwrap()
    }

    fn column_names(df: &DataFrame) -> Vec<String> {
        df.schema()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect()
    }

    /// The flag governs declared columns the circuit ignores, so a column the
    /// SQL table never declared is dropped with the flag off too.
    #[tokio::test]
    async fn projection_drops_undeclared_columns() {
        let endpoint = endpoint(false);
        let df = endpoint
            .project_cdc_columns(cdc_side_frame().await)
            .unwrap();
        assert_eq!(
            column_names(&df),
            vec!["s", "spare", "region", "__feldera_op", "__feldera_ts"],
            "'junk' is declared nowhere and named by no expression, so the CDC \
             read must drop it even with 'skip_unused_columns' off"
        );
    }

    /// With the flag on the declared-but-unused column goes too; the columns an
    /// expression names stay, or the expression cannot resolve them.
    #[tokio::test]
    async fn skip_unused_columns_also_drops_declared_unused_columns() {
        let endpoint = endpoint(true);
        let df = endpoint
            .project_cdc_columns(cdc_side_frame().await)
            .unwrap();
        assert_eq!(
            column_names(&df),
            vec!["s", "region", "__feldera_op", "__feldera_ts"],
        );
    }

    /// The flag may not skip a declared column an expression names: `cdc_order_by`
    /// resolves against the projected frame.
    #[tokio::test]
    async fn skip_unused_columns_keeps_a_column_an_expression_names() {
        let endpoint = endpoint_ordered_by(true, "spare");
        let df = endpoint
            .project_cdc_columns(cdc_side_frame().await)
            .unwrap();
        assert_eq!(
            column_names(&df),
            vec!["s", "spare", "region", "__feldera_op"],
            "'spare' is declared and unused, but 'cdc_order_by' names it"
        );
    }

    /// A dropped column leaves the optimized plan, so nothing downstream of the
    /// projection can ask the scan for it. The frame reads a `MemTable`, so this
    /// pins the plan, not Parquet pushdown.
    #[tokio::test]
    async fn dropped_columns_leave_the_optimized_plan() {
        let endpoint = endpoint(false);
        let df = endpoint
            .project_cdc_columns(cdc_side_frame().await)
            .unwrap();
        let plan = format!("{}", df.into_optimized_plan().unwrap().display_indent());
        assert!(
            !plan.contains("junk"),
            "the dropped column must not appear in the plan; plan was:\n{plan}"
        );
    }
}

/// Two containers of one storage account share a DataFusion registry key, so
/// connectors must route their object stores privately.
#[cfg(test)]
mod object_store_routing_tests {
    use super::DeltaTableInputEndpoint;
    use crate::test::MockInputConsumer;
    use deltalake::datafusion::execution::runtime_env::RuntimeEnv;
    use deltalake::logstore::object_store::{ObjectStore, memory::InMemory};
    use feldera_adapterlib::utils::datafusion::{
        create_runtime_env, with_private_object_store_registry,
    };
    use feldera_types::config::{PipelineConfig, RuntimeConfig};
    use feldera_types::transport::delta_table::DeltaTableReaderConfig;
    use serde_json::json;
    use std::sync::Arc;
    use url::Url;

    /// The one account holding every container these tests read.
    const ACCOUNT: &str = "teststorageaccount.dfs.core.windows.net";

    fn pipeline_config() -> PipelineConfig {
        PipelineConfig {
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
        }
    }

    /// The URL a connector registers its store under and resolves reads through.
    fn table_root(container: &str) -> Url {
        Url::parse(&format!(
            "abfss://{container}@{ACCOUNT}/standard/orders/v0/"
        ))
        .unwrap()
    }

    /// A snapshot connector on `container`, wired the way
    /// `create_integrated_input_endpoint` wires one: a private registry over the
    /// pipeline's shared env.
    fn connector(container: &str, shared_env: &Arc<RuntimeEnv>) -> DeltaTableInputEndpoint {
        let config: DeltaTableReaderConfig = serde_json::from_value(json!({
            "uri": table_root(container).to_string(),
            "mode": "snapshot",
        }))
        .unwrap();

        DeltaTableInputEndpoint::new(
            container,
            &config,
            &pipeline_config(),
            with_private_object_store_registry(shared_env).unwrap(),
            Box::new(MockInputConsumer::new()),
            None,
            Default::default(),
        )
    }

    /// Two connectors on two containers, each with its own store registered.
    fn two_container_pipeline() -> Vec<(DeltaTableInputEndpoint, Url, Arc<dyn ObjectStore>)> {
        let shared_env = create_runtime_env(&pipeline_config()).unwrap();

        ["bronze", "silver"]
            .iter()
            .map(|container| {
                let endpoint = connector(container, &shared_env);
                let root = table_root(container);
                let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
                endpoint
                    .datafusion
                    .runtime_env()
                    .register_object_store(&root, store.clone());
                (endpoint, root, store)
            })
            .collect()
    }

    #[test]
    fn a_connector_resolves_its_own_container() {
        for (endpoint, root, own_store) in two_container_pipeline() {
            let resolved = endpoint
                .datafusion
                .runtime_env()
                .object_store_registry
                .get_store(&root)
                .expect("a connector must resolve its own table root");
            assert!(
                Arc::ptr_eq(&resolved, &own_store),
                "connector on '{root}' resolved to another container's store",
            );
        }
    }

    /// Registering per connector is not enough; the registries must differ too.
    #[test]
    fn a_colliding_root_resolves_to_the_connectors_own_store() {
        let pipeline = two_container_pipeline();

        for (endpoint, root, own_store) in &pipeline {
            for (_, sibling_root, _) in &pipeline {
                if sibling_root == root {
                    continue;
                }
                // The sibling root collides on the registry key, so it still
                // resolves; it must resolve to this connector's own store.
                let resolved = endpoint
                    .datafusion
                    .runtime_env()
                    .object_store_registry
                    .get_store(sibling_root)
                    .expect("a sibling root shares this connector's registry key");
                assert!(
                    Arc::ptr_eq(&resolved, own_store),
                    "connector on '{root}' resolved '{sibling_root}' to a sibling's store",
                );
            }
        }
    }

    /// Isolating store routing must not fork the pipeline's memory budget.
    #[test]
    fn connectors_share_the_pipeline_memory_budget() {
        let shared_env = create_runtime_env(&pipeline_config()).unwrap();

        for container in ["bronze", "silver"] {
            let endpoint = connector(container, &shared_env);
            let env = endpoint.datafusion.runtime_env();
            assert!(Arc::ptr_eq(&env.memory_pool, &shared_env.memory_pool));
            assert!(Arc::ptr_eq(&env.disk_manager, &shared_env.disk_manager));
            // The caches are rebuilt rather than cloned, so they are the ones
            // that can silently fork on a datafusion upgrade.
            assert!(Arc::ptr_eq(
                &env.cache_manager.get_file_metadata_cache(),
                &shared_env.cache_manager.get_file_metadata_cache(),
            ));
            assert!(Arc::ptr_eq(
                &env.cache_manager.get_list_files_cache().unwrap(),
                &shared_env.cache_manager.get_list_files_cache().unwrap(),
            ));
        }
    }
}

#[cfg(any(test, feature = "testing"))]
pub mod distributed_snapshot_tests {
    #[cfg(test)]
    use super::CatchupWindow;
    use super::{DeltaResumeInfo, DeltaTableInputEndpointInner, Polarity, QueueEntry};
    #[cfg(test)]
    use super::{SnapshotFiles, validate_distributed};
    use crate::{
        PipelineState,
        integrated::DistributedInput,
        test::{engine_test, relations, run_async},
    };
    #[cfg(test)]
    use arrow::array::Array;
    use arrow::{
        array::{Int64Array, RecordBatch, StringArray},
        datatypes::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema},
    };
    use chrono::Utc;
    use datafusion::datasource::MemTable;
    use deltalake::{
        DeltaTable,
        datafusion::prelude::SessionContext,
        kernel::{Action, DataType, PrimitiveType, Remove, StructField},
        logstore::get_actions,
        operations::create::CreateBuilder,
        protocol::SaveMode,
        table::config::TableProperty,
    };
    use feldera_adapterlib::{
        test::{ConnectorTestEngine, InputOptions, MockInputConsumer},
        transport::InputQueueEntry,
    };
    use feldera_types::{
        coordination::{InputDistribution, InputShard},
        program_schema::{ColumnType, Field, Relation, SqlIdentifier},
        serde_with_context::SqlSerdeConfig,
        transport::delta_table::DeltaTableReaderConfig,
    };
    use serde_json::json;
    use std::{collections::BTreeMap, sync::Arc};
    #[cfg(test)]
    use std::{collections::BTreeSet, time::Duration};
    use tokio::sync::watch::channel;
    #[cfg(test)]
    use tokio::time::timeout;

    /// The table whose input stream the case pushes into, which receives no row.
    pub fn stream_relation() -> Relation {
        relations::basic("delta_input")
    }

    /// Writes a table partitioned by `part`, whose rows have IDs `0..n_rows`
    /// and `part` equal to `p{id % 3}`, in `n_writes` appends, so that the
    /// table has several files.  Returns the table and its URI.
    pub(super) async fn write_table(
        dir: &std::path::Path,
        n_rows: i64,
        n_writes: i64,
    ) -> (DeltaTable, String) {
        let uri = format!("file://{}", dir.display());
        let mut table = CreateBuilder::new()
            .with_location(&uri)
            .with_save_mode(SaveMode::Ignore)
            .with_columns([
                StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                StructField::new("part", DataType::Primitive(PrimitiveType::String), true),
            ])
            .with_partition_columns(["part"])
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("part", ArrowDataType::Utf8, true),
        ]));
        for write in 0..n_writes {
            let ids = (0..n_rows)
                .filter(|id| id % n_writes == write)
                .collect::<Vec<_>>();
            let parts = ids
                .iter()
                .map(|id| format!("p{}", id % 3))
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(parts)),
                ],
            )
            .unwrap();
            table = table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }
        (table, uri)
    }

    #[cfg(test)]
    fn endpoint(uri: &str, shard: InputShard) -> DeltaTableInputEndpointInner {
        endpoint_with(uri, "snapshot", Some(shard), None)
    }

    #[cfg(test)]
    fn endpoint_with(
        uri: &str,
        mode: &str,
        shard: Option<InputShard>,
        choice: Option<serde_json::Value>,
    ) -> DeltaTableInputEndpointInner {
        endpoint_with_config(json!({"uri": uri, "mode": mode}), shard, choice)
    }

    #[cfg(test)]
    fn endpoint_with_config(
        config: serde_json::Value,
        shard: Option<InputShard>,
        choice: Option<serde_json::Value>,
    ) -> DeltaTableInputEndpointInner {
        endpoint_with_consumer(config, shard, choice, MockInputConsumer::new())
    }

    pub(super) fn endpoint_with_consumer(
        config: serde_json::Value,
        shard: Option<InputShard>,
        choice: Option<serde_json::Value>,
        consumer: MockInputConsumer,
    ) -> DeltaTableInputEndpointInner {
        resumed_endpoint(config, shard, choice, consumer, None)
    }

    pub(super) fn resumed_endpoint(
        config: serde_json::Value,
        shard: Option<InputShard>,
        choice: Option<serde_json::Value>,
        consumer: MockInputConsumer,
        resume_info: Option<DeltaResumeInfo>,
    ) -> DeltaTableInputEndpointInner {
        let config: DeltaTableReaderConfig = serde_json::from_value(config).unwrap();
        let relation = Relation::new(
            SqlIdentifier::new("t", false),
            vec![
                Field::new(SqlIdentifier::new("id", false), ColumnType::bigint(false)),
                Field::new(SqlIdentifier::new("part", false), ColumnType::varchar(true)),
            ],
            false,
            BTreeMap::new(),
        );
        DeltaTableInputEndpointInner::new(
            "t.delta",
            config,
            // As the connector plans: see `plan_listing_without_statistics`.
            SessionContext::new_with_config(super::plan_listing_without_statistics(
                Default::default(),
            )),
            Box::new(consumer),
            relation,
            resume_info,
            shard.map(|shard| DistributedInput { shard, choice }),
            Default::default(),
        )
    }

    pub(super) fn shard(host: usize) -> InputShard {
        InputShard::new(host, 3, InputDistribution { home: 1 }).unwrap()
    }

    /// A read that fails leaves the transaction open only if the transaction
    /// must hold all of its input: every transaction of the manual mode, and
    /// the snapshot transaction of a distributed connector.
    #[test]
    fn failed_read_keeps_a_whole_transaction_open() {
        let endpoint = |transaction_mode: &str, shard| {
            endpoint_with_config(
                json!({
                    "uri": "/tmp/t",
                    "mode": "snapshot_and_follow",
                    "transaction_mode": transaction_mode,
                }),
                shard,
                None,
            )
        };
        let label = |label: &str| Some(Some(label.to_string()));
        let commits = |endpoint: &DeltaTableInputEndpointInner| {
            ["snapshot-0", "follow-1"]
                .map(|transaction| endpoint.commits_transaction_on_error(&label(transaction)))
        };

        assert_eq!(commits(&endpoint("manual", None)), [false, false]);
        assert_eq!(commits(&endpoint("manual", Some(shard(0)))), [false, false]);
        assert_eq!(commits(&endpoint("catchup", None)), [true, true]);
        assert_eq!(commits(&endpoint("catchup", Some(shard(0)))), [false, true]);
        assert!(endpoint("always", None).commits_transaction_on_error(&None));
    }

    /// A distributed connector refuses a checkpoint taken between two groups
    /// of snapshot files, and accepts one taken before the snapshot.
    #[test]
    fn share_refuses_chunk_resume() {
        let resumed = |resume_info| {
            resumed_endpoint(
                json!({"uri": "/tmp/t", "mode": "snapshot", "transaction_mode": "none"}),
                Some(shard(0)),
                None,
                MockInputConsumer::new(),
                Some(resume_info),
            )
            .check_share_resume()
        };
        let error = resumed(DeltaResumeInfo::snapshot_chunk(
            3,
            "part-1.parquet".into(),
            None,
        ))
        .unwrap_err();
        assert!(
            error.to_string().contains("distributed connector"),
            "{error}"
        );
        resumed(DeltaResumeInfo::snapshot_pending(3)).unwrap();
    }

    /// Groups apply only without `distributed`, with more than one group, and,
    /// in a transaction, only if a restart resumes the open transaction. A
    /// resume between groups uses groups, even when one group is left, and
    /// reads the rest in one group if a restart cannot resume the transaction.
    /// A resume from a file that is not in the table fails.
    #[test]
    fn snapshot_groups_on_one_host() {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            // More files than DataFusion's default `target_partitions`, which
            // is the least number of files in a group.
            let files = 2 * std::thread::available_parallelism().unwrap().get() as i64;
            let (table, uri) = write_table(dir.path(), files, files).await;
            let groups = async |transaction_mode: &str,
                                resumes_open_transactions: bool,
                                chunk_size: &str,
                                resume_info| {
                let consumer = MockInputConsumer::new();
                consumer.state().resumes_open_transactions = resumes_open_transactions;
                let endpoint = resumed_endpoint(
                    json!({
                        "uri": uri,
                        "mode": "snapshot",
                        "transaction_mode": transaction_mode,
                        "snapshot_chunk_size": chunk_size,
                    }),
                    None,
                    None,
                    consumer,
                    resume_info,
                );
                endpoint
                    .snapshot_groups(&table, "select id from snapshot_chunk")
                    .await
                    .unwrap()
                    .map(|(adds, ranges)| (adds.len(), ranges.len()))
            };

            for (transaction_mode, resumes_open_transactions, expected) in [
                ("none", false, Some(2)),
                ("none", true, Some(2)),
                ("snapshot", false, None),
                ("always", false, None),
                ("catchup", false, None),
                ("snapshot", true, Some(2)),
                ("always", true, Some(2)),
                ("catchup", true, Some(2)),
            ] {
                assert_eq!(
                    groups(transaction_mode, resumes_open_transactions, "1", None)
                        .await
                        .map(|g| g.1),
                    expected,
                    "{transaction_mode}, resumes open transactions: {resumes_open_transactions}"
                );
            }
            assert_eq!(groups("none", false, "1Gi", None).await, None);

            let paths = resumed_endpoint(
                json!({"uri": uri, "mode": "snapshot"}),
                None,
                None,
                MockInputConsumer::new(),
                None,
            )
            .unread_snapshot_files(&table)
            .await
            .unwrap()
            .into_iter()
            .map(|add| add.path)
            .collect::<Vec<_>>();
            let resume = DeltaResumeInfo::snapshot_chunk(
                table.version().unwrap() as i64,
                paths[paths.len() - 2].clone(),
                None,
            );
            assert_eq!(
                groups("none", false, "1Gi", Some(resume)).await,
                Some((1, 1))
            );

            // In a transaction that a restart cannot resume, the files after
            // the cursor are one group.
            let resume = DeltaResumeInfo::snapshot_chunk(
                table.version().unwrap() as i64,
                paths[0].clone(),
                None,
            );
            assert_eq!(
                groups("snapshot", false, "1", Some(resume)).await,
                Some((paths.len() - 1, 1))
            );

            // A resume with no files left reads nothing.
            let resume = DeltaResumeInfo::snapshot_chunk(
                table.version().unwrap() as i64,
                paths[paths.len() - 1].clone(),
                None,
            );
            assert_eq!(
                groups("none", false, "1Gi", Some(resume)).await,
                Some((0, 0))
            );

            // A cursor that names no file of the table fails the read.
            let error = resumed_endpoint(
                json!({"uri": uri, "mode": "snapshot", "transaction_mode": "none"}),
                None,
                None,
                MockInputConsumer::new(),
                Some(DeltaResumeInfo::snapshot_chunk(
                    table.version().unwrap() as i64,
                    format!("{}~", paths[1]),
                    None,
                )),
            )
            .unread_snapshot_files(&table)
            .await
            .unwrap_err();
            assert!(
                error.to_string().contains("does not contain this file"),
                "{error}"
            );

            // A cursor whose file the snapshot filter skips still resumes.
            let skipped = paths
                .iter()
                .position(|path| path.starts_with("part=p1/"))
                .unwrap();
            let unread = resumed_endpoint(
                json!({"uri": uri, "mode": "snapshot", "transaction_mode": "none",
                       "snapshot_filter": "part = 'p2'"}),
                None,
                None,
                MockInputConsumer::new(),
                Some(DeltaResumeInfo::snapshot_chunk(
                    table.version().unwrap() as i64,
                    paths[skipped].clone(),
                    None,
                )),
            )
            .unread_snapshot_files(&table)
            .await
            .unwrap();
            assert!(!unread.is_empty());
            assert!(
                unread
                    .iter()
                    .all(|add| add.path.as_str() > paths[skipped].as_str()
                        && add.path.starts_with("part=p2/"))
            );
        })
    }

    /// A flush stops at the position after each group, also without a
    /// checkpoint request. If a restart resumes open transactions, the groups
    /// of a snapshot read into one transaction, which the end of the snapshot
    /// commits: the transaction is open at each position, the position names
    /// it, and the metric counts one start. Otherwise, a snapshot in a
    /// transaction is one query, with no positions. With no transaction, the
    /// positions name none.
    #[engine_test]
    pub fn snapshot_groups_read_into_one_transaction(engine: &dyn ConnectorTestEngine) {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            // Two groups of at least DataFusion's `target_partitions` files.
            let files = 2 * std::thread::available_parallelism().unwrap().get() as i64;
            let (table, uri) = write_table(dir.path(), files, files).await;
            let table = Arc::new(table);
            // The test checks the transaction, not the rows that the stream parses.
            let relation = stream_relation();
            for (mode, resumes_open_transactions, positions_expected, starts) in [
                ("snapshot", true, vec![(Some("snapshot-0"), true)], 1),
                ("snapshot", false, vec![], 1),
                ("none", false, vec![(None, false)], 0),
            ] {
                let case =
                    format!("{mode}, resumes open transactions: {resumes_open_transactions}");
                let consumer = MockInputConsumer::new();
                consumer.state().resumes_open_transactions = resumes_open_transactions;
                let endpoint = endpoint_with_consumer(
                    json!({"uri": uri, "mode": "snapshot", "transaction_mode": mode,
                           "snapshot_chunk_size": "1"}),
                    None,
                    None,
                    consumer.clone(),
                );
                *endpoint.schema_table.lock().unwrap() = Some(table.clone());
                // The table that a snapshot in one query reads.
                endpoint.register_snapshot_table(&table).await.unwrap();
                let collection = engine
                    .input_collection(&relation, &InputOptions::default())
                    .unwrap();
                let mut input_stream = collection
                    .input_handle()
                    .handle
                    .configure_arrow_deserializer(SqlSerdeConfig::default())
                    .unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                let records = endpoint
                    .read_unordered_snapshot(&table, input_stream.as_mut(), &mut receiver)
                    .await
                    .unwrap();
                assert_eq!(records, files as usize, "{case}");

                // Flush as the controller does without a checkpoint request,
                // and see whether the transaction is still open at each
                // position that a flush reports.
                let mut positions = Vec::new();
                while !endpoint.queue.is_empty() {
                    endpoint.queue(false);
                    let reported = endpoint.last_resume_status.lock().unwrap().clone();
                    if let Some(position) = reported
                        && position.snapshot_last_file.is_some()
                    {
                        let open = consumer.state().transaction_in_progress;
                        positions.push((position.snapshot_transaction, open));
                    }
                }
                let positions_expected = positions_expected
                    .into_iter()
                    .map(|(label, open)| (label.map(String::from), open))
                    .collect::<Vec<_>>();
                assert_eq!(positions, positions_expected, "{case}");
                assert_eq!(
                    endpoint
                        .metrics
                        .snapshot_transaction_starts
                        .load(std::sync::atomic::Ordering::Relaxed),
                    starts,
                    "{case}"
                );
                assert!(!consumer.state().transaction_in_progress, "{case}");
            }
        })
    }

    /// Only the home host follows the log.
    #[test]
    fn home_host_follows() {
        let follows = |mode, shard| endpoint_with("/tmp/t", mode, shard, None).follows();
        assert!(follows("snapshot_and_follow", None));
        assert!(follows("snapshot_and_follow", Some(shard(1))));
        assert!(!follows("snapshot_and_follow", Some(shard(0))));
        assert!(!follows("snapshot_and_follow", Some(shard(2))));
        assert!(!follows("snapshot", Some(shard(1))));
    }

    /// A distributed connector that reads its snapshot in a transaction
    /// requests the transaction once it runs, before it reads, and the
    /// snapshot query reuses its label.  Other connectors request it only when
    /// they read.
    #[tokio::test]
    async fn distributed_snapshot_transaction_starts_early() {
        let endpoint = |transaction_mode, shard| {
            endpoint_with_config(
                json!({"uri": "/tmp/t", "mode": "snapshot", "transaction_mode": transaction_mode}),
                shard,
                None,
            )
        };

        let consumer = MockInputConsumer::new();
        let distributed = endpoint_with_consumer(
            json!({"uri": "/tmp/t", "mode": "snapshot", "transaction_mode": "snapshot"}),
            Some(shard(2)),
            None,
            consumer.clone(),
        );

        // A paused connector does not request the transaction.
        let (sender, mut receiver) = channel(PipelineState::Paused);
        let request = distributed.start_distributed_snapshot_transaction(&mut receiver);
        let mut request = std::pin::pin!(request);
        assert!(
            timeout(Duration::from_millis(100), request.as_mut())
                .await
                .is_err()
        );
        assert_eq!(distributed.queue.len(), 0);

        // Once it runs, it does.
        sender.send_replace(PipelineState::Running);
        request.await;
        assert_eq!(distributed.queue.len(), 1);
        // The request is one that every host makes.
        distributed.queue.flush_with_aux();
        assert!(consumer.state().transaction_on_all_hosts);
        let label = Some(Some("snapshot-0".to_string()));
        assert_eq!(distributed.snapshot_transaction_label(), label);
        // Only the first snapshot query reuses it.
        assert_eq!(
            distributed.snapshot_transaction_label(),
            Some(Some("snapshot-1".to_string()))
        );

        for (transaction_mode, shard) in [("none", Some(shard(2))), ("snapshot", None)] {
            let endpoint = endpoint(transaction_mode, shard);
            let (_sender, mut receiver) = channel(PipelineState::Running);
            endpoint
                .start_distributed_snapshot_transaction(&mut receiver)
                .await;
            assert_eq!(endpoint.queue.len(), 0, "{transaction_mode} {shard:?}");
        }
    }

    /// A host that resumes before it started its share of the snapshot reads
    /// it in the transaction that every host joins, and records that it
    /// started it, also across a flush that the transaction holds back.  A
    /// host that resumes after it started its share reads it in a transaction
    /// of its own, because the other hosts may have finished theirs and will
    /// not join.
    #[tokio::test]
    async fn resumed_share_joins_all_hosts_transaction_only_if_not_started() {
        let config = json!({"uri": "/tmp/t", "mode": "snapshot", "transaction_mode": "snapshot"});
        for started in [false, true] {
            let resume_info = DeltaResumeInfo {
                snapshot_started: started,
                ..DeltaResumeInfo::snapshot_pending(7)
            };
            let consumer = MockInputConsumer::new();
            // A multihost pipeline without an open transaction holds the
            // request back.
            consumer.state().open_transaction = Some(None);
            let endpoint = resumed_endpoint(
                config.clone(),
                Some(shard(2)),
                None,
                consumer.clone(),
                Some(resume_info),
            );
            let (_sender, mut receiver) = channel(PipelineState::Running);
            endpoint
                .start_distributed_snapshot_transaction(&mut receiver)
                .await;
            assert_eq!(endpoint.queue.len(), usize::from(!started), "{started}");
            endpoint.queue(false);
            assert_eq!(endpoint.queue.len(), usize::from(!started), "{started}");
            assert!(
                endpoint
                    .last_checkpointable_status
                    .lock()
                    .unwrap()
                    .snapshot_started
            );
        }
    }

    /// A connector that opens at a position inside a catch-up window continues the window's
    /// transaction at once, up to the window's target and under its label, if the pipeline
    /// resumed that transaction, and a later window takes a label of its own. In a pipeline
    /// that resumed no such transaction, as after a restart from a checkpoint, and in another
    /// transaction mode, the position starts no transaction and names no window any more.
    #[tokio::test]
    async fn a_position_inside_a_catchup_window_continues_the_window() {
        let window = CatchupWindow {
            label: Some("follow-3".to_string()),
            target: 9,
        };
        let resume_info = DeltaResumeInfo {
            catchup: Some(window.clone()),
            ..DeltaResumeInfo::follow_mode(5, false)
        };
        for (mode, resumed, continues) in [
            ("catchup", true, true),
            ("catchup", false, false),
            ("always", true, false),
            ("none", true, false),
        ] {
            let case = format!("{mode}, the pipeline resumed the transaction: {resumed}");
            let config = json!({"uri": "/tmp/t", "mode": "follow", "transaction_mode": mode});
            let consumer = MockInputConsumer::new();
            consumer.state().resumes_transaction = resumed;
            let endpoint = resumed_endpoint(
                config,
                None,
                None,
                consumer.clone(),
                Some(resume_info.clone()),
            );
            assert_eq!(
                consumer.state().transaction_in_progress,
                continues,
                "{case}"
            );
            assert_eq!(endpoint.catchup_target(), continues.then_some(9), "{case}");
            let named = continues.then(|| window.clone());
            assert_eq!(
                endpoint.last_checkpointable_status.lock().unwrap().catchup,
                named,
                "{case}"
            );
            let reported = endpoint.last_resume_status.lock().unwrap().clone();
            assert_eq!(reported.unwrap().catchup, named, "{case}");
            if continues {
                assert_eq!(
                    endpoint.catchup_follow_start_transaction(),
                    Some(Some("follow-3".to_string()))
                );
                endpoint.reset_catchup_follow_state();
                assert_eq!(
                    endpoint.catchup_follow_start_transaction(),
                    Some(Some("follow-4".to_string()))
                );
            }
        }
    }

    /// A connector that opens between two groups of snapshot files, inside the
    /// snapshot's transaction, continues the transaction if the pipeline
    /// resumed it, and a later transaction takes a label of its own.
    /// Otherwise, the position names no transaction any more, and the rest of
    /// the snapshot reads into a new one.
    #[tokio::test]
    async fn a_position_between_snapshot_groups_continues_the_transaction() {
        let label = "snapshot-3".to_string();
        let resume_info =
            DeltaResumeInfo::snapshot_chunk(5, "part-1.parquet".into(), Some(label.clone()));
        for (mode, resumed, continues) in [
            ("snapshot", true, true),
            ("always", true, true),
            ("catchup", true, true),
            ("snapshot", false, false),
            ("none", true, false),
        ] {
            let case = format!("{mode}, the pipeline resumed the transaction: {resumed}");
            let config = json!({"uri": "/tmp/t", "mode": "snapshot", "transaction_mode": mode});
            let consumer = MockInputConsumer::new();
            consumer.state().resumes_transaction = resumed;
            let endpoint = resumed_endpoint(
                config,
                None,
                None,
                consumer.clone(),
                Some(resume_info.clone()),
            );
            assert_eq!(
                consumer.state().transaction_in_progress,
                continues,
                "{case}"
            );
            let named = continues.then(|| label.clone());
            let status = endpoint.last_checkpointable_status.lock().unwrap().clone();
            assert_eq!(status.snapshot_transaction, named, "{case}");
            assert_eq!(status.snapshot_last_file.as_deref(), Some("part-1.parquet"));
            let reported = endpoint.last_resume_status.lock().unwrap().clone();
            assert_eq!(reported.unwrap().snapshot_transaction, named, "{case}");
            // The position that the endpoint queues at the start keeps that.
            endpoint.push_resume_status();
            endpoint.queue(false);
            let status = endpoint.last_checkpointable_status.lock().unwrap().clone();
            assert_eq!(status.snapshot_transaction, named, "{case}");
            if continues {
                assert_eq!(
                    endpoint.snapshot_transaction_label(),
                    Some(Some(label.clone()))
                );
                // A continued transaction is not a new start.
                endpoint.follow_start_transaction(&Some(Some(label.clone())));
                assert_eq!(
                    endpoint
                        .metrics
                        .snapshot_transaction_starts
                        .load(std::sync::atomic::Ordering::Relaxed),
                    0,
                    "{case}"
                );
                assert_eq!(
                    endpoint.snapshot_transaction_label(),
                    Some(Some("snapshot-4".to_string()))
                );
            }
        }
    }

    /// The position after a version inside a catch-up window names the window, and the
    /// position after the version that commits the window, one outside a window, or one in
    /// another transaction mode names none. A position without the window reads as before.
    #[tokio::test]
    async fn a_position_inside_a_catchup_window_names_the_window() {
        for (mode, named) in [("catchup", true), ("always", false)] {
            let config = json!({"uri": "/tmp/t", "mode": "follow", "transaction_mode": mode});
            let endpoint = resumed_endpoint(config, None, None, MockInputConsumer::new(), None);
            let window =
                |version: i64, commit: bool| endpoint.follow_resume_info(version, commit).catchup;
            assert_eq!(window(5, false), None, "{mode}");
            endpoint.begin_catchup_window(9);
            let label = endpoint.catchup_follow_start_transaction();
            let expected = named.then(|| CatchupWindow {
                label: label.clone().flatten(),
                target: 9,
            });
            assert_eq!(window(6, false), expected, "{mode}");
            assert_eq!(endpoint.follow_resume_info(6, false).version, Some(6));
            assert_eq!(window(9, true), None, "{mode}");
            endpoint.reset_catchup_follow_state();
            assert_eq!(window(10, false), None, "{mode}");
        }

        let plain = DeltaResumeInfo::follow_mode(5, false);
        let stored = serde_json::to_value(&plain).unwrap();
        assert!(stored.get("catchup").is_none(), "{stored}");
        assert_eq!(
            serde_json::from_value::<DeltaResumeInfo>(stored).unwrap(),
            plain
        );
    }

    /// A read error in a distributed snapshot keeps the snapshot's
    /// transaction open, so that the retry reads into the same transaction.
    /// Without distribution, the error commits the transaction.
    #[engine_test]
    pub fn distributed_snapshot_error_keeps_transaction_open(engine: &dyn ConnectorTestEngine) {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            let (table, uri) = write_table(dir.path(), 3, 1).await;
            let table = Arc::new(table);

            // Dividing by zero fails while the query runs, after planning.
            let ctx = SessionContext::new();
            let zero = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![ArrowField::new(
                    "id",
                    ArrowDataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![0]))],
            )
            .unwrap();
            ctx.register_table(
                "zero",
                Arc::new(MemTable::try_new(zero.schema(), vec![vec![zero]]).unwrap()),
            )
            .unwrap();

            for (shard, stays_open) in [(Some(shard(2)), true), (None, false)] {
                let consumer = MockInputConsumer::new();
                let endpoint = endpoint_with_consumer(
                    json!({"uri": uri, "mode": "snapshot", "transaction_mode": "snapshot"}),
                    shard,
                    None,
                    consumer.clone(),
                );
                *endpoint.schema_table.lock().unwrap() = Some(table.clone());

                // The snapshot's first records start its transaction.
                let transaction = Some(Some("snapshot-0".to_string()));
                endpoint.queue.push_entry(
                    InputQueueEntry::new_with_aux(Utc::now(), QueueEntry::ResumeInfo(None))
                        .with_start_transaction(transaction.clone()),
                    Vec::new(),
                );
                endpoint.queue.flush_with_aux();
                assert!(consumer.state().transaction_in_progress);

                let dataframe = ctx.sql("select 10 / id as id from zero").await.unwrap();
                // The query fails before it yields a row, so the stream only has to exist.
                let collection = engine
                    .input_collection(&stream_relation(), &InputOptions::default())
                    .unwrap();
                let mut input_stream = collection
                    .input_handle()
                    .handle
                    .configure_arrow_deserializer(SqlSerdeConfig::default())
                    .unwrap();
                let (_sender, mut receiver) = channel(PipelineState::Running);
                assert!(
                    endpoint
                        .execute_df_inner(
                            dataframe,
                            Polarity::Fixed(true),
                            input_stream.as_mut(),
                            &mut receiver,
                            &transaction,
                            None,
                        )
                        .await
                        .is_err()
                );
                endpoint.queue.flush_with_aux();
                assert_eq!(
                    consumer.state().transaction_in_progress,
                    stays_open,
                    "{shard:?}"
                );

                // The retry starts a new transaction only after a commit.
                let dataframe = ctx.sql("select 10 / id as id from zero").await.unwrap();
                endpoint
                    .execute_df_inner(
                        dataframe,
                        Polarity::Fixed(true),
                        input_stream.as_mut(),
                        &mut receiver,
                        &transaction,
                        None,
                    )
                    .await
                    .unwrap_err();
                assert_eq!(
                    endpoint
                        .metrics
                        .snapshot_transaction_starts
                        .load(std::sync::atomic::Ordering::Relaxed),
                    if stays_open { 1 } else { 2 },
                    "{shard:?}"
                );
            }
        })
    }

    /// Returns a Delta Lake table whose `id`s, its timestamp column, are 0 to
    /// 29, in `dir`, and a distributed connector that reads its snapshot in
    /// timestamp order on host 0 of 2, in ranges of 10, with a coordinator.
    async fn synchronized_snapshot_endpoint(
        dir: &tempfile::TempDir,
    ) -> (
        Arc<DeltaTable>,
        Arc<DeltaTableInputEndpointInner>,
        MockInputConsumer,
        Relation,
    ) {
        // A table with the columns of the input stream, whose `id`s are
        // 0 to 29, in one file.
        let uri = format!("file://{}", dir.path().display());
        let table = CreateBuilder::new()
            .with_location(&uri)
            .with_save_mode(SaveMode::Ignore)
            .with_columns([
                StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                StructField::new("b", DataType::Primitive(PrimitiveType::Boolean), false),
                StructField::new("i", DataType::Primitive(PrimitiveType::Long), true),
                StructField::new("s", DataType::Primitive(PrimitiveType::String), false),
            ])
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("b", ArrowDataType::Boolean, false),
            ArrowField::new("i", ArrowDataType::Int64, true),
            ArrowField::new("s", ArrowDataType::Utf8, false),
        ]));
        let ids = (0..30).collect::<Vec<i64>>();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(arrow::array::BooleanArray::from(vec![true; 30])),
                Arc::new(Int64Array::from(ids.clone())),
                Arc::new(StringArray::from(
                    ids.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        let table = Arc::new(
            table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap(),
        );

        // `id` is the timestamp column, so the ranges are 0 to 9, 10 to
        // 19, and 20 to 29.
        let relation = stream_relation();
        let mut columns = relation.fields.clone();
        columns[0] = columns[0].clone().with_lateness("10");
        let endpoint_relation = Relation::new(
            SqlIdentifier::new("t", false),
            columns,
            false,
            BTreeMap::new(),
        );
        let consumer = MockInputConsumer::new();
        consumer.state().coordinated = true;
        // Delta Lake's staged buffers cannot be hashed.
        consumer.state().fault_tolerance = None;
        let config: DeltaTableReaderConfig = serde_json::from_value(
            json!({"uri": uri, "mode": "snapshot", "timestamp_column": "id"}),
        )
        .unwrap();
        let shard = InputShard::new(0, 2, InputDistribution { home: 0 }).unwrap();
        let endpoint = Arc::new(DeltaTableInputEndpointInner::new(
            "t.delta",
            config,
            SessionContext::new(),
            Box::new(consumer.clone()),
            endpoint_relation,
            None,
            Some(DistributedInput {
                shard,
                choice: None,
            }),
            Arc::default(),
        ));
        *endpoint.schema_table.lock().unwrap() = Some(table.clone());
        endpoint.register_snapshot_table(&table).await.unwrap();
        (table, endpoint, consumer, relation)
    }

    /// A distributed connector that reads its snapshot in timestamp order on
    /// several hosts reads its ranges without waiting for the global floor.
    /// It holds each range back until the floor reaches the range's start,
    /// and reports the start of the oldest range that it has not flushed as
    /// its floor.  A range that the floor admits ends on its resume entry, except
    /// the last one, whose resume entry the caller queues.
    #[engine_test]
    pub fn synchronized_ordered_snapshot(engine: &dyn ConnectorTestEngine) {
        use feldera_types::coordination::{InputFloor, OrderKey};

        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            let (table, endpoint, consumer, relation) = synchronized_snapshot_endpoint(&dir).await;
            let collection = engine
                .input_collection(&relation, &InputOptions::default())
                .unwrap();
            let mut input_stream = collection
                .input_handle()
                .handle
                .configure_arrow_deserializer(SqlSerdeConfig::default())
                .unwrap();
            let (_sender, mut receiver) = channel(PipelineState::Running);

            let key = |key| InputFloor::Key(OrderKey::from_i64(key));
            // The queue reports its floor whenever it might change, so leave
            // out repeats.
            let reported = || {
                let mut reported = consumer.state().reported_floors.clone();
                reported.dedup();
                reported
            };
            let held = || consumer.state().held.records;
            // Returns the number of records flushed, and whether the flush
            // ended on a resume entry.
            let flush = || {
                let (amt, _, aux) = endpoint.queue.flush_with_aux();
                let resume = matches!(aux.last(), Some((_, QueueEntry::ResumeInfo(Some(_)))));
                (amt.records, resume)
            };

            // The ranges are 0 to 9, 10 to 19, and 20 to 29.
            let read =
                endpoint.read_ordered_snapshot_inner(&table, input_stream.as_mut(), &mut receiver);
            tokio::time::timeout(std::time::Duration::from_secs(30), read)
                .await
                .expect("the snapshot read should not wait for the floor")
                .unwrap();
            assert_eq!(reported(), [key(0)]);
            assert_eq!(held(), 30);
            assert_eq!(flush(), (0, false));

            // Each range flushes once the floor reaches its start, and the
            // connector's floor moves to the next range once it flushes the
            // range, not before.
            endpoint.queue.set_input_floor(key(0));
            assert_eq!(reported(), [key(0)]);
            assert_eq!(flush(), (10, true));
            assert_eq!(reported(), [key(0), key(10)]);
            endpoint.queue.set_input_floor(key(9));
            assert_eq!(flush(), (0, false));
            endpoint.queue.set_input_floor(key(10));
            assert_eq!(reported(), [key(0), key(10)]);
            assert_eq!(flush(), (10, true));
            assert_eq!(reported(), [key(0), key(10), key(20)]);
            endpoint.queue.set_input_floor(key(20));
            assert_eq!(flush(), (10, false));
            assert_eq!(held(), 0);
        })
    }

    /// A distributed connector rejects the settings that it cannot honor.
    #[test]
    fn distributed_rejects_unsupported_settings() {
        let validate = |config: serde_json::Value| {
            let mut config = config;
            config["uri"] = json!("/tmp/t");
            validate_distributed(&serde_json::from_value(config).unwrap())
        };
        for config in [
            json!({"mode": "snapshot"}),
            json!({"mode": "follow"}),
            // The default `transaction_mode` is `always`.
            json!({"mode": "snapshot_and_follow"}),
            json!({"mode": "snapshot", "transaction_mode": "snapshot"}),
            json!({"mode": "snapshot_and_follow", "transaction_mode": "snapshot"}),
            json!({"mode": "snapshot", "timestamp_column": "ts", "transaction_mode": "none"}),
        ] {
            assert!(validate(config.clone()).is_ok(), "{config}");
        }
        for config in [
            json!({"mode": "snapshot_and_follow", "transaction_mode": "none"}),
            json!({"mode": "cdc"}),
            // The default `transaction_mode`, `always`, is not `none`.
            json!({"mode": "snapshot", "timestamp_column": "ts"}),
            json!({"mode": "snapshot", "timestamp_column": "ts", "transaction_mode": "snapshot"}),
        ] {
            assert!(validate(config.clone()).is_err(), "{config}");
        }
    }

    /// Hosts other than host 0 read the snapshot at host 0's version.
    #[test]
    fn followers_read_the_chosen_version() {
        let chosen =
            |shard, choice| endpoint_with("/tmp/t", "snapshot", shard, choice).chosen_version();
        assert_eq!(chosen(None, None).unwrap(), None);
        assert_eq!(chosen(Some(shard(0)), None).unwrap(), None);
        assert_eq!(chosen(Some(shard(2)), Some(json!(7))).unwrap(), Some(7));
        assert!(chosen(Some(shard(2)), None).is_err());
        assert!(chosen(Some(shard(2)), Some(json!("seven"))).is_err());
    }

    /// Returns the `(id, part)` rows of `shard`'s part of `table`'s snapshot,
    /// sorted.
    #[cfg(test)]
    async fn read_share(
        table: &Arc<DeltaTable>,
        uri: &str,
        shard: InputShard,
    ) -> Vec<(i64, String)> {
        read_share_of(&endpoint(uri, shard), table).await
    }

    /// Returns the `(id, part)` rows of `endpoint`'s part of `table`'s
    /// snapshot, sorted, without the filter.
    #[cfg(test)]
    async fn read_share_of(
        endpoint: &DeltaTableInputEndpointInner,
        table: &Arc<DeltaTable>,
    ) -> Vec<(i64, String)> {
        *endpoint.schema_table.lock().unwrap() = Some(table.clone());
        endpoint.register_snapshot_table(table).await.unwrap();
        let batches = endpoint
            .datafusion
            .sql("select id, part from snapshot")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let parts = arrow::compute::cast(batch.column(1), &ArrowDataType::Utf8).unwrap();
            let parts = parts.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..batch.num_rows() {
                assert!(!parts.is_null(i));
                rows.push((ids.value(i), parts.value(i).to_string()));
            }
        }
        // The files are read in parallel, so the order varies.
        rows.sort();
        rows
    }

    /// The hosts together read every row of the snapshot exactly once, with
    /// its partition value, whether or not every host has files.
    #[tokio::test]
    async fn hosts_divide_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_table(dir.path(), 60, 4).await;
        let table = Arc::new(table);
        let n_files = table.snapshot().unwrap().log_data().num_files();
        assert!(n_files >= 3, "the table should have several files");

        // Three hosts, and more hosts than files, so that some hosts read none.
        for n_hosts in [3, n_files + 2] {
            let mut all = Vec::new();
            for host in 0..n_hosts {
                let shard = InputShard::new(host, n_hosts, InputDistribution { home: 1 }).unwrap();
                all.extend(read_share(&table, &uri, shard).await);
            }
            let ids = all.iter().map(|(id, _part)| *id).collect::<BTreeSet<_>>();
            assert_eq!(all.len(), 60, "{n_hosts} hosts read {} rows", all.len());
            assert_eq!(ids, (0..60).collect::<BTreeSet<_>>());
            for (id, part) in &all {
                assert_eq!(part, &format!("p{}", id % 3));
            }
        }
    }

    /// A host whose share of the snapshot includes a data file that is missing
    /// from storage fails, and names the file.  The other hosts read their
    /// shares.
    #[tokio::test]
    async fn host_fails_if_a_data_file_is_missing() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_table(dir.path(), 60, 4).await;
        let table = Arc::new(table);
        let path = table
            .snapshot()
            .unwrap()
            .log_data()
            .iter()
            .next()
            .unwrap()
            .path()
            .to_string();
        std::fs::remove_file(dir.path().join(&path)).unwrap();

        let mut errors = Vec::new();
        for host in 0..3 {
            let endpoint = endpoint(&uri, shard(host));
            *endpoint.schema_table.lock().unwrap() = Some(table.clone());
            endpoint.register_snapshot_table(&table).await.unwrap();
            let read = async {
                endpoint
                    .datafusion
                    .sql("select id from snapshot")
                    .await?
                    .collect()
                    .await
            };
            if let Err(error) = read.await {
                errors.push(error.to_string());
            }
        }
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains(&path), "{errors:?} should name '{path}'");
    }

    /// Following a commit that adds a data file that is missing from storage
    /// fails, and names the file.
    #[engine_test]
    pub fn follow_fails_if_a_data_file_is_missing(engine: &dyn ConnectorTestEngine) {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            let (table, uri) = write_table(dir.path(), 6, 2).await;
            let version = table.version().unwrap();
            let commit = table
                .log_store()
                .read_commit_entry(version)
                .await
                .unwrap()
                .unwrap();
            let actions = get_actions(version, &commit).unwrap();
            let path = actions
                .iter()
                .find_map(|action| match action {
                    Action::Add(add) => Some(add.path.clone()),
                    _ => None,
                })
                .unwrap();
            std::fs::remove_file(dir.path().join(&path)).unwrap();

            // Without a limit, the connector retries the read until the file
            // appears.
            let endpoint = endpoint_with_consumer(
                json!({"uri": uri, "mode": "follow", "max_retries": 0}),
                None,
                None,
                MockInputConsumer::new(),
            );
            let table = Arc::new(table);
            *endpoint.schema_table.lock().unwrap() = Some(table.clone());
            let collection = engine
                .input_collection(&stream_relation(), &InputOptions::default())
                .unwrap();
            let mut input_stream = collection
                .input_handle()
                .handle
                .configure_arrow_deserializer(SqlSerdeConfig::default())
                .unwrap();
            let (_sender, mut receiver) = channel(PipelineState::Running);
            let error = endpoint
                .process_log_entry(
                    version as i64,
                    &actions,
                    &table,
                    input_stream.as_mut(),
                    &mut receiver,
                    None,
                    false,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(&path), "{error} should name '{path}'");
        })
    }

    /// Following a commit that removes a data file that is already gone from
    /// storage (for example, deleted by VACUUM) fails, and names the file.
    #[engine_test]
    pub fn follow_fails_if_a_removed_data_file_is_missing(engine: &dyn ConnectorTestEngine) {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            let (table, uri) = write_table(dir.path(), 6, 2).await;
            let version = table.version().unwrap();
            let commit = table
                .log_store()
                .read_commit_entry(version)
                .await
                .unwrap()
                .unwrap();
            let add = get_actions(version, &commit)
                .unwrap()
                .into_iter()
                .find_map(|action| match action {
                    Action::Add(add) => Some(add),
                    _ => None,
                })
                .unwrap();
            let path = add.path.clone();
            std::fs::remove_file(dir.path().join(&path)).unwrap();
            let actions = vec![Action::Remove(Remove {
                path: path.clone(),
                data_change: true,
                size: Some(add.size),
                partition_values: Some(add.partition_values.clone()),
                ..Default::default()
            })];

            // Without a limit, the connector retries the read until the file
            // appears.
            let endpoint = endpoint_with_consumer(
                json!({"uri": uri, "mode": "follow", "max_retries": 0}),
                None,
                None,
                MockInputConsumer::new(),
            );
            let table = Arc::new(table);
            *endpoint.schema_table.lock().unwrap() = Some(table.clone());
            let collection = engine
                .input_collection(&stream_relation(), &InputOptions::default())
                .unwrap();
            let mut input_stream = collection
                .input_handle()
                .handle
                .configure_arrow_deserializer(SqlSerdeConfig::default())
                .unwrap();
            let (_sender, mut receiver) = channel(PipelineState::Running);
            let error = endpoint
                .process_log_entry(
                    version as i64 + 1,
                    &actions,
                    &table,
                    input_stream.as_mut(),
                    &mut receiver,
                    None,
                    false,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(&path), "{error} should name '{path}'");
        })
    }

    /// Following a commit whose change data file is missing from storage
    /// fails, and names the file.
    #[engine_test]
    pub fn follow_fails_if_a_change_data_file_is_missing(engine: &dyn ConnectorTestEngine) {
        run_async(async {
            let dir = tempfile::TempDir::new().unwrap();
            let uri = format!("file://{}", dir.path().display());
            let table = CreateBuilder::new()
                .with_location(&uri)
                .with_columns([
                    StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                    StructField::new("part", DataType::Primitive(PrimitiveType::String), true),
                ])
                .with_configuration_property(TableProperty::EnableChangeDataFeed, Some("true"))
                .await
                .unwrap();
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new("part", ArrowDataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int64Array::from(vec![0, 1, 2])),
                    Arc::new(StringArray::from(vec!["p0", "p1", "p2"])),
                ],
            )
            .unwrap();
            let table = table.write(vec![batch]).await.unwrap();
            // Deleting one row rewrites its file and writes its change data.
            let (table, _metrics) = table.delete().with_predicate("id = 1").await.unwrap();

            let version = table.version().unwrap();
            let commit = table
                .log_store()
                .read_commit_entry(version)
                .await
                .unwrap()
                .unwrap();
            let actions = get_actions(version, &commit).unwrap();
            let path = actions
                .iter()
                .find_map(|action| match action {
                    Action::Cdc(cdc) => Some(cdc.path.clone()),
                    _ => None,
                })
                .expect("the delete should write a change data file");
            std::fs::remove_file(dir.path().join(&path)).unwrap();

            // Without a limit, the connector retries the read until the file
            // appears.
            let endpoint = endpoint_with_consumer(
                json!({"uri": uri, "mode": "follow", "change_feed": "auto", "max_retries": 0}),
                None,
                None,
                MockInputConsumer::new(),
            );
            let table = Arc::new(table);
            *endpoint.schema_table.lock().unwrap() = Some(table.clone());
            let collection = engine
                .input_collection(&stream_relation(), &InputOptions::default())
                .unwrap();
            let mut input_stream = collection
                .input_handle()
                .handle
                .configure_arrow_deserializer(SqlSerdeConfig::default())
                .unwrap();
            let (_sender, mut receiver) = channel(PipelineState::Running);
            let error = endpoint
                .process_log_entry(
                    version as i64,
                    &actions,
                    &table,
                    input_stream.as_mut(),
                    &mut receiver,
                    None,
                    false,
                )
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains(&path), "{error} should name '{path}'");
        })
    }

    /// The hosts read a data file whose name does not end in `.parquet`,
    /// which the Delta protocol allows.
    #[tokio::test]
    async fn hosts_read_a_data_file_without_the_parquet_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_table(dir.path(), 6, 1).await;
        let path = table
            .snapshot()
            .unwrap()
            .log_data()
            .iter()
            .next()
            .unwrap()
            .path()
            .to_string();
        let renamed = path.strip_suffix(".parquet").unwrap().to_string();
        std::fs::rename(dir.path().join(&path), dir.path().join(&renamed)).unwrap();
        // The file's name is unique, so replacing it in the log changes only
        // its `add` action.
        let name = path.rsplit('/').next().unwrap();
        let new_name = renamed.rsplit('/').next().unwrap();
        let log = dir
            .path()
            .join(format!("_delta_log/{:020}.json", table.version().unwrap()));
        let text = std::fs::read_to_string(&log).unwrap();
        assert!(text.contains(name), "the log should name '{name}'");
        std::fs::write(&log, text.replace(name, new_name)).unwrap();
        let table = Arc::new(
            deltalake::open_table(url::Url::parse(&uri).unwrap())
                .await
                .unwrap(),
        );

        let mut all = Vec::new();
        for host in 0..3 {
            all.extend(read_share(&table, &uri, shard(host)).await);
        }
        assert_eq!(
            all.iter().map(|(id, _part)| *id).collect::<BTreeSet<_>>(),
            (0..6).collect::<BTreeSet<_>>()
        );
    }

    /// Each host reports the share of the snapshot's files that it reads, so
    /// that the controller can size its queue to match.  Together, the
    /// reported shares account for every file once.
    #[tokio::test]
    async fn hosts_report_their_share_of_the_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_table(dir.path(), 60, 4).await;
        let table = Arc::new(table);
        let n_files = table.snapshot().unwrap().log_data().num_files();

        // More hosts than files, so that some hosts report a share of 0.
        for n_hosts in [3, n_files + 2] {
            let mut mine = Vec::new();
            for host in 0..n_hosts {
                let consumer = MockInputConsumer::new();
                let shard = InputShard::new(host, n_hosts, InputDistribution { home: 1 }).unwrap();
                let endpoint = endpoint_with_consumer(
                    json!({"uri": uri, "mode": "snapshot"}),
                    Some(shard),
                    None,
                    consumer.clone(),
                );
                *endpoint.schema_table.lock().unwrap() = Some(table.clone());
                endpoint.register_snapshot_table(&table).await.unwrap();
                let (share, total) = consumer.state().input_share.unwrap();
                assert_eq!(total, n_files, "host {host} of {n_hosts}");
                mine.push(share);
            }
            assert_eq!(
                mine.iter().sum::<usize>(),
                n_files,
                "{n_hosts} hosts: {mine:?}"
            );
            assert!(mine.iter().max().unwrap() - mine.iter().min().unwrap() <= 1);
        }
    }

    /// Writes an unpartitioned table with one file per write, where write `w`
    /// has IDs `10 * w..10 * w + 10` and `part` equal to `p{id % 3}`, so that
    /// the files' ranges of `id` do not overlap.  Returns the table and its URI.
    #[cfg(test)]
    async fn write_ranges(dir: &std::path::Path, n_writes: i64) -> (DeltaTable, String) {
        let uri = format!("file://{}", dir.display());
        let mut table = CreateBuilder::new()
            .with_location(&uri)
            .with_columns([
                StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                StructField::new("part", DataType::Primitive(PrimitiveType::String), true),
            ])
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("part", ArrowDataType::Utf8, true),
        ]));
        for write in 0..n_writes {
            let ids = (10 * write..10 * write + 10).collect::<Vec<_>>();
            let parts = ids
                .iter()
                .map(|id| format!("p{}", id % 3))
                .collect::<Vec<_>>();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(parts)),
                ],
            )
            .unwrap();
            table = table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }
        (table, uri)
    }

    /// The hosts divide only the files that the filter can match, by the
    /// range of a column or by a partition value, and together they read the
    /// same rows as one host.
    #[tokio::test]
    async fn hosts_skip_files_that_the_filter_cannot_match() {
        let ranges = tempfile::tempdir().unwrap();
        let (ranges, ranges_uri) = write_ranges(ranges.path(), 4).await;
        let partitioned = tempfile::tempdir().unwrap();
        let (partitioned, partitioned_uri) = write_table(partitioned.path(), 60, 4).await;
        for (table, uri, filter, n_files, ids) in [
            (
                ranges,
                ranges_uri,
                "id >= 20 and id < 25",
                1,
                (20..30).collect::<Vec<_>>(),
            ),
            (
                partitioned,
                partitioned_uri,
                "part = 'p1'",
                4,
                (0..60).filter(|id| id % 3 == 1).collect(),
            ),
        ] {
            let table = Arc::new(table);
            let config = json!({"uri": uri, "mode": "snapshot", "filter": filter});
            for n_hosts in [2, 3] {
                let mut shares = Vec::new();
                let mut rows = Vec::new();
                for host in 0..n_hosts {
                    let consumer = MockInputConsumer::new();
                    let shard =
                        InputShard::new(host, n_hosts, InputDistribution { home: 1 }).unwrap();
                    let endpoint =
                        endpoint_with_consumer(config.clone(), Some(shard), None, consumer.clone());
                    rows.extend(read_share_of(&endpoint, &table).await);
                    let (share, total) = consumer.state().input_share.unwrap();
                    assert_eq!(total, n_files, "{filter}: host {host} of {n_hosts}");
                    shares.push(share);
                }
                assert_eq!(
                    shares.iter().sum::<usize>(),
                    n_files,
                    "{filter}: {shares:?}"
                );
                rows.sort();
                assert_eq!(
                    rows.iter().map(|(id, _part)| *id).collect::<Vec<_>>(),
                    ids,
                    "{filter}: {n_hosts} hosts"
                );
            }
        }
    }

    /// A host that resumes from the checkpoint of an older version, which
    /// divided every file of the snapshot, divides every file too, so that
    /// the hosts that already read their shares under it read the same
    /// shares.  That holds whether the host had opened the table before the
    /// checkpoint or not, because the other hosts' checkpoints can differ in
    /// that.
    #[tokio::test]
    async fn resumed_host_divides_files_as_its_checkpoint_did() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_ranges(dir.path(), 4).await;
        let version = table.version().unwrap() as i64;
        let config = json!({"uri": uri, "mode": "snapshot", "filter": "id >= 20 and id < 25"});
        let old = |checkpoint: serde_json::Value| {
            Some(serde_json::from_value::<DeltaResumeInfo>(checkpoint).unwrap())
        };
        for (resume_info, n_files) in [
            (
                old(
                    json!({"version": version, "snapshot_timestamp": null, "eoi": false,
                    "snapshot_pending": true}),
                ),
                4,
            ),
            (
                old(json!({"version": null, "snapshot_timestamp": null, "eoi": false})),
                4,
            ),
            (Some(DeltaResumeInfo::snapshot_pending(version)), 1),
            (Some(DeltaResumeInfo::initial()), 1),
            (None, 1),
        ] {
            let consumer = MockInputConsumer::new();
            let endpoint = resumed_endpoint(
                config.clone(),
                Some(shard(2)),
                Some(json!(version)),
                consumer.clone(),
                resume_info.clone(),
            );
            let opened = endpoint.open_table().await.unwrap();
            endpoint.record_snapshot_version(&opened);
            read_share_of(&endpoint, &Arc::new(opened)).await;
            let (_share, total) = consumer.state().input_share.unwrap();
            assert_eq!(total, n_files, "{resume_info:?}");
        }
    }

    /// Returns the IDs of the rows that `endpoint` reads from its part of
    /// `table`'s snapshot with `filter`, sorted.
    #[cfg(test)]
    async fn read_filtered(
        endpoint: &DeltaTableInputEndpointInner,
        table: &Arc<DeltaTable>,
        filter: &str,
    ) -> Vec<i64> {
        *endpoint.schema_table.lock().unwrap() = Some(table.clone());
        endpoint.register_snapshot_table(table).await.unwrap();
        let batches = endpoint
            .datafusion
            .sql(&format!("select id from snapshot where {filter}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    /// For each filter, the hosts together read the same rows as one host,
    /// whether the filter skips files by statistics, by partition values, or
    /// not at all.
    #[tokio::test]
    async fn hosts_read_what_one_host_reads() {
        let ranges = tempfile::tempdir().unwrap();
        let (ranges, ranges_uri) = write_ranges(ranges.path(), 4).await;
        let partitioned = tempfile::tempdir().unwrap();
        let (partitioned, partitioned_uri) = write_table(partitioned.path(), 60, 4).await;
        let filters = [
            "id >= 20 and id < 25",
            "id < 5 or id >= 35",
            "id in (3, 33)",
            "id between 9 and 10",
            "id is null",
            "not (id < 30)",
            "part = 'p1'",
            "part = 'p1' and id >= 30",
            "part is null",
            "cast(id as boolean) = false",
            "id >= 20 and part like 'p%'",
            "id > 10 and now() > timestamp '2000-01-01 00:00:00'",
        ];
        for (table, uri) in [(ranges, ranges_uri), (partitioned, partitioned_uri)] {
            let table = Arc::new(table);
            for filter in filters {
                let config = json!({"uri": uri, "mode": "snapshot", "filter": filter});
                let one_host = read_filtered(
                    &endpoint_with_consumer(config.clone(), None, None, MockInputConsumer::new()),
                    &table,
                    filter,
                )
                .await;
                for n_hosts in [2, 3] {
                    let mut hosts = Vec::new();
                    for host in 0..n_hosts {
                        let shard =
                            InputShard::new(host, n_hosts, InputDistribution { home: 1 }).unwrap();
                        let endpoint = endpoint_with_consumer(
                            config.clone(),
                            Some(shard),
                            None,
                            MockInputConsumer::new(),
                        );
                        hosts.extend(read_filtered(&endpoint, &table, filter).await);
                    }
                    hosts.sort();
                    assert_eq!(hosts, one_host, "{uri}: {filter}: {n_hosts} hosts");
                }
            }
        }
    }

    /// Returns the sorted `id`s that `query` returns.
    #[cfg(test)]
    async fn query_ids(ctx: &SessionContext, query: &str) -> Vec<i64> {
        let batches = ctx.sql(query).await.unwrap().collect().await.unwrap();
        let mut ids = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect::<Vec<_>>();
        ids.sort();
        ids
    }

    /// A filter on a DOUBLE column keeps the same rows as in memory, although
    /// Parquet and the Delta log leave NaN out of a column's min and max: it
    /// keeps a NaN row that it matches (#8086), and does not read a file whose
    /// min and max are equal as a constant.  That holds for each way of
    /// reading the snapshot: one host, several hosts, and one chunk of files.
    #[tokio::test]
    async fn filters_keep_nan_rows() {
        use arrow::array::Float64Array;
        use futures_util::TryStreamExt;

        let dir = tempfile::tempdir().unwrap();
        let uri = format!("file://{}", dir.path().display());
        let mut table = CreateBuilder::new()
            .with_location(&uri)
            .with_columns([
                StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                StructField::new("x", DataType::Primitive(PrimitiveType::Double), true),
            ])
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("x", ArrowDataType::Float64, true),
        ]));
        // One file per write.  A NaN is in a file whose max is 50, a -NaN in a
        // file whose min is 50, and one file holds only NaN.
        let writes: [&[(i64, Option<f64>)]; 6] = [
            &[(0, Some(1.0)), (1, Some(2.0)), (2, Some(5.0))],
            &[(10, Some(40.0)), (11, Some(50.0)), (12, Some(f64::NAN))],
            &[(20, Some(200.0)), (21, Some(300.0))],
            &[(30, Some(f64::NAN))],
            &[(40, None), (41, Some(-f64::NAN))],
            &[(50, Some(50.0)), (51, Some(-f64::NAN))],
        ];
        let mut batches = Vec::new();
        for rows in writes {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(Float64Array::from_iter(rows.iter().map(|r| r.1))),
                ],
            )
            .unwrap();
            batches.push(batch.clone());
            table = table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }
        let table = Arc::new(table);
        #[allow(deprecated)]
        let adds = table
            .get_active_add_actions_by_predicate(None)
            .map_ok(|file| file.add_action())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(adds.len(), writes.len());

        let memory = SessionContext::new();
        memory
            .register_table(
                "t",
                Arc::new(MemTable::try_new(schema.clone(), vec![batches]).unwrap()),
            )
            .unwrap();

        for filter in [
            "x > 100",
            "x >= 100",
            "x <> 50",
            "not (x <= 100)",
            "x > 100 or id = 0",
            "x > 100 and id >= 0",
            "x between 100 and cast('NaN' as double)",
            "x = cast('NaN' as double)",
            "x not in (1, 2)",
            "abs(x) > 100",
            "x > id",
            "x < 10",
            "x = 50",
            "x in (1, 50)",
            "x is null",
            "x is not null",
        ] {
            let expected = query_ids(&memory, &format!("select id from t where {filter}")).await;
            let config = json!({"uri": uri, "mode": "snapshot", "filter": filter});
            let endpoint =
                endpoint_with_consumer(config.clone(), None, None, MockInputConsumer::new());
            assert_eq!(
                read_filtered(&endpoint, &table, filter).await,
                expected,
                "{filter}: one host"
            );

            endpoint
                .register_snapshot_chunk(&table, &adds)
                .await
                .unwrap();
            assert_eq!(
                query_ids(
                    &endpoint.datafusion,
                    &format!(
                        "select id from {} where {filter}",
                        super::SNAPSHOT_CHUNK_TABLE
                    )
                )
                .await,
                expected,
                "{filter}: a chunk"
            );

            for n_hosts in [2, 3] {
                let mut hosts = Vec::new();
                for host in 0..n_hosts {
                    let shard =
                        InputShard::new(host, n_hosts, InputDistribution { home: 1 }).unwrap();
                    let endpoint = endpoint_with_consumer(
                        config.clone(),
                        Some(shard),
                        None,
                        MockInputConsumer::new(),
                    );
                    hosts.extend(read_filtered(&endpoint, &table, filter).await);
                }
                hosts.sort();
                assert_eq!(hosts, expected, "{filter}: {n_hosts} hosts");
            }
        }

        // The test means something only if NaN satisfies some of the filters.
        assert!(
            query_ids(&memory, "select id from t where x > 100")
                .await
                .contains(&12)
        );
    }

    /// A host that resumes from a checkpoint of a version that skipped files
    /// by the statistics of float columns lists the files as that version
    /// did, so that it divides the files as the other hosts did.  A new
    /// checkpoint ignores those statistics.
    #[tokio::test]
    async fn resumed_host_lists_files_as_its_checkpoint_did() {
        use arrow::array::Float64Array;

        let dir = tempfile::tempdir().unwrap();
        let uri = format!("file://{}", dir.path().display());
        let mut table = CreateBuilder::new()
            .with_location(&uri)
            .with_columns([
                StructField::new("id", DataType::Primitive(PrimitiveType::Long), false),
                StructField::new("x", DataType::Primitive(PrimitiveType::Double), true),
            ])
            .await
            .unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int64, false),
            ArrowField::new("x", ArrowDataType::Float64, true),
        ]));
        // One file per write.  The NaN is in a file whose max is 50.
        let writes: [&[(i64, f64)]; 3] =
            [&[(0, 1.0)], &[(10, 50.0), (11, f64::NAN)], &[(20, 200.0)]];
        for rows in writes {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.1))),
                ],
            )
            .unwrap();
            table = table
                .write(vec![batch])
                .with_save_mode(SaveMode::Append)
                .await
                .unwrap();
        }
        let version = table.version().unwrap() as i64;
        let config = json!({"uri": uri, "mode": "snapshot", "filter": "x > 100"});
        let open = |resume_info: Option<DeltaResumeInfo>| {
            resumed_endpoint(
                config.clone(),
                Some(shard(2)),
                Some(json!(version)),
                MockInputConsumer::new(),
                resume_info,
            )
        };

        // A new host records that it ignores the float statistics.
        let endpoint = open(None);
        let opened = Arc::new(endpoint.open_table().await.unwrap());
        endpoint.record_snapshot_version(&opened);
        let checkpoint = endpoint.last_checkpointable_status.lock().unwrap().clone();
        assert!(checkpoint.snapshot_pending && checkpoint.snapshot_guards_floats);

        // A checkpoint of an older version does not have the field.
        let mut old = serde_json::to_value(DeltaResumeInfo::snapshot_pending(version)).unwrap();
        old.as_object_mut()
            .unwrap()
            .remove("snapshot_guards_floats")
            .unwrap();
        let old: DeltaResumeInfo = serde_json::from_value(old).unwrap();
        assert!(!old.snapshot_guards_floats);

        // The older version lists only the file with 200.  This version also
        // lists the file with NaN, and the file with 1 because NaN can be in
        // any file.
        for (resume_info, count) in [(old, 1), (DeltaResumeInfo::snapshot_pending(version), 3)] {
            let endpoint = open(Some(resume_info));
            let opened = Arc::new(endpoint.open_table().await.unwrap());
            *endpoint.schema_table.lock().unwrap() = Some(opened.clone());
            endpoint.register_snapshot_table(&opened).await.unwrap();
            let status = endpoint.last_resume_status.lock().unwrap().clone().unwrap();
            assert_eq!(status.snapshot_files.unwrap().count, count);
        }
    }

    /// A host records the files that the hosts divide in its checkpoint while
    /// its snapshot is pending.  It resumes from a checkpoint with the same
    /// files, and fails if it lists other files, as it could after an upgrade
    /// that changes file skipping.
    #[tokio::test]
    async fn resumed_host_fails_if_it_lists_other_files() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_ranges(dir.path(), 4).await;
        let version = table.version().unwrap() as i64;
        let config = json!({"uri": uri, "mode": "snapshot", "filter": "id >= 20 and id < 25"});
        let open = |resume_info: Option<DeltaResumeInfo>| {
            resumed_endpoint(
                config.clone(),
                Some(shard(2)),
                Some(json!(version)),
                MockInputConsumer::new(),
                resume_info,
            )
        };

        let endpoint = open(None);
        let opened = Arc::new(endpoint.open_table().await.unwrap());
        endpoint.record_snapshot_version(&opened);
        read_share_of(&endpoint, &opened).await;
        let checkpoint = endpoint.last_checkpointable_status.lock().unwrap().clone();
        let files = checkpoint.snapshot_files.clone().unwrap();
        assert_eq!(files.count, 1);
        let checkpoint: DeltaResumeInfo =
            serde_json::from_value(serde_json::to_value(&checkpoint).unwrap()).unwrap();

        for (recorded, ok) in [
            (files.clone(), true),
            (
                SnapshotFiles {
                    hash: files.hash ^ 1,
                    ..files
                },
                false,
            ),
        ] {
            let endpoint = open(Some(DeltaResumeInfo {
                snapshot_files: Some(recorded),
                ..checkpoint.clone()
            }));
            let opened = Arc::new(endpoint.open_table().await.unwrap());
            *endpoint.schema_table.lock().unwrap() = Some(opened.clone());
            let result = endpoint.register_snapshot_table(&opened).await;
            assert_eq!(result.is_ok(), ok, "{result:?}");
        }
    }

    /// A host that opened the table for its snapshot share but read nothing
    /// yet checkpoints the version, and on resume reads its share at that
    /// version, even if the table changed and host 0 made no choice.
    #[tokio::test]
    async fn checkpoint_before_snapshot_keeps_the_version() {
        let dir = tempfile::tempdir().unwrap();
        let (table, uri) = write_table(dir.path(), 60, 4).await;
        let version = table.version().unwrap() as i64;
        let config = json!({"uri": uri, "mode": "snapshot"});

        // Host 2 opens the table at host 0's version.
        let host2 = endpoint_with(&uri, "snapshot", Some(shard(2)), Some(json!(version)));
        let opened = host2.open_table().await.unwrap();
        host2.record_snapshot_version(&opened);
        let checkpoint = host2.last_resume_status.lock().unwrap().clone().unwrap();
        assert_eq!(checkpoint, DeltaResumeInfo::snapshot_pending(version));
        assert_eq!(
            *host2.last_checkpointable_status.lock().unwrap(),
            checkpoint
        );
        let expected = read_share(&Arc::new(opened), &uri, shard(2)).await;
        assert!(!expected.is_empty());

        // The table changes, and host 2 resumes from the checkpoint, without
        // a choice from host 0.
        let (newer, _uri) = write_table(dir.path(), 90, 1).await;
        assert!(newer.version().unwrap() as i64 > version);
        let checkpoint =
            serde_json::from_value(serde_json::to_value(&checkpoint).unwrap()).unwrap();
        let resumed = resumed_endpoint(
            config.clone(),
            Some(shard(2)),
            None,
            MockInputConsumer::new(),
            Some(checkpoint),
        );
        assert!(DeltaTableInputEndpointInner::snapshot_incomplete(
            &resumed.last_resume_status.lock().unwrap()
        ));
        let reopened = resumed.open_table().await.unwrap();
        assert_eq!(reopened.version().unwrap() as i64, version);
        assert_eq!(
            read_share(&Arc::new(reopened), &uri, shard(2)).await,
            expected
        );

        // A connector that is not distributed records nothing, and neither
        // does a host that resumes.
        for endpoint in [endpoint_with(&uri, "snapshot", None, None), resumed] {
            let before = endpoint.last_resume_status.lock().unwrap().clone();
            let opened = endpoint.open_table().await.unwrap();
            endpoint.record_snapshot_version(&opened);
            assert_eq!(*endpoint.last_resume_status.lock().unwrap(), before);
        }

        // Older checkpoints, without the new field, still parse.
        let old: DeltaResumeInfo =
            serde_json::from_value(json!({"version": 3, "snapshot_timestamp": null, "eoi": false}))
                .unwrap();
        assert_eq!(old, DeltaResumeInfo::follow_mode(3, false));
        assert!(
            serde_json::to_value(&old)
                .unwrap()
                .get("snapshot_pending")
                .is_none()
        );
    }
}

/// Tests of the `set_target_version` command on a connector that has no
/// worker: each case takes the worker's part, which is to wait for a window.
#[cfg(test)]
mod manual_command_tests {
    use super::distributed_snapshot_tests::{endpoint_with_consumer, shard, write_table};
    use super::*;
    use feldera_adapterlib::test::MockInputConsumer;
    use feldera_types::coordination::InputShard;
    use std::path::Path;

    /// The table version that each case's table has: the version that creates
    /// the table, and one version for each write.
    const LATEST_VERSION: i64 = 3;

    /// Returns a connector in the manual transaction mode whose worker waits
    /// for a target.
    ///
    /// # Arguments
    ///
    /// * `dir` - Where to write the connector's table.
    /// * `shard` - The host's part of a distributed connector, if it is one.
    /// * `consumer` - The pipeline that the connector feeds.
    /// * `version` - The table version that the worker has read up to, or
    ///   `None` if it waits for the first target.
    async fn waiting_endpoint(
        dir: &Path,
        shard: Option<InputShard>,
        consumer: &MockInputConsumer,
        version: Option<i64>,
    ) -> Arc<DeltaTableInputEndpointInner> {
        let (table, uri) = write_table(dir, 6, LATEST_VERSION).await;
        assert_eq!(table.version(), Some(LATEST_VERSION as u64));
        let endpoint = Arc::new(endpoint_with_consumer(
            json!({"uri": uri, "mode": "snapshot_and_follow", "transaction_mode": "manual"}),
            shard,
            None,
            consumer.clone(),
        ));
        *endpoint.schema_table.lock().unwrap() = Some(Arc::new(table));
        tokio::spawn({
            let endpoint = Arc::clone(&endpoint);
            async move {
                endpoint.manual.next_window(version).await;
            }
        });
        let phase = endpoint.manual.started_phase(Duration::from_secs(30)).await;
        assert_eq!(phase, ManualPhase::Idle { version });
        endpoint
    }

    /// Returns a consumer that acts like a host of a multihost pipeline with
    /// no transaction open.
    fn multihost_consumer() -> MockInputConsumer {
        let consumer = MockInputConsumer::new();
        consumer.state().open_transaction = Some(None);
        consumer
    }

    /// Sends the command with `target` in a task of its own, and returns the
    /// task once the connector has requested a transaction.
    async fn send_target(
        endpoint: &Arc<DeltaTableInputEndpointInner>,
        consumer: &MockInputConsumer,
        target: i64,
    ) -> tokio::task::JoinHandle<Result<JsonValue, InputCommandError>> {
        let command = tokio::spawn({
            let endpoint = Arc::clone(endpoint);
            async move { endpoint.set_target_version(target).await }
        });
        tokio::time::timeout(Duration::from_secs(30), async {
            while !consumer.state().transaction_in_progress {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the connector should request a transaction");
        command
    }

    /// Returns the target and the transaction label of the window that the
    /// connector reads.
    fn window(endpoint: &DeltaTableInputEndpointInner) -> (i64, String) {
        match endpoint.manual.phase() {
            ManualPhase::Window(window) => (window.target, window.label),
            phase => panic!("the connector should read a window, not be {phase:?}"),
        }
    }

    fn accepted(target: i64) -> JsonValue {
        json!({"target_version": target, "status": "accepted"})
    }

    /// The first target of a distributed connector requests a transaction on
    /// every host, for the snapshot, and the command returns only when the
    /// pipeline has put the connector in the transaction.
    #[tokio::test]
    async fn first_target_waits_for_a_transaction_on_every_host() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = multihost_consumer();
        let endpoint = waiting_endpoint(dir.path(), Some(shard(0)), &consumer, None).await;

        let command = send_target(&endpoint, &consumer, 2).await;
        assert!(consumer.state().transaction_on_all_hosts);
        let (target, label) = window(&endpoint);
        assert_eq!(target, 2);
        assert!(label.starts_with("snapshot-"), "{label}");
        // No transaction is open, so the command cannot return.
        assert!(!command.is_finished());

        consumer.state().open_transaction = Some(Some(1));
        assert_eq!(command.await.unwrap().unwrap(), accepted(2));
    }

    /// A later target requests a transaction for this host alone, because one
    /// host follows the table's log.
    #[tokio::test]
    async fn later_target_requests_a_transaction_for_one_host() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = multihost_consumer();
        let endpoint = waiting_endpoint(dir.path(), Some(shard(1)), &consumer, Some(1)).await;

        let command = send_target(&endpoint, &consumer, LATEST_VERSION).await;
        assert!(!consumer.state().transaction_on_all_hosts);
        let (target, label) = window(&endpoint);
        assert_eq!(target, LATEST_VERSION);
        assert!(label.starts_with("follow-"), "{label}");
        assert!(!command.is_finished());

        consumer.state().open_transaction = Some(Some(1));
        assert_eq!(command.await.unwrap().unwrap(), accepted(LATEST_VERSION));
    }

    /// In a single-host pipeline, the connector is in a transaction as soon as
    /// it starts one, so the command does not wait.
    #[tokio::test]
    async fn single_host_command_does_not_wait() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = MockInputConsumer::new();
        let endpoint = waiting_endpoint(dir.path(), None, &consumer, None).await;

        let command = send_target(&endpoint, &consumer, 2).await;
        assert_eq!(command.await.unwrap().unwrap(), accepted(2));
        assert!(!consumer.state().transaction_on_all_hosts);
    }

    /// A command that the connector refuses requests no transaction.
    #[tokio::test]
    async fn refused_target_requests_no_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = multihost_consumer();
        let endpoint = waiting_endpoint(dir.path(), Some(shard(1)), &consumer, Some(2)).await;

        let missing = endpoint.set_target_version(LATEST_VERSION + 1).await;
        assert!(
            matches!(missing, Err(InputCommandError::Invalid(_))),
            "{missing:?}"
        );
        let lower = endpoint.set_target_version(1).await;
        assert!(
            matches!(lower, Err(InputCommandError::Invalid(_))),
            "{lower:?}"
        );
        consumer.state().paused_by_user = true;
        let paused = endpoint.set_target_version(LATEST_VERSION).await;
        assert!(
            matches!(paused, Err(InputCommandError::Conflict(_))),
            "{paused:?}"
        );

        assert!(!consumer.state().transaction_in_progress);
        assert_eq!(
            endpoint.manual.phase(),
            ManualPhase::Idle { version: Some(2) }
        );
        assert_eq!(
            endpoint.set_target_version(2).await.unwrap(),
            json!({"target_version": 2, "status": "unchanged"})
        );

        // The connector takes the target when the user has started it.
        consumer.state().paused_by_user = false;
        let command = send_target(&endpoint, &consumer, LATEST_VERSION).await;
        consumer.state().open_transaction = Some(Some(1));
        assert_eq!(command.await.unwrap().unwrap(), accepted(LATEST_VERSION));
    }

    /// If the pipeline does not put the connector in a transaction in time,
    /// the command fails and the target stays in effect: the same command
    /// waits again, and another target is refused.
    #[tokio::test(start_paused = true)]
    async fn command_stops_waiting_for_the_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let consumer = multihost_consumer();
        let endpoint = waiting_endpoint(dir.path(), Some(shard(0)), &consumer, None).await;

        let late = endpoint.set_target_version(2).await;
        assert!(
            matches!(late, Err(InputCommandError::Unavailable(_))),
            "{late:?}"
        );
        assert_eq!(window(&endpoint).0, 2);
        let other = endpoint.set_target_version(3).await;
        assert!(
            matches!(other, Err(InputCommandError::Conflict(_))),
            "{other:?}"
        );

        consumer.state().open_transaction = Some(Some(1));
        assert_eq!(endpoint.set_target_version(2).await.unwrap(), accepted(2));
    }
}

#[cfg(test)]
mod timestamp_bounds_tests {
    use super::DeltaTableInputEndpointInner;
    use crate::test::MockInputConsumer;
    use deltalake::datafusion::prelude::SessionContext;
    use feldera_adapterlib::utils::datafusion::array_to_string;
    use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier};
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

    /// A table with `fields`, `partitions`, `configuration`, and one file
    /// `{i}.parquet` per `(partition values, stats)` of `files`.  The table has
    /// only a log, so reading a data file fails.
    pub(super) async fn log_only_table(
        fields: Vec<Value>,
        partitions: Value,
        configuration: Value,
        files: Vec<(Value, Option<Value>)>,
    ) -> (tempfile::TempDir, deltalake::DeltaTable) {
        let dir = tempfile::tempdir().unwrap();
        let meta = json!({"id": "t", "format": {"provider": "parquet", "options": {}},
            "schemaString": json!({"type": "struct", "fields": fields}).to_string(),
            "partitionColumns": partitions, "configuration": configuration, "createdTime": 0});
        let mut log = vec![
            json!({"protocol": {"minReaderVersion": 2, "minWriterVersion": 5}}),
            json!({"metaData": meta}),
        ];
        for (i, (partition_values, stats)) in files.into_iter().enumerate() {
            log.push(json!({"add": {"path": format!("{i}.parquet"), "size": 1,
                "partitionValues": partition_values, "modificationTime": 0, "dataChange": true,
                "stats": stats.map(|s| s.to_string())}}));
        }
        let log: Vec<String> = log.iter().map(Value::to_string).collect();
        std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000000.json"),
            log.join("\n"),
        )
        .unwrap();
        let table = deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
            .await
            .unwrap();
        (dir, table)
    }

    /// The bounds of `column` that the connector reads from the log of a table with `fields`,
    /// `partitions`, `configuration`, and one file per `(partition values, stats)` of `files`. The
    /// table has no data file, so reading one fails.
    async fn bounds(
        fields: Vec<Value>,
        partitions: Value,
        configuration: Value,
        files: Vec<(Value, Option<Value>)>,
        column: &str,
        filter: Option<&str>,
    ) -> Option<Option<(String, String)>> {
        let (_dir, table) = log_only_table(fields, partitions, configuration, files).await;
        table_bounds(&table, column, filter).await
    }

    /// Returns the bounds of `column` from the log of `table`.
    async fn table_bounds(
        table: &deltalake::DeltaTable,
        column: &str,
        filter: Option<&str>,
    ) -> Option<Option<(String, String)>> {
        let mut config =
            json!({"uri": "/tmp/unused", "mode": "snapshot", "timestamp_column": column});
        if let Some(filter) = filter {
            config["snapshot_filter"] = json!(filter);
        }
        let field = Field::new(
            SqlIdentifier::new(column, false),
            ColumnType::timestamp(false),
        );
        let endpoint = DeltaTableInputEndpointInner::new(
            "test_endpoint",
            serde_json::from_value(config).unwrap(),
            SessionContext::new(),
            Box::new(MockInputConsumer::new()),
            Relation::new(
                SqlIdentifier::new("t", false),
                vec![field],
                false,
                BTreeMap::new(),
            ),
            None,
            None,
            Default::default(),
        );
        let field = endpoint.schema.field(column).unwrap();
        let bounds = endpoint.timestamp_bounds_from_log(table, field).unwrap()?;
        let bounds = bounds.collect().await.unwrap();
        Some(bounds.iter().find(|b| b.num_rows() > 0).map(|b| {
            (
                array_to_string(b.column(0)).unwrap(),
                array_to_string(b.column(1)).unwrap(),
            )
        }))
    }

    pub(super) fn field(name: &str, typ: &str, metadata: Value) -> Value {
        json!({"name": name, "type": typ, "nullable": true, "metadata": metadata})
    }

    /// The stats of a file with one row of `values`, none of them NULL.
    fn one_row(values: Value) -> Option<Value> {
        let nulls: serde_json::Map<_, _> = values
            .as_object()
            .unwrap()
            .keys()
            .map(|k| (k.clone(), json!(0)))
            .collect();
        Some(json!({"numRecords": 1, "nullCount": nulls, "minValues": values, "maxValues": values}))
    }

    fn some(min: &str, max: &str) -> Option<Option<(String, String)>> {
        Some(Some((min.to_string(), max.to_string())))
    }

    /// Under column mapping, the log keys statistics by physical name. A partition column's
    /// bounds come from its partition values, where NULL matches no range. The log keeps a
    /// timestamp to the millisecond, so only a timestamp's max is rounded up.
    #[tokio::test]
    async fn bounds_from_log() {
        let mapped = |name: &str, typ: &str, id: i64| {
            let physical = json!({"delta.columnMapping.id": id,
                "delta.columnMapping.physicalName": format!("col-{name}")});
            field(name, typ, physical)
        };
        let fields = || vec![mapped("ts", "timestamp", 1), mapped("day", "date", 2)];
        let mapping =
            || json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2"});
        let file = |day: Value, ts: &str| (json!({"col-day": day}), one_row(json!({"col-ts": ts})));
        let files = || {
            vec![
                file(json!("2024-01-05"), "2024-01-05T10:00:00.000Z"),
                file(json!("2024-01-03"), "2024-01-03T08:00:00.000Z"),
                file(Value::Null, "2024-01-04T00:00:00.000Z"),
            ]
        };

        assert_eq!(
            bounds(fields(), json!(["day"]), mapping(), files(), "ts", None).await,
            some("2024-01-03T08:00:00Z", "2024-01-05T10:00:00.001Z")
        );
        assert_eq!(
            bounds(fields(), json!(["day"]), mapping(), files(), "day", None).await,
            some("2024-01-03", "2024-01-05")
        );
    }

    /// A file whose `ts` is all NULL matches no range, so it needs no statistics, and a table with
    /// only such files is empty. The query finds the bounds when a filter is set, when the log keeps
    /// no statistics for the column (by default, only for the first 32 columns), and when only
    /// some files have them.
    #[tokio::test]
    async fn bounds_from_log_need_statistics_and_no_filter() {
        let ts = || vec![field("ts", "timestamp", json!({}))];
        let stats = || {
            (
                json!({}),
                one_row(json!({"ts": "2024-01-05T10:00:00.000Z"})),
            )
        };
        let nulls = |n: i64| {
            (
                json!({}),
                Some(json!({"numRecords": 2, "nullCount": {"ts": n}})),
            )
        };
        assert_eq!(
            bounds(
                ts(),
                json!([]),
                json!({}),
                vec![stats(), nulls(2)],
                "ts",
                None
            )
            .await,
            some("2024-01-05T10:00:00Z", "2024-01-05T10:00:00.001Z")
        );

        // A partition value is exact, and so is a max finer than a millisecond.
        let partitions = vec![
            (json!({"ts": "2024-01-05 10:00:00.123456"}), None),
            (json!({"ts": "2024-01-03 10:00:00"}), None),
        ];
        assert_eq!(
            bounds(ts(), json!(["ts"]), json!({}), partitions, "ts", None).await,
            some("2024-01-03T10:00:00Z", "2024-01-05T10:00:00.123456Z")
        );
        let fine = one_row(json!({"ts": "2024-01-05T10:00:00.123456Z"}));
        assert_eq!(
            bounds(
                ts(),
                json!([]),
                json!({}),
                vec![(json!({}), fine)],
                "ts",
                None
            )
            .await,
            some("2024-01-05T10:00:00.123456Z", "2024-01-05T10:00:00.123456Z")
        );

        // delta-rs adds 1 ms only to a timestamp max. Values compare by type, not as text.
        let n = vec![field("n", "long", json!({}))];
        let files = ["9", "10", "-2"]
            .map(|n| (json!({ "n": n }), None))
            .to_vec();
        assert_eq!(
            bounds(n, json!(["n"]), json!({}), files, "n", None).await,
            some("-2", "10")
        );
        for (typ, values, expected) in [
            (
                "date",
                ["2024-01-05", "2023-12-31"].map(Value::from).to_vec(),
                some("2023-12-31", "2024-01-05"),
            ),
            (
                "long",
                [7, -3, 100].map(Value::from).to_vec(),
                some("-3", "100"),
            ),
        ] {
            let files = values
                .into_iter()
                .map(|v| (json!({}), one_row(json!({ "v": v }))))
                .collect();
            let v = vec![field("v", typ, json!({}))];
            assert_eq!(
                bounds(v, json!([]), json!({}), files, "v", None).await,
                expected
            );
        }

        // This file has statistics for another column only.
        let with_c = || {
            vec![
                field("ts", "timestamp", json!({})),
                field("c", "long", json!({})),
            ]
        };
        let other = json!({"numRecords": 2, "nullCount": {"ts": 1, "c": 0},
            "minValues": {"c": 1}, "maxValues": {"c": 1}});
        let mut wide: Vec<Value> = (0..32)
            .map(|i| field(&format!("p{i}"), "long", json!({})))
            .collect();
        wide.extend(ts());
        for (fields, files, filter) in [
            (ts(), vec![stats()], Some("ts > now()")),
            (wide, vec![stats()], None),
            (ts(), vec![stats(), (json!({}), None)], None),
            (ts(), vec![stats(), nulls(1)], None),
            (with_c(), vec![(json!({}), Some(other))], None),
        ] {
            assert_eq!(
                bounds(fields, json!([]), json!({}), files, "ts", filter).await,
                None
            );
        }
        for files in [vec![], vec![nulls(2)]] {
            assert_eq!(
                bounds(ts(), json!([]), json!({}), files, "ts", None).await,
                Some(None)
            );
        }
    }

    /// Statistics from a struct-only checkpoint and from a later JSON commit combine.
    #[tokio::test]
    async fn bounds_from_checkpoint_and_commit() {
        let ts = vec![field("ts", "timestamp", json!({}))];
        let config = json!({"delta.checkpoint.writeStatsAsStruct": "true",
            "delta.checkpoint.writeStatsAsJson": "false"});
        let files = vec![
            (
                json!({}),
                one_row(json!({"ts": "2024-01-05T10:00:00.123456Z"})),
            ),
            (
                json!({}),
                one_row(json!({"ts": "2024-01-03T08:00:00.000Z"})),
            ),
        ];
        let (dir, table) = log_only_table(ts, json!([]), config, files).await;
        deltalake::checkpoints::create_checkpoint(&table)
            .await
            .unwrap();
        let stats = one_row(json!({"ts": "2024-01-06T00:00:00.000Z"})).unwrap();
        let add = json!({"add": {"path": "2.parquet", "size": 1, "partitionValues": {},
            "modificationTime": 0, "dataChange": true, "stats": stats.to_string()}});
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000001.json"),
            add.to_string(),
        )
        .unwrap();
        let table = deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
            .await
            .unwrap();
        assert_eq!(table.snapshot().unwrap().log_data().num_files(), 3);
        assert_eq!(
            table_bounds(&table, "ts", None).await,
            some("2024-01-03T08:00:00Z", "2024-01-06T00:00:00.001Z")
        );
    }

    /// A `timestamp_ntz` column has the same bounds as a `timestamp` one.
    #[tokio::test]
    async fn bounds_from_log_timestamp_ntz() {
        let dir = tempfile::tempdir().unwrap();
        let schema = json!({"type": "struct", "fields": [field("ts", "timestamp_ntz", json!({}))]});
        let mut log = vec![
            json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
                "readerFeatures": ["timestampNtz"], "writerFeatures": ["timestampNtz"]}}),
            json!({"metaData": {"id": "t", "format": {"provider": "parquet", "options": {}},
                "schemaString": schema.to_string(), "partitionColumns": [],
                "configuration": {}, "createdTime": 0}}),
        ];
        for (i, ts) in ["2024-01-05T10:00:00.000", "2024-01-03T08:00:00.000"]
            .into_iter()
            .enumerate()
        {
            let stats = one_row(json!({ "ts": ts })).unwrap();
            log.push(json!({"add": {"path": format!("{i}.parquet"), "size": 1,
                "partitionValues": {}, "modificationTime": 0, "dataChange": true,
                "stats": stats.to_string()}}));
        }
        let log: Vec<String> = log.iter().map(Value::to_string).collect();
        std::fs::create_dir(dir.path().join("_delta_log")).unwrap();
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000000.json"),
            log.join("\n"),
        )
        .unwrap();
        let table = deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            table_bounds(&table, "ts", None).await,
            some("2024-01-03T08:00:00", "2024-01-05T10:00:00.001")
        );
    }

    /// A removed file does not widen the bounds, and a table with all files removed is empty.
    #[tokio::test]
    async fn bounds_skip_removed_files() {
        let ts = vec![field("ts", "timestamp", json!({}))];
        let files = vec![
            (
                json!({}),
                one_row(json!({"ts": "2024-01-03T08:00:00.000Z"})),
            ),
            (
                json!({}),
                one_row(json!({"ts": "2024-01-09T08:00:00.000Z"})),
            ),
        ];
        let (dir, _) = log_only_table(ts, json!([]), json!({}), files).await;
        let remove = |i: usize| {
            json!({"remove": {"path": format!("{i}.parquet"), "deletionTimestamp": 0,
                "dataChange": true}})
            .to_string()
        };
        let open = || async {
            deltalake::open_table(url::Url::from_directory_path(dir.path()).unwrap())
                .await
                .unwrap()
        };
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000001.json"),
            remove(1),
        )
        .unwrap();
        assert_eq!(
            table_bounds(&open().await, "ts", None).await,
            some("2024-01-03T08:00:00Z", "2024-01-03T08:00:00.001Z")
        );
        std::fs::write(
            dir.path().join("_delta_log/00000000000000000002.json"),
            remove(0),
        )
        .unwrap();
        assert_eq!(table_bounds(&open().await, "ts", None).await, Some(None));
    }

    /// Reads a column with a dot in its name, and a column under mapping mode `id`.
    #[tokio::test]
    async fn bounds_dotted_name_and_id_mapping() {
        let dotted = vec![field("a.b", "timestamp", json!({}))];
        let files = vec![
            (
                json!({}),
                one_row(json!({"a.b": "2024-01-05T10:00:00.000Z"})),
            ),
            (
                json!({}),
                one_row(json!({"a.b": "2024-01-03T08:00:00.000Z"})),
            ),
        ];
        assert_eq!(
            bounds(dotted, json!([]), json!({}), files, "a.b", None).await,
            some("2024-01-03T08:00:00Z", "2024-01-05T10:00:00.001Z")
        );

        let mapped = vec![field(
            "ts",
            "timestamp",
            json!({"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-x"}),
        )];
        let mapping =
            json!({"delta.columnMapping.mode": "id", "delta.columnMapping.maxColumnId": "1"});
        let files = vec![
            (
                json!({}),
                one_row(json!({"col-x": "2024-01-05T10:00:00.000Z"})),
            ),
            (
                json!({}),
                one_row(json!({"col-x": "2024-01-03T08:00:00.000Z"})),
            ),
        ];
        assert_eq!(
            bounds(mapped, json!([]), mapping, files, "ts", None).await,
            some("2024-01-03T08:00:00Z", "2024-01-05T10:00:00.001Z")
        );
    }

    /// Reads a partition column under column mapping, and skips NULL partition values.
    #[tokio::test]
    async fn bounds_partition_mapping_and_null() {
        for mode in ["name", "id"] {
            let mapped = vec![field(
                "ts",
                "timestamp",
                json!({"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "col-x"}),
            )];
            let mapping =
                json!({"delta.columnMapping.mode": mode, "delta.columnMapping.maxColumnId": "1"});
            let files = vec![
                (json!({"col-x": "2024-01-05 10:00:00"}), None),
                (json!({"col-x": "2024-01-03 08:00:00"}), None),
                (json!({"col-x": null}), None),
            ];
            assert_eq!(
                bounds(mapped, json!(["ts"]), mapping, files, "ts", None).await,
                some("2024-01-03T08:00:00Z", "2024-01-05T10:00:00Z"),
                "{mode}"
            );
        }
        let ts = vec![field("ts", "timestamp", json!({}))];
        let files = vec![(json!({"ts": null}), None), (json!({"ts": null}), None)];
        assert_eq!(
            bounds(ts, json!(["ts"]), json!({}), files, "ts", None).await,
            Some(None)
        );
    }

    /// A millisecond-aligned max gets 1 ms added, even when another file has a finer max.
    #[tokio::test]
    async fn bounds_mixed_precision_max() {
        let ts = vec![field("ts", "timestamp", json!({}))];
        let files = vec![
            (
                json!({}),
                one_row(json!({"ts": "2024-01-05T10:00:00.000500Z"})),
            ),
            (
                json!({}),
                one_row(json!({"ts": "2024-01-05T10:00:00.000Z"})),
            ),
        ];
        assert_eq!(
            bounds(ts, json!([]), json!({}), files, "ts", None).await,
            some("2024-01-05T10:00:00Z", "2024-01-05T10:00:00.001Z")
        );
    }

    /// Reads each integer type from statistics and from partition values.
    #[tokio::test]
    async fn bounds_integer_types() {
        for typ in ["byte", "short", "integer", "long"] {
            let v = || vec![field("v", typ, json!({}))];
            let files = [7, -3, 100]
                .map(|n| (json!({}), one_row(json!({ "v": n }))))
                .to_vec();
            assert_eq!(
                bounds(v(), json!([]), json!({}), files, "v", None).await,
                some("-3", "100"),
                "{typ} stats"
            );
            let parts = ["7", "-3", "100"]
                .map(|n| (json!({ "v": n }), None))
                .to_vec();
            assert_eq!(
                bounds(v(), json!(["v"]), json!({}), parts, "v", None).await,
                some("-3", "100"),
                "{typ} partition"
            );
        }
    }

    /// A timestamp before 1970 is negative. A sub-millisecond min stays exact.
    #[tokio::test]
    async fn bounds_before_1970() {
        let ts = vec![field("ts", "timestamp", json!({}))];
        let files = vec![
            (
                json!({}),
                one_row(json!({"ts": "1960-01-05T10:00:00.000Z"})),
            ),
            (
                json!({}),
                one_row(json!({"ts": "1960-01-03T08:00:00.000500Z"})),
            ),
        ];
        assert_eq!(
            bounds(ts, json!([]), json!({}), files, "ts", None).await,
            some("1960-01-03T08:00:00.000500Z", "1960-01-05T10:00:00.001Z")
        );
    }
}

#[cfg(test)]
mod snapshot_skipping_tests {
    use super::DeltaTableInputEndpointInner;
    use super::timestamp_bounds_tests::{field, log_only_table};
    use crate::test::MockInputConsumer;
    use deltalake::datafusion::prelude::SessionContext;
    use feldera_types::program_schema::{ColumnType, Field, Relation, SqlIdentifier};
    use futures_util::TryStreamExt;
    use serde_json::json;
    use std::collections::BTreeMap;

    /// The files of a column-mapped table that `filter` can match, in order by
    /// path, or `None` if the connector keeps every file.  `files` gives each
    /// file's `p` and the range of its `n`, or `None` for no statistics.
    async fn kept(
        files: &[(&str, Option<(i64, i64)>)],
        filter: Option<&str>,
    ) -> Option<Vec<String>> {
        let mapped = |name: &str, typ: &str, id: i64| {
            let physical = json!({"delta.columnMapping.id": id,
                "delta.columnMapping.physicalName": format!("col-{name}")});
            field(name, typ, physical)
        };
        let files = files
            .iter()
            .map(|(p, n)| {
                let stats = n.map(|(min, max)| {
                    json!({"numRecords": 2, "nullCount": {"col-n": 0},
                        "minValues": {"col-n": min}, "maxValues": {"col-n": max}})
                });
                (json!({"col-p": p}), stats)
            })
            .collect();
        let (_dir, table) = log_only_table(
            vec![mapped("n", "long", 1), mapped("p", "string", 2)],
            json!(["p"]),
            json!({"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2"}),
            files,
        )
        .await;
        kept_of(&table, filter).await
    }

    /// The files of `table` that `filter` can match, in order by path, or
    /// `None` if the connector keeps every file.
    async fn kept_of(table: &deltalake::DeltaTable, filter: Option<&str>) -> Option<Vec<String>> {
        let mut config = json!({"uri": "/tmp/unused", "mode": "snapshot"});
        if let Some(filter) = filter {
            config["filter"] = json!(filter);
        }
        let endpoint = DeltaTableInputEndpointInner::new(
            "test_endpoint",
            serde_json::from_value(config).unwrap(),
            SessionContext::new(),
            Box::new(MockInputConsumer::new()),
            Relation::new(
                SqlIdentifier::new("t", false),
                vec![
                    Field::new(SqlIdentifier::new("n", false), ColumnType::bigint(true)),
                    Field::new(SqlIdentifier::new("p", false), ColumnType::varchar(true)),
                ],
                false,
                BTreeMap::new(),
            ),
            None,
            None,
            Default::default(),
        );
        let predicate = endpoint.snapshot_skipping_predicate(table.snapshot().unwrap())?;
        let mut kept = table
            .get_active_add_actions_by_predicate(Some(predicate))
            .map_ok(|file| file.path().to_string())
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        kept.sort();
        Some(kept)
    }

    /// The filter drops a file by the range of a column, under column mapping,
    /// and by a partition value.  It keeps a file without statistics.
    #[tokio::test]
    async fn skipping_drops_files_that_cannot_match() {
        let files = [
            ("a", Some((0, 5))),
            ("a", Some((10, 20))),
            ("b", Some((10, 20))),
            ("a", None),
        ];
        assert_eq!(
            kept(&files, Some("n >= 10 and p = 'a'")).await,
            Some(vec!["1.parquet".to_string(), "3.parquet".to_string()])
        );
        assert_eq!(kept(&files, None).await, None);
    }

    /// The log truncates a timestamp's max to milliseconds, so a file whose
    /// logged max is `10:00:00.000` can hold `10:00:00.0005`.
    #[tokio::test]
    async fn skipping_allows_for_a_truncated_timestamp_max() {
        let ts = "2024-01-05T10:00:00.000Z";
        let (_dir, table) = log_only_table(
            vec![field("ts", "timestamp", json!({}))],
            json!([]),
            json!({}),
            vec![(
                json!({}),
                Some(json!({"numRecords": 1, "nullCount": {"ts": 0},
                    "minValues": {"ts": ts}, "maxValues": {"ts": ts}})),
            )],
        )
        .await;
        assert_eq!(
            kept_of(&table, Some("ts > timestamp '2024-01-05 10:00:00.0005'")).await,
            Some(vec!["0.parquet".to_string()])
        );
        assert_eq!(
            kept_of(&table, Some("ts >= timestamp '2024-01-05 10:00:00.001'")).await,
            Some(vec![])
        );
    }

    /// A filter whose result can differ between hosts, such as one that
    /// calls `now()`, skips no file, because the hosts could list different
    /// files.  So does a filter that Delta Kernel cannot use, such as a cast
    /// to BOOLEAN, which DataFusion's own pruning gets wrong.
    #[tokio::test]
    async fn skipping_reads_every_file_for_some_filters() {
        let files = [("a", Some((0, 5))), ("a", Some((10, 20)))];
        for filter in [
            "n >= 10 and now() > timestamp '2000-01-01 00:00:00'",
            "cast(n as boolean) = false",
        ] {
            assert_eq!(kept(&files, Some(filter)).await, None, "{filter}");
        }
    }

    /// A filter on a field of a struct skips files by the field's statistics,
    /// in each form of field access.
    #[tokio::test]
    async fn skipping_reads_struct_field_statistics() {
        let st = json!({"name": "st", "nullable": true, "metadata": {}, "type": {"type": "struct",
            "fields": [{"name": "a", "type": "long", "nullable": true, "metadata": {}}]}});
        let file = |min: i64, max: i64| {
            (
                json!({}),
                Some(json!({"numRecords": 2, "nullCount": {"st": {"a": 0}},
                    "minValues": {"st": {"a": min}}, "maxValues": {"st": {"a": max}}})),
            )
        };
        let (_dir, table) = log_only_table(
            vec![st],
            json!([]),
            json!({}),
            vec![file(0, 5), file(10, 20)],
        )
        .await;
        for filter in ["st.a >= 10", "st['a'] >= 10", "get_field(st, 'a') >= 10"] {
            assert_eq!(
                kept_of(&table, Some(filter)).await,
                Some(vec!["1.parquet".to_string()]),
                "{filter}"
            );
        }
    }
}

#[cfg(test)]
mod positional_path_tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use feldera_adapterlib::ConnectorMetadata;
    use feldera_adapterlib::catalog::StagedBuffers;
    use feldera_adapterlib::format::BufferSize;
    use feldera_adapterlib::utils::arrow_layout::has_positional_fields;
    use feldera_types::program_schema::{ColumnType, SqlIdentifier};
    use std::sync::{Arc, Mutex};

    /// Records, for each batch that it receives, whether the batch is marked
    /// for a read by position.
    #[derive(Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<bool>>>);

    impl Recorder {
        fn record(&self, batch: &RecordBatch) -> AnyResult<()> {
            self.0
                .lock()
                .unwrap()
                .push(has_positional_fields(batch.schema_ref()));
            Ok(())
        }
    }

    impl InputBuffer for Recorder {
        fn flush(&mut self) -> AnyResult<()> {
            Ok(())
        }
        fn len(&self) -> BufferSize {
            BufferSize::empty()
        }
        fn hash(&self, _hasher: &mut dyn std::hash::Hasher) {}
        fn take_some(&mut self, _n: usize) -> Option<Box<dyn InputBuffer>> {
            None
        }
    }

    impl ArrowStream for Recorder {
        fn insert(&mut self, data: &RecordBatch, _: &Option<ConnectorMetadata>) -> AnyResult<()> {
            self.record(data)
        }
        fn delete(&mut self, data: &RecordBatch, _: &Option<ConnectorMetadata>) -> AnyResult<()> {
            self.record(data)
        }
        fn insert_with_polarities(
            &mut self,
            data: &RecordBatch,
            _polarities: &[bool],
            _: &Option<ConnectorMetadata>,
        ) -> AnyResult<()> {
            self.record(data)
        }
        fn fork(&self) -> Box<dyn ArrowStream> {
            Box::new(self.clone())
        }
        fn stage(&self, _buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
            unreachable!()
        }
    }

    fn fields() -> Vec<Field> {
        vec![
            Field::new(SqlIdentifier::new("id", false), ColumnType::bigint(false)),
            Field::new(SqlIdentifier::new("name", false), ColumnType::varchar(true)),
        ]
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(columns).unwrap()
    }

    fn ids() -> ArrayRef {
        Arc::new(Int64Array::from(vec![1, 2]))
    }

    fn strings(values: [&str; 2]) -> ArrayRef {
        Arc::new(StringArray::from(values.to_vec()))
    }

    /// Whether `parse_record_batch` gives `batch` to the stream for a read by
    /// position.
    fn read_by_position(batch: RecordBatch, polarity: Polarity) -> bool {
        let mut recorder = Recorder::default();
        let (_, errors) = DeltaTableInputEndpointInner::parse_record_batch(
            batch,
            &polarity,
            &fields(),
            &mut recorder,
        );
        assert!(errors.is_empty(), "{errors:?}");
        let recorded = recorder.0.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        recorded[0]
    }

    /// The connector reads a batch by position when the batch has all the
    /// columns of the table: for inserts and deletes, with the columns in
    /// another order and an extra column, and for a change data batch.
    #[test]
    fn complete_batches_are_read_by_position() {
        let complete = || {
            batch(vec![
                ("extra", ids()),
                ("name", strings(["a", "b"])),
                ("ID", ids()),
            ])
        };
        assert!(read_by_position(complete(), Polarity::Fixed(true)));
        assert!(read_by_position(complete(), Polarity::Fixed(false)));

        let change_data = batch(vec![
            ("id", ids()),
            ("name", strings(["a", "b"])),
            (CHANGE_TYPE_COLUMN, strings(["insert", "delete"])),
        ]);
        assert!(read_by_position(change_data, Polarity::ChangeType));
    }

    /// A batch without a column of the table, which `skip_unused_columns`
    /// produces, is read by position.
    #[test]
    fn a_batch_without_a_column_is_read_by_position() {
        assert!(read_by_position(
            batch(vec![("id", ids())]),
            Polarity::Fixed(true)
        ));
    }
}

#[cfg(test)]
mod chunk_ranges_test {
    use super::chunk_ranges;

    #[test]
    fn chunk_ranges_split() {
        // A group ends when it has both the bytes and the files it needs.
        assert_eq!(
            chunk_ranges(&[5, 5, 5, 5, 5], 10, 1),
            vec![0..2, 2..4, 4..5]
        );
        assert_eq!(chunk_ranges(&[50, 1, 1, 1], 10, 2), vec![0..2, 2..4]);
        // One group when the files are smaller than one group.
        assert_eq!(chunk_ranges(&[1, 1, 1], 1 << 30, 1), vec![0..3]);
        assert!(chunk_ranges(&[], 10, 1).is_empty());
        // Many small files make larger groups, not more groups.
        assert_eq!(chunk_ranges(&[0; 10_000], 0, 1).len(), 1000);
    }
}
