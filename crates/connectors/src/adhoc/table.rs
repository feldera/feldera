use std::borrow::Cow;
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::sync::{Arc, Weak};

use crate::controller::{ConsistentSnapshot, ControllerInner};
use crate::transport::adhoc::AdHocInputEndpoint;
use crate::{DeCollectionHandle, RecordFormat, TransportInputEndpoint};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::Result as DFResult;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{SchemaExt, exec_err, not_impl_err, plan_err};
use datafusion::datasource::TableType;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::{
    RecordBatchReceiverStreamBuilder, RecordBatchStreamAdapter,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use feldera_adapterlib::catalog::SerBatchReader;
use feldera_types::config::{ConnectorConfig, FormatConfig, InputEndpointConfig, TransportConfig};
use feldera_types::program_schema::SqlIdentifier;
use feldera_types::serde_with_context::serde_config::{
    BinaryFormat, DecimalFormat, UuidFormat, VariantFormat,
};
use feldera_types::serde_with_context::{DateFormat, SqlSerdeConfig, TimeFormat, TimestampFormat};
use feldera_types::transport::adhoc::AdHocInputConfig;
use tokio::sync::mpsc::Sender;
use tracing::{Instrument, info_span};
use uuid::Uuid;

pub const fn input_adhoc_arrow_serde_config() -> &'static SqlSerdeConfig {
    &SqlSerdeConfig {
        timestamp_format: TimestampFormat::String("%FT%T%.f"),
        timestamp_tz_format: TimestampFormat::String("%FT%T%.f%Z"),
        time_format: TimeFormat::String("%T"),
        date_format: DateFormat::String("%Y-%m-%d"),
        decimal_format: DecimalFormat::String,
        variant_format: VariantFormat::JsonString,
        binary_format: BinaryFormat::Array,
        uuid_format: UuidFormat::String,
        positional_fields: false,
        absent_columns: None,
    }
}

/// Arrow serde config for encoding result of ad hoc queries.
pub const fn output_adhoc_arrow_serde_config() -> &'static SqlSerdeConfig {
    &SqlSerdeConfig {
        timestamp_format: TimestampFormat::MicrosSinceEpoch,
        timestamp_tz_format: TimestampFormat::MicrosSinceEpoch,
        time_format: TimeFormat::NanosSigned,
        date_format: DateFormat::String("%Y-%m-%d"),
        decimal_format: DecimalFormat::String,
        variant_format: VariantFormat::JsonString,
        binary_format: BinaryFormat::Array,
        // Datafusion doesn't have a builtin UUID type, so we map UUID columns into strings.
        // Alternatively we can use byte array encoding. I tried it and it works, but requires
        // adjusting uuid type encoding in `columntype_to_datatype`.
        uuid_format: UuidFormat::String,
        positional_fields: false,
        absent_columns: None,
    }
}

pub struct AdHocTable {
    // We use a weak reference to avoid a reference cycle.
    // e.g., controller owns datafusion SessionContext, which in turn owns
    // the table somewhere underneath.
    controller: Weak<ControllerInner>,
    input_handle: Option<Box<dyn DeCollectionHandle>>,
    name: SqlIdentifier,
    materialized: bool,
    /// True if the table is indexed.
    ///
    /// When true, table records are stored as values; otherwise, they are stored as keys.
    indexed: bool,
    schema: Arc<Schema>,
}

impl Debug for AdHocTable {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdHocTable")
            .field("controller", &self.controller)
            .field("name", &self.name)
            .field("materialized", &self.materialized)
            .field("schema", &self.schema)
            .finish()
    }
}

impl AdHocTable {
    pub fn new(
        materialized: bool,
        indexed: bool,
        controller: Weak<ControllerInner>,
        input_handle: Option<Box<dyn DeCollectionHandle>>,
        name: SqlIdentifier,
        schema: Arc<Schema>,
    ) -> Self {
        Self {
            materialized,
            indexed,
            controller,
            input_handle,
            name,
            schema,
        }
    }
}

#[async_trait]
impl TableProvider for AdHocTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        if self.input_handle.is_some() {
            TableType::Base
        } else {
            TableType::View
        }
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        // This holds because we don't enable filter push-down for now.
        assert!(filters.is_empty(), "AdHocTable does not support filters");

        // Reject non-materialized sources here, during physical planning,
        // rather than when the scan node is executed. A scan node is executed
        // lazily and only when it sits at (or is eagerly driven from) the root
        // of the physical plan: `SELECT *` executes its scan during stream
        // setup, but `SELECT COUNT(*)` defers the wrapped scan until the first
        // poll — after a `200 OK` status has already been committed. Planning,
        // by contrast, always runs up front for every query shape, so failing
        // here lets the request surface a proper error status to the client.
        if !self.materialized {
            return exec_err!(
                "Tried to SELECT from a non-materialized source. Make sure `{}` is configured as materialized: \
use `with ('materialized' = 'true')` for tables, or `create materialized view` for views",
                self.name
            );
        }

        let projected_schema = if let Some(keep_indices) = projection.as_ref() {
            Arc::new(self.schema.project(keep_indices)?)
        } else {
            self.schema.clone()
        };

        let snapshot: ConsistentSnapshot = state
            .config()
            .get_extension()
            .expect("session should contain consistent snapshot of table data");

        Ok(Arc::new(AdHocQueryExecution::new(
            self.indexed,
            self.schema.clone(),
            projected_schema,
            snapshot
                .get(&self.name)
                .map(|readers| readers.partitions.clone()),
            projection,
        )))
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        overwrite: InsertOp,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        if self
            .schema()
            .logically_equivalent_names_and_types(&input.schema())
            .is_err()
        {
            return plan_err!("Inserting query must have the same schema with the table.");
        }

        if overwrite != InsertOp::Append {
            return not_impl_err!("Overwrite not implemented for AdHocTable yet");
        }

        match &self.input_handle {
            Some(ih) => {
                let sink = Arc::new(AdHocTableSink::new(
                    self.controller.clone(),
                    self.name.clone(),
                    self.schema.clone(),
                    ih.fork(),
                ));
                Ok(Arc::new(DataSinkExec::new(input, sink, None)))
            }
            None => exec_err!(
                "Called insert_into on a view, this is a bug in the feldera ad-hoc query implementation."
            ),
        }
    }
}

struct AdHocTableSink {
    controller: Weak<ControllerInner>,
    name: SqlIdentifier,
    schema: Arc<Schema>,
    collection_handle: Box<dyn DeCollectionHandle>,
}

impl AdHocTableSink {
    fn new(
        controller: Weak<ControllerInner>,
        name: SqlIdentifier,
        schema: Arc<Schema>,
        collection_handle: Box<dyn DeCollectionHandle>,
    ) -> Self {
        Self {
            controller,
            name,
            schema,
            collection_handle,
        }
    }
}

impl Debug for AdHocTableSink {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "AdHocTableSink")
    }
}

impl DisplayAs for AdHocTableSink {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                write!(f, "AdHocTableSink")
            }
        }
    }
}

#[async_trait]
impl DataSink for AdHocTableSink {
    fn metrics(&self) -> Option<MetricsSet> {
        None
    }

    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        _context: &Arc<TaskContext>,
    ) -> datafusion::common::Result<u64> {
        let Some(controller) = self.controller.upgrade() else {
            return Ok(0);
        };

        // Generate endpoint name.
        let endpoint_name = format!("adhoc-ingress-{}-{}", self.name.name(), Uuid::new_v4());

        // Create HTTP endpoint.
        let config = AdHocInputConfig {
            name: endpoint_name.clone(),
        };
        let endpoint = AdHocInputEndpoint::new(config.clone(), Arc::default());

        // Create endpoint config.
        let config = InputEndpointConfig::new(
            self.name.to_string(),
            ConnectorConfig::new(
                TransportConfig::AdHocInput(config),
                Some(FormatConfig {
                    name: Cow::from("parquet"),
                    config: serde_json::Value::Null,
                }),
            ),
        );

        // Connect endpoint.
        let endpoint_id = controller
            .add_input_endpoint(
                &endpoint_name,
                config,
                Some(Box::new(endpoint.clone()) as Box<dyn TransportInputEndpoint>),
                None,
            )
            .map_err(|e| DataFusionError::External(e.into()))?;

        let arrow_inserter = self
            .collection_handle
            .configure_arrow_deserializer(input_adhoc_arrow_serde_config().clone())
            .map_err(|e| DataFusionError::External(e.into()))?;

        // Call endpoint to complete request.
        let result = endpoint
            .complete_request(data, arrow_inserter, &self.schema)
            .instrument(info_span!("adhoc_output"))
            .await
            .map_err(|e| DataFusionError::External(e.into()));
        drop(endpoint);

        // Delete endpoint on completion/error.
        controller.disconnect_input(&endpoint_id);

        result
    }
}

#[derive(Clone)]
struct AdHocQueryExecution {
    indexed: bool,
    table_schema: Arc<Schema>,
    projected_schema: Arc<Schema>,
    readers: Vec<Arc<dyn SerBatchReader>>,
    projection: Option<Vec<usize>>,
    plan_properties: Arc<PlanProperties>,
    children: Vec<Arc<dyn ExecutionPlan>>,
}

impl AdHocQueryExecution {
    fn new(
        indexed: bool,
        table_schema: Arc<Schema>,
        projected_schema: Arc<Schema>,
        readers: Option<Vec<Arc<dyn SerBatchReader>>>,
        projection: Option<&[usize]>,
    ) -> Self {
        // TODO: we could do much better here by encoding our data partitioning schema
        // and using the correct equivalence properties.
        let num_partitions = readers.as_ref().map(|r| r.len()).unwrap_or(1);
        let eq_props = EquivalenceProperties::new(projected_schema.clone());
        let partitioning = Partitioning::UnknownPartitioning(num_partitions);
        let plan_properties = Arc::new(PlanProperties::new(
            eq_props,
            partitioning,
            EmissionType::Both,
            Boundedness::Bounded,
        ));

        Self {
            indexed,
            table_schema,
            projected_schema,
            readers: readers.unwrap_or_default(),
            projection: projection.map(<[usize]>::to_vec),
            plan_properties,
            children: vec![],
        }
    }
}

impl DisplayAs for AdHocQueryExecution {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> fmt::Result {
        write!(f, "AdHocQueryExecution")
    }
}

impl Debug for AdHocQueryExecution {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "AdHocQueryExecution")
    }
}

impl ExecutionPlan for AdHocQueryExecution {
    fn name(&self) -> &str {
        Self::static_name()
    }

    fn static_name() -> &'static str
    where
        Self: Sized,
    {
        "AdHocQueryExecution"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.children.iter().collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            children,
            ..Arc::unwrap_or_clone(self)
        }))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        async fn send_batch(
            tx: &Sender<datafusion::common::Result<RecordBatch>>,
            projection: &Option<Vec<usize>>,
            mut batch: RecordBatch,
        ) -> datafusion::common::Result<()> {
            // Apply projection if necessary, ideally we would be able to do this on the
            // fly in the cursor, but that would require a lot of changes.
            if let Some(keep_indices) = projection {
                batch = batch.project(keep_indices).map_err(|e| {
                    DataFusionError::Execution(format!("Unable to project record batch: {}", e))
                })?;
            }

            tx.send(Ok(batch)).await.map_err(|e| {
                DataFusionError::Execution(format!("Unable to send record batch: {}", e))
            })?;

            Ok(())
        }

        if let Some(batch_reader) = self.readers.get(partition).cloned() {
            let mut builder =
                RecordBatchReceiverStreamBuilder::new(self.projected_schema.clone(), 10);
            // Returns a single batch when the returned stream is polled
            let schema = self.table_schema.clone();
            let tx = builder.tx();
            let projection = self.projection.clone();

            let indexed = self.indexed;
            let max_batch_size = batch_reader.adhoc_batch_rows();

            builder.spawn(async move {
                let mut cursor = batch_reader
                    .cursor(RecordFormat::Parquet(
                        output_adhoc_arrow_serde_config().clone(),
                    ))
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                let mut rows = cursor
                    .arrow_sink(schema)
                    .map_err(|e| DataFusionError::Internal(e.to_string()))?;

                let mut cur_batch_size = 0;

                while cursor.key_valid() {
                    while cursor.val_valid() {
                        let mut w = cursor.weight();

                        if w < 0 {
                            return Err(datafusion::common::DataFusionError::Execution("Unexpected record with negative weight encountered while processing ad-hoc query.".to_string()));
                        }

                        while w != 0 {
                            let result = if indexed {
                                cursor.append_val_to_arrow(rows.as_mut())
                            } else {
                                cursor.append_key_to_arrow(rows.as_mut())
                            };

                            result.map_err(|e| {
                                    DataFusionError::Execution(format!(
                                        "Unable to serialize record to arrow: {}",
                                        e
                                    ))
                                })?;
                            cur_batch_size += 1;
                            w -= 1;

                            if cur_batch_size >= max_batch_size || rows.is_full() {
                                let batch = rows.finish().map_err(|e| {
                                    DataFusionError::Execution(format!(
                                        "Unable to collect rows into a RecordBatch: {}",
                                        e
                                    ))
                                })?;
                                send_batch(&tx, &projection, batch).await?;
                                cur_batch_size = 0;
                            }
                        }
                        cursor.step_val();
                    }
                    cursor.step_key().map_err(|e| {
                        DataFusionError::Execution(format!("Unable to read the next row: {e}"))
                    })?;
                }

                let batch = rows.finish().map_err(|e| {
                    DataFusionError::Execution(format!(
                        "Unable to collect rows into a RecordBatch: {}",
                        e
                    ))
                })?;
                if batch.num_rows() > 0 {
                    send_batch(&tx, &projection, batch).await?;
                }
                Ok(())
            });

            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.projected_schema.clone(),
                builder.build(),
            )))
        } else {
            // We did not find a reader.  There are two causes:
            //
            // - There are no readers at all, because the table has never
            //   received any input, and the circuit has never stepped.
            //
            // - There are some readers but not for every worker, because the
            //   output operator only produces output for one worker.  (It might
            //   not even be our worker, it might be on a different host in
            //   multihost.)
            //
            // In either case, the correct thing to do is to produce an empty
            // batch.
            let fut =
                futures::future::ready(Ok(RecordBatch::new_empty(self.projected_schema.clone())));
            let stream = futures::stream::once(fut);
            Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.projected_schema.clone(),
                stream,
            )))
        }
    }
}

/// Tests of the scan of a table, with rows from an engine.
#[cfg(any(test, feature = "testing"))]
pub mod tests {
    use super::*;
    use crate::format::arrow_ipc::tests::{assorted_relation, sample_rows};
    use crate::format::parquet::{ArrowSchemaOptions, relation_to_arrow_fields};
    use crate::test::{engine_test, rows};
    use datafusion::physical_plan::common::collect;
    use feldera_adapterlib::test::{ConnectorTestEngine, Updates, ZSet};
    use feldera_storage::tokio::TOKIO;

    /// A table with more text than one Arrow array holds safely becomes several batches, although
    /// a batch has room for more rows.
    #[engine_test]
    pub fn long_texts_become_several_batches(engine: &dyn ConnectorTestEngine) {
        let relation = assorted_relation();
        let rows = rows::with_long_texts(&sample_rows(&relation, "id", 160), "nAmE");
        let weights = vec![1; rows.num_rows()];
        let table = engine.output_batch(&relation, &rows, &weights).unwrap();
        let fields = relation_to_arrow_fields(&relation.fields, ArrowSchemaOptions::new(false));
        let schema = Arc::new(Schema::new(fields));
        let scan = AdHocQueryExecution::new(false, schema.clone(), schema, Some(vec![table]), None);
        let batches = TOKIO.block_on(async {
            let stream = scan.execute(0, Arc::new(TaskContext::default())).unwrap();
            collect(stream).await.unwrap()
        });
        let counts: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        rows::check_byte_limit(&counts, rows.num_rows());

        let mut read = ZSet::empty(rows.schema()).unwrap();
        for batch in batches {
            let weights = vec![1; batch.num_rows()];
            let batch = Updates::new(batch, weights).unwrap();
            read.add(&batch.zset().unwrap()).unwrap();
        }
        assert_eq!(read, Updates::new(rows, weights).unwrap().zset().unwrap());
    }
}
