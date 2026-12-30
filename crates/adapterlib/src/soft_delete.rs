//! Soft deletes: ingest deletions as insertions.
//!
//! An input connector configured with `soft_delete` pushes every record it
//! receives to the table as an insertion, including records that the input
//! stream marks as deleted, and reports the original polarity of each record in
//! the [`IS_DELETE_ATTRIBUTE`] metadata attribute.  The table then contains the
//! entire history of the input stream instead of tracking its current contents.
//!
//! The transformation wraps the input handle of the table, so it applies to
//! every data format and to integrated connectors alike:
//!
//! ```text
//! transport → parser → SoftDeleteStream → table
//! ```

use std::hash::Hasher;

use crate::catalog::StagedBuffers;
use anyhow::{Result as AnyResult, bail};
#[cfg(feature = "with-avro")]
use apache_avro::{Schema as AvroSchema, types::Value as AvroValue};
use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use feldera_types::serde_with_context::SqlSerdeConfig;
use feldera_types::variant::VariantValue;

use crate::ConnectorMetadata;
use crate::catalog::{ArrowStream, DeCollectionHandle, DeCollectionStream, RecordFormat};
#[cfg(feature = "with-avro")]
use crate::catalog::{AvroSchemaRefs, AvroStream};
use crate::errors::controller::ControllerError;
use crate::format::{BufferSize, InputBuffer};
use crate::transport::Resume;

/// Metadata attribute that reports the original polarity of a record ingested
/// by a connector with soft deletes enabled: `true` for a deleted record,
/// absent for an inserted one.
pub const IS_DELETE_ATTRIBUTE: &str = "is_delete";

/// Builds the record metadata that a soft-delete connector attaches to a
/// deleted record: the metadata produced by the connector and the parser plus
/// `is_delete: true`.
struct DeleteMetadata {
    /// Metadata for a connector that reports no attributes of its own.
    without_attributes: ConnectorMetadata,

    /// The most recent (connector metadata, extended metadata) pair.
    ///
    /// A connector attaches the same metadata to all records of an input
    /// message, so caching the last result means one allocation per message
    /// rather than one per deleted record.  The cache holds on to the connector
    /// metadata it was computed from, which keeps that allocation alive and the
    /// pointer comparison in [`Self::extend`] meaningful.
    last: Option<(ConnectorMetadata, ConnectorMetadata)>,
}

impl DeleteMetadata {
    fn new() -> Self {
        let mut without_attributes = ConnectorMetadata::new();
        without_attributes.insert(IS_DELETE_ATTRIBUTE, VariantValue::Boolean(true));
        Self {
            without_attributes,
            last: None,
        }
    }

    /// Returns `metadata` extended with `is_delete: true`.
    fn extend(&mut self, metadata: &Option<ConnectorMetadata>) -> Option<ConnectorMetadata> {
        let Some(attributes) = metadata else {
            return Some(self.without_attributes.clone());
        };
        if let Some((cached, extended)) = &self.last
            && cached.ptr_eq(attributes)
        {
            return Some(extended.clone());
        }
        let mut extended = attributes.clone();
        extended.insert(IS_DELETE_ATTRIBUTE, VariantValue::Boolean(true));
        self.last = Some((attributes.clone(), extended.clone()));
        Some(extended)
    }
}

/// Wraps the input handle of a table, turning the deletions pushed by one
/// connector into insertions.  See the [module documentation](self).
pub struct SoftDeleteHandle {
    inner: Box<dyn DeCollectionHandle>,
}

impl SoftDeleteHandle {
    pub fn new(inner: Box<dyn DeCollectionHandle>) -> Self {
        Self { inner }
    }
}

impl DeCollectionHandle for SoftDeleteHandle {
    fn configure_deserializer(
        &self,
        record_format: RecordFormat,
    ) -> Result<Box<dyn DeCollectionStream>, ControllerError> {
        Ok(Box::new(SoftDeleteStream::new(
            self.inner.configure_deserializer(record_format)?,
        )))
    }

    fn configure_arrow_deserializer(
        &self,
        config: SqlSerdeConfig,
    ) -> Result<Box<dyn ArrowStream>, ControllerError> {
        Ok(Box::new(SoftDeleteArrowStream::new(
            self.inner.configure_arrow_deserializer(config)?,
        )))
    }

    #[cfg(feature = "with-avro")]
    fn configure_avro_deserializer(&self) -> Result<Box<dyn AvroStream>, ControllerError> {
        Ok(Box::new(SoftDeleteAvroStream::new(
            self.inner.configure_avro_deserializer()?,
        )))
    }

    fn fork(&self) -> Box<dyn DeCollectionHandle> {
        Box::new(Self::new(self.inner.fork()))
    }

    fn connector_handle(&self, endpoint_name: &str) -> Box<dyn DeCollectionHandle> {
        Box::new(Self::new(self.inner.connector_handle(endpoint_name)))
    }

    fn flushed(&self, records: u64, resume: Option<&Resume>) -> AnyResult<()> {
        self.inner.flushed(records, resume)
    }
}

/// [`DeCollectionStream`] that ingests deletions as insertions.
struct SoftDeleteStream {
    inner: Box<dyn DeCollectionStream>,
    metadata: DeleteMetadata,
}

impl SoftDeleteStream {
    fn new(inner: Box<dyn DeCollectionStream>) -> Self {
        Self {
            inner,
            metadata: DeleteMetadata::new(),
        }
    }
}

impl DeCollectionStream for SoftDeleteStream {
    fn insert(&mut self, data: &[u8], metadata: &Option<ConnectorMetadata>) -> AnyResult<()> {
        self.inner.insert(data, metadata)
    }

    fn delete(&mut self, data: &[u8], metadata: &Option<ConnectorMetadata>) -> AnyResult<()> {
        let metadata = self.metadata.extend(metadata);
        self.inner.insert(data, &metadata)
    }

    fn update(&mut self, data: &[u8], metadata: &Option<ConnectorMetadata>) -> AnyResult<()> {
        self.inner.update(data, metadata)
    }

    fn reserve(&mut self, reservation: usize) {
        self.inner.reserve(reservation)
    }

    fn truncate(&mut self, len: usize) {
        self.inner.truncate(len)
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.inner.stage(buffers)
    }

    fn fork(&self) -> Box<dyn DeCollectionStream> {
        Box::new(Self::new(self.inner.fork()))
    }
}

impl InputBuffer for SoftDeleteStream {
    fn flush(&mut self) -> AnyResult<()> {
        self.inner.flush()
    }

    fn len(&self) -> BufferSize {
        self.inner.len()
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        self.inner.hash(hasher)
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        self.inner.take_some(n)
    }
}

/// [`ArrowStream`] that ingests deletions as insertions.
struct SoftDeleteArrowStream {
    inner: Box<dyn ArrowStream>,
    metadata: DeleteMetadata,
}

impl SoftDeleteArrowStream {
    fn new(inner: Box<dyn ArrowStream>) -> Self {
        Self {
            inner,
            metadata: DeleteMetadata::new(),
        }
    }
}

impl ArrowStream for SoftDeleteArrowStream {
    fn insert(
        &mut self,
        data: &RecordBatch,
        metadata: &Option<ConnectorMetadata>,
    ) -> AnyResult<()> {
        self.inner.insert(data, metadata)
    }

    fn delete(
        &mut self,
        data: &RecordBatch,
        metadata: &Option<ConnectorMetadata>,
    ) -> AnyResult<()> {
        let metadata = self.metadata.extend(metadata);
        self.inner.insert(data, &metadata)
    }

    fn insert_with_polarities(
        &mut self,
        data: &RecordBatch,
        polarities: &[bool],
        metadata: &Option<ConnectorMetadata>,
    ) -> AnyResult<()> {
        if polarities.len() != data.num_rows() {
            bail!(
                "insert_with_polarities: RecordBatch contains {} records, but 'polarities' array has length {}",
                data.num_rows(),
                polarities.len()
            );
        }

        let deleted = polarities.iter().filter(|polarity| !**polarity).count();
        if deleted == 0 {
            return self.inner.insert(data, metadata);
        }
        if deleted == polarities.len() {
            let metadata = self.metadata.extend(metadata);
            return self.inner.insert(data, &metadata);
        }

        // Inserted and deleted records in the batch need different metadata,
        // but metadata applies to an entire batch, so split the batch in two.
        // Splitting reorders the records of the batch, which is harmless: a
        // table with soft deletes cannot have a primary key, so its updates
        // commute.
        let inserted_mask = BooleanArray::from(polarities.to_vec());
        let deleted_mask = BooleanArray::from(
            polarities
                .iter()
                .map(|polarity| !polarity)
                .collect::<Vec<_>>(),
        );

        self.inner
            .insert(&filter_record_batch(data, &inserted_mask)?, metadata)?;

        let metadata = self.metadata.extend(metadata);
        self.inner
            .insert(&filter_record_batch(data, &deleted_mask)?, &metadata)
    }

    fn fork(&self) -> Box<dyn ArrowStream> {
        Box::new(Self::new(self.inner.fork()))
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.inner.stage(buffers)
    }
}

impl InputBuffer for SoftDeleteArrowStream {
    fn flush(&mut self) -> AnyResult<()> {
        self.inner.flush()
    }

    fn len(&self) -> BufferSize {
        self.inner.len()
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        self.inner.hash(hasher)
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        self.inner.take_some(n)
    }
}

/// [`AvroStream`] that ingests deletions as insertions.
#[cfg(feature = "with-avro")]
struct SoftDeleteAvroStream {
    inner: Box<dyn AvroStream>,
    metadata: DeleteMetadata,
}

#[cfg(feature = "with-avro")]
impl SoftDeleteAvroStream {
    fn new(inner: Box<dyn AvroStream>) -> Self {
        Self {
            inner,
            metadata: DeleteMetadata::new(),
        }
    }
}

#[cfg(feature = "with-avro")]
impl AvroStream for SoftDeleteAvroStream {
    fn configure_schema(&mut self, schema: &AvroSchema, refs: &AvroSchemaRefs) -> AnyResult<()> {
        self.inner.configure_schema(schema, refs)
    }

    fn insert(
        &mut self,
        data: &AvroValue,
        n_bytes: usize,
        metadata: &Option<ConnectorMetadata>,
    ) -> AnyResult<()> {
        self.inner.insert(data, n_bytes, metadata)
    }

    fn delete(
        &mut self,
        data: &AvroValue,
        n_bytes: usize,
        metadata: &Option<ConnectorMetadata>,
    ) -> AnyResult<()> {
        let metadata = self.metadata.extend(metadata);
        self.inner.insert(data, n_bytes, &metadata)
    }

    fn fork(&self) -> Box<dyn AvroStream> {
        Box::new(Self::new(self.inner.fork()))
    }

    fn stage(&self, buffers: Vec<Box<dyn InputBuffer>>) -> Box<dyn StagedBuffers> {
        self.inner.stage(buffers)
    }
}

#[cfg(feature = "with-avro")]
impl InputBuffer for SoftDeleteAvroStream {
    fn flush(&mut self) -> AnyResult<()> {
        self.inner.flush()
    }

    fn len(&self) -> BufferSize {
        self.inner.len()
    }

    fn hash(&self, hasher: &mut dyn Hasher) {
        self.inner.hash(hasher)
    }

    fn take_some(&mut self, n: usize) -> Option<Box<dyn InputBuffer>> {
        self.inner.take_some(n)
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod test {
    use std::sync::{Arc, Mutex};

    use super::{DeleteMetadata, IS_DELETE_ATTRIBUTE, SoftDeleteHandle};
    use crate::ConnectorMetadata;
    #[cfg(feature = "with-avro")]
    use crate::catalog::AvroStream;
    use crate::catalog::{ArrowStream, DeCollectionHandle, DeCollectionStream, RecordFormat};
    use crate::errors::controller::ControllerError;
    use crate::transport::Resume;
    use anyhow::Result as AnyResult;
    use feldera_types::serde_with_context::SqlSerdeConfig;
    use feldera_types::variant::VariantValue;
    use serde_json::{Value as JsonValue, json};

    /// One flush report: the connector that the handle belongs to, the records, and the
    /// position to resume from.
    type Report = (Option<String>, u64, Option<JsonValue>);

    /// A handle of an engine that keeps its connectors apart: it records the flush reports
    /// that its connectors' handles receive, and how often it is forked.
    #[derive(Clone, Default)]
    struct Recorded {
        /// The connector that the handle belongs to; `None` for the table's own handle.
        connector: Option<String>,
        reports: Arc<Mutex<Vec<Report>>>,
        forks: Arc<Mutex<usize>>,
        /// Whether the engine cannot take a flush report.
        refuses_reports: bool,
    }

    impl DeCollectionHandle for Recorded {
        fn configure_deserializer(
            &self,
            _record_format: RecordFormat,
        ) -> Result<Box<dyn DeCollectionStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        fn configure_arrow_deserializer(
            &self,
            _config: SqlSerdeConfig,
        ) -> Result<Box<dyn ArrowStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        #[cfg(feature = "with-avro")]
        fn configure_avro_deserializer(&self) -> Result<Box<dyn AvroStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        fn fork(&self) -> Box<dyn DeCollectionHandle> {
            *self.forks.lock().unwrap() += 1;
            Box::new(self.clone())
        }

        fn connector_handle(&self, endpoint_name: &str) -> Box<dyn DeCollectionHandle> {
            Box::new(Recorded {
                connector: Some(endpoint_name.to_string()),
                ..self.clone()
            })
        }

        fn flushed(&self, records: u64, resume: Option<&Resume>) -> AnyResult<()> {
            if self.refuses_reports {
                anyhow::bail!("the engine cannot take the report");
            }
            let seek = resume.and_then(Resume::seek).cloned();
            let report = (self.connector.clone(), records, seek);
            self.reports.lock().unwrap().push(report);
            Ok(())
        }
    }

    /// A handle of an engine that does not tell its connectors apart: it implements only
    /// what it must.
    struct Plain(Arc<Mutex<usize>>);

    impl DeCollectionHandle for Plain {
        fn configure_deserializer(
            &self,
            _record_format: RecordFormat,
        ) -> Result<Box<dyn DeCollectionStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        fn configure_arrow_deserializer(
            &self,
            _config: SqlSerdeConfig,
        ) -> Result<Box<dyn ArrowStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        #[cfg(feature = "with-avro")]
        fn configure_avro_deserializer(&self) -> Result<Box<dyn AvroStream>, ControllerError> {
            unimplemented!("the tests push no records")
        }

        fn fork(&self) -> Box<dyn DeCollectionHandle> {
            *self.0.lock().unwrap() += 1;
            Box::new(Plain(self.0.clone()))
        }
    }

    /// A connector with soft deletes feeds its table through the engine's handle of that
    /// connector: the flush reports of the wrapped handle, and of its forks, reach it with
    /// their records and their positions.
    #[test]
    fn flush_reports_reach_the_connectors_handle() {
        let table = Recorded::default();
        let reports = table.reports.clone();
        let connector = SoftDeleteHandle::new(Box::new(table)).connector_handle("orders_in");

        let position = Resume::Seek {
            seek: json!({"offset": 7}),
        };
        connector.flushed(3, Some(&position)).unwrap();
        connector.fork().flushed(2, None).unwrap();
        connector.flushed(1, Some(&Resume::Barrier)).unwrap();

        let orders_in = || Some("orders_in".to_string());
        assert_eq!(
            *reports.lock().unwrap(),
            vec![
                (orders_in(), 3, Some(json!({"offset": 7}))),
                (orders_in(), 2, None),
                (orders_in(), 1, None),
            ]
        );
    }

    /// By default, a connector's handle is a fork of the table's handle, and a flush report
    /// does nothing.
    #[test]
    fn a_connectors_handle_is_a_fork_by_default() {
        let forks = Arc::new(Mutex::new(0));
        let table = Plain(forks.clone());
        let connector = table.connector_handle("orders_in");
        assert_eq!(*forks.lock().unwrap(), 1);
        connector.flushed(3, None).unwrap();
        assert_eq!(*forks.lock().unwrap(), 1);
    }

    /// A flush report that the engine cannot take fails at the connector's handle, so the
    /// controller can fail the connector.
    #[test]
    fn a_refused_flush_report_fails_at_the_connectors_handle() {
        let table = Recorded {
            refuses_reports: true,
            ..Recorded::default()
        };
        let connector = SoftDeleteHandle::new(Box::new(table)).connector_handle("orders_in");
        let error = connector.flushed(3, None).unwrap_err();
        assert_eq!(error.to_string(), "the engine cannot take the report");
    }

    fn is_delete(metadata: &Option<ConnectorMetadata>) -> Option<&VariantValue> {
        metadata.as_ref().unwrap().get_by_name(IS_DELETE_ATTRIBUTE)
    }

    /// A connector that reports no metadata of its own still reports the
    /// polarity of a deleted record.
    #[test]
    fn extends_absent_metadata() {
        let mut delete_metadata = DeleteMetadata::new();

        let extended = delete_metadata.extend(&None);
        assert_eq!(is_delete(&extended), Some(&VariantValue::Boolean(true)));
    }

    /// Extending metadata preserves the attributes reported by the connector.
    #[test]
    fn preserves_connector_attributes() {
        let mut connector_metadata = ConnectorMetadata::new();
        connector_metadata.insert("kafka_offset", VariantValue::Int64(17));
        let metadata = Some(connector_metadata);

        let mut delete_metadata = DeleteMetadata::new();
        let extended = delete_metadata.extend(&metadata);

        assert_eq!(is_delete(&extended), Some(&VariantValue::Boolean(true)));
        assert_eq!(
            extended.as_ref().unwrap().get_by_name("kafka_offset"),
            Some(&VariantValue::Int64(17))
        );

        // The connector metadata itself is unchanged: an inserted record that
        // shares it must not report a polarity.
        assert_eq!(
            is_delete(&metadata),
            None,
            "extending metadata must not modify the connector's copy"
        );
    }

    /// All records of a message share one metadata object, so extending it
    /// repeatedly returns the cached result rather than a fresh allocation.
    #[test]
    fn caches_the_last_result() {
        let mut connector_metadata = ConnectorMetadata::new();
        connector_metadata.insert("topic", VariantValue::String("events".into()));
        let metadata = Some(connector_metadata);

        let mut delete_metadata = DeleteMetadata::new();
        let first = delete_metadata.extend(&metadata).unwrap();
        let second = delete_metadata.extend(&metadata).unwrap();
        assert!(
            first.ptr_eq(&second),
            "repeated calls must reuse one allocation"
        );

        // A different metadata object invalidates the cache.
        let other = Some(ConnectorMetadata::new());
        let extended = delete_metadata.extend(&other);
        assert_eq!(is_delete(&extended), Some(&VariantValue::Boolean(true)));
        assert_eq!(extended.as_ref().unwrap().get_by_name("topic"), None);
    }
}
