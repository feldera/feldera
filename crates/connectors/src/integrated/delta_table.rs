mod bounded_upload;
mod deletion_vector;
mod field_id_adapter;
pub(crate) mod input;
pub(crate) mod merge;
pub(crate) mod output;

pub use output::delta_output_serde_config;

#[cfg(any(test, feature = "testing"))]
pub mod test;

use arrow::datatypes::{
    DataType as ArrowDataType, Field as ArrowField, FieldRef, Schema as ArrowSchema, SchemaRef,
};
use feldera_adapterlib::diagnostic::ConnectorDiagnostic;
use feldera_types::display_url::{text_without_url, url_without_credentials};
use feldera_types::library_error::LibraryError;
use feldera_types::secret_redaction::SecretRedactor;
use feldera_types::serde_with_context::serde_config::{DecimalFormat, UuidFormat};
use feldera_types::serde_with_context::{DateFormat, SqlSerdeConfig, TimestampFormat};
pub use input::DeltaTableInputEndpoint;
pub use output::DeltaTableWriter;
use std::fmt::{Debug, Display, Formatter, Result as FmtResult};
use std::sync::{Arc, Once};

fn diagnostic(error: anyhow::Error, redactor: &SecretRedactor) -> ConnectorDiagnostic {
    ConnectorDiagnostic::from_library(&LibraryError::from(error), redactor)
}

/// Error classification for Delta table write operations.
///
/// Separates deterministic failures (which will recur on every attempt) from
/// transient I/O failures (which may succeed on retry).
pub(crate) enum WriteError {
    /// Data-dependent error that will recur identically on retry.
    /// Examples: non-unique keys, schema mismatches, serialization failures.
    Deterministic(anyhow::Error),
    /// Transient I/O error that may resolve on retry.
    /// Examples: object store timeouts, network failures.
    Transient(anyhow::Error),
}

/// Names the classification, which is what a failing test needs to see.
impl Debug for WriteError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let (label, e) = match self {
            WriteError::Deterministic(e) => ("deterministic: ", e),
            WriteError::Transient(e) => ("transient: ", e),
        };
        f.write_str(label)?;
        Debug::fmt(e, f)
    }
}

/// Delegates rather than reformatting, so `{:#}` still reaches anyhow and prints the chain.
impl Display for WriteError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            WriteError::Deterministic(e) | WriteError::Transient(e) => Display::fmt(e, f),
        }
    }
}

#[cfg(test)]
mod write_error_test {
    use super::WriteError;
    use anyhow::{Context, anyhow};

    /// `{:#}` must reach anyhow, or the cause of a failed write never leaves the connector.
    #[test]
    fn the_alternate_form_still_prints_the_chain() {
        let e = WriteError::Transient(
            Err::<(), _>(anyhow!("the socket closed"))
                .context("while writing a deletion vector")
                .unwrap_err(),
        );

        let rendered = format!("{e:#}");
        assert!(
            rendered.contains("while writing a deletion vector"),
            "{rendered}"
        );
        assert!(rendered.contains("the socket closed"), "{rendered}");
        // Plain `{}` is anyhow's own top-level rendering, not the whole chain.
        assert_eq!(format!("{e}"), "while writing a deletion vector");
    }
}

/// The view counterpart of a string or binary type, or `None` for every other
/// type.
fn view_counterpart(data_type: &ArrowDataType) -> Option<ArrowDataType> {
    match data_type {
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 => Some(ArrowDataType::Utf8View),
        ArrowDataType::Binary | ArrowDataType::LargeBinary => Some(ArrowDataType::BinaryView),
        _ => None,
    }
}

/// `data_type` with every string and binary type it contains, at any depth,
/// replaced by its view counterpart. Other types carry over unchanged.
fn view_data_type(data_type: &ArrowDataType) -> ArrowDataType {
    if let Some(view) = view_counterpart(data_type) {
        return view;
    }
    match data_type {
        ArrowDataType::Struct(fields) => {
            ArrowDataType::Struct(fields.iter().map(view_field).collect())
        }
        ArrowDataType::List(field) => ArrowDataType::List(view_field(field)),
        ArrowDataType::LargeList(field) => ArrowDataType::LargeList(view_field(field)),
        ArrowDataType::FixedSizeList(field, len) => {
            ArrowDataType::FixedSizeList(view_field(field), *len)
        }
        ArrowDataType::Map(field, sorted) => ArrowDataType::Map(view_field(field), *sorted),
        other => other.clone(),
    }
}

/// [`view_data_type`] applied to `field`, keeping its name, nullability and
/// metadata. The Parquet reader validates a supplied schema field by field, so
/// everything but the type must match what it would have produced.
fn view_field(field: &FieldRef) -> FieldRef {
    Arc::new(
        ArrowField::new(
            field.name(),
            view_data_type(field.data_type()),
            field.is_nullable(),
        )
        .with_metadata(field.metadata().clone()),
    )
}

/// An Arrow schema where every string and binary column, at
/// any depth, read as a view type.
///
/// A `Utf8`/`Binary` array addresses its values with 32-bit offsets, so one
/// decoded batch cannot hold more than 2 GiB of a single column, and the reader
/// fails with "index overflow decoding byte array" when a batch would. A view
/// array spreads values over several buffers and has no such ceiling. It is also
/// far cheaper for dictionary-encoded data: the decoder references the
/// dictionary page's buffers rather than copying each repeat, so a value
/// repeated across a batch costs one copy plus a 16-byte view per row.
///
/// The type exists to ensure that a schema that skipped the rewrite cannot reach a
/// reader.
///
/// Note: the initial snapshot needs none of this. It reads through delta-rs's
/// table provider, which asks for view types itself: `DeltaScanConfig::new`
/// hard-codes `schema_force_view_types` rather than reading it from the
/// session, so its string columns are `Utf8View` whatever the session says.
/// Between that and this type, no read path in the connector decodes 32-bit
/// strings.
#[derive(Clone, Debug)]
pub(super) struct ReadSchema(SchemaRef);

impl ReadSchema {
    pub(super) fn new(schema: &ArrowSchema) -> Self {
        Self(Arc::new(
            ArrowSchema::new(
                schema
                    .fields()
                    .iter()
                    .map(view_field)
                    .collect::<Vec<FieldRef>>(),
            )
            .with_metadata(schema.metadata().clone()),
        ))
    }

    pub(super) fn schema(&self) -> &SchemaRef {
        &self.0
    }
}

static REGISTER_STORAGE_HANDLERS: Once = Once::new();

/// Register url handlers, so URL's like `s3://...` are recognized.
///
/// Runs initialization at most once per process.
pub fn register_storage_handlers() {
    REGISTER_STORAGE_HANDLERS.call_once(|| {
        deltalake::aws::register_handlers(None);
        deltalake::azure::register_handlers(None);
        deltalake::gcp::register_handlers(None);
        deltalake::unity_catalog::register_handlers(None);
    });
}

pub fn delta_input_serde_config() -> SqlSerdeConfig {
    SqlSerdeConfig::default()
        // Delta specifies microseconds, but a Parquet file can also hold
        // nanoseconds, and `serde_arrow` gives the raw integer without its unit.
        // The connector converts each batch with `timestamps_to_micros` and
        // checks at startup that every TIMESTAMP column is an Arrow timestamp
        // or a string. Formatting each value to a string and parsing it back,
        // as before, cost a large part of the parse time. A string column is
        // parsed with the format that all columns went through before.
        .with_timestamp_format(TimestampFormat::MicrosSinceEpochOrString(
            "%Y-%m-%dT%H:%M:%S%.f%Z",
        ))
        .with_date_format(DateFormat::DaysSinceEpoch)
        // `order_columns` gives a decimal as its significand when the scale
        // matches; otherwise `serde_arrow` gives it as a string.
        .with_decimal_format(DecimalFormat::I128)
        // DeltaLake doesn't have a native UUID type. We assume that UUID
        // is represented as a string. If a different representation is used, the user
        // will have to deserialize into VARBINARY first. Alternatively, we can make
        // this configurable.
        .with_uuid_format(UuidFormat::String)
}

/// `what` for the table at `uri`, with the error `error` of a library call.
/// Both are shown without credentials: the library repeats the URI it was
/// given in its own message.
pub(crate) fn table_error_text(what: &str, uri: &str, error: &str) -> String {
    format!(
        "{what} '{}': {}",
        url_without_credentials(uri),
        text_without_url(error, uri)
    )
}

#[cfg(test)]
mod table_error_tests {
    use super::table_error_text;
    use deltalake::table::builder::ensure_table_uri;

    /// The error of a rejected URI repeats the URI; neither copy keeps the
    /// credentials.
    #[test]
    fn rejected_uri_error_omits_the_credentials() {
        let uri = "s3://ak:secret-key@bucket:not-a-port/table?X-Amz-Signature=sig";
        let error = ensure_table_uri(uri).expect_err("the port is not a number");
        let text = table_error_text("invalid Delta table uri", uri, &error.to_string());
        assert!(!text.contains("secret-key"), "credentials in error: {text}");
        assert!(!text.contains("sig"), "signature in error: {text}");
        assert!(text.starts_with("invalid Delta table uri '"), "{text}");
    }

    /// delta-rs prints the URI it parsed, with the path normalized.
    #[test]
    fn normalized_uri_in_error_omits_the_credentials() {
        let uri = "s3://ak:secret-key@bucket/table?X-Amz-Signature=sig";
        let normalized = ensure_table_uri(uri).unwrap().to_string();
        assert_ne!(normalized, uri);
        let text = table_error_text(
            "open",
            uri,
            &format!("Invalid table location: {normalized}"),
        );
        assert!(!text.contains("secret-key"), "{text}");
        assert!(!text.contains("sig"), "{text}");
    }
}
