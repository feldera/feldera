use feldera_types::config::StorageBackendConfig;
use object_store::Error as ObjectStoreError;
use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};
use std::io::ErrorKind;
use std::num::NonZeroI32;
use std::path::PathBuf;
use thiserror::Error;
use uuid::Uuid;

/// An error that can occur when using the storage backend.
#[derive(Clone, Error, Debug, Serialize)]
pub enum StorageError {
    /// I/O error.
    #[error("{}: {operation} failed: {kind}", path.as_ref().map_or("(unknown file)", |path| path.as_str()))]
    #[serde(serialize_with = "serialize_io_error")]
    StdIo {
        kind: ErrorKind,
        operation: &'static str,
        path: Option<String>,
        /// The OS error number, if the error came from the OS.  It is
        /// `NonZeroI32` to keep `StorageError` small.
        os_error: Option<NonZeroI32>,
    },

    /// A process already locked the provided storage directory.
    ///
    /// If this is not expected, please remove the lock file manually, after verifying
    /// that the process with the given PID no longer exists.
    #[error("A process with PID {0} is already using the storage directory {1:?}.")]
    StorageLocked(u32, PathBuf),

    /// Unknown checkpoint specified in configuration.
    #[error("Couldn't find the specified checkpoint ({0:?}).")]
    CheckpointNotFound(Uuid),

    /// The operator wasn't assigned a persistent ID when the circuit was constructed.
    #[error("Internal error: operator {0} has not been assigned a persistent id.")]
    NoPersistentId(String),

    /// Cannot perform operation because storage is not enabled.
    #[error("Cannot perform operation because storage is not enabled.")]
    StorageDisabled,
    /// Error while creating a batch key filter.
    #[error("Failed to serialize/deserialize batch key filter.")]
    BloomFilter,

    /// Error while serializing a roaring bitmap batch key filter.
    #[error("Failed to serialize roaring bitmap batch key filter.")]
    RoaringBitmapFilter,

    /// Path is not valid in storage.
    ///
    /// Storage paths may not be absolute, may not start with a drive letter (on
    /// Windows), and may not contain `.` or `..` components.
    #[error("Path is not valid in storage: {}", .0.display())]
    InvalidPath(PathBuf),

    /// Unable to parse URL.
    #[error("Unable to parse URL {0:?}")]
    InvalidURL(String),

    /// Error accessing object store.
    #[error("Error accessing object store: {message}")]
    #[serde(serialize_with = "serialize_object_store_error")]
    ObjectStore { kind: ErrorKind, message: String },

    /// The requested storage backend is not available.
    #[error(
        "The requested storage backend ({0:?}) is not available in the open-source version of feldera"
    )]
    BackendNotSupported(Box<StorageBackendConfig>),

    /// The requested storage backend ({backend}) cannot be configured with {}.
    #[error("The requested storage backend ({backend}) cannot be configured with {config:?}.")]
    InvalidBackendConfig {
        backend: String,
        config: Box<StorageBackendConfig>,
    },

    #[error("Error deserializing JSON: {0}")]
    JsonError(String),
}

impl From<ObjectStoreError> for StorageError {
    fn from(value: ObjectStoreError) -> Self {
        let kind = match value {
            ObjectStoreError::NotFound { .. } => ErrorKind::NotFound,
            ObjectStoreError::NotSupported { .. } => ErrorKind::Unsupported,
            ObjectStoreError::AlreadyExists { .. } => ErrorKind::AlreadyExists,
            ObjectStoreError::NotImplemented { .. } => ErrorKind::Unsupported,
            ObjectStoreError::PermissionDenied { .. }
            | ObjectStoreError::Unauthenticated { .. } => ErrorKind::PermissionDenied,
            ObjectStoreError::InvalidPath { .. } => {
                // Should be `ErrorKind::InvalidFilename` (once stabilized).
                ErrorKind::Other
            }
            ObjectStoreError::Generic { .. }
            | ObjectStoreError::JoinError { .. }
            | ObjectStoreError::Precondition { .. }
            | ObjectStoreError::NotModified { .. }
            | ObjectStoreError::UnknownConfigurationKey { .. }
            | _ => ErrorKind::Other,
        };
        Self::ObjectStore {
            kind,
            message: value.to_string(),
        }
    }
}

fn serialize_io_error<S>(
    kind: &ErrorKind,
    operation: &str,
    path: &Option<String>,
    _os_error: &Option<NonZeroI32>,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("IOError", 3)?;
    ser.serialize_field("kind", &kind.to_string())?;
    ser.serialize_field("operation", operation)?;
    ser.serialize_field("path", &path)?;
    ser.end()
}

fn serialize_object_store_error<S>(
    kind: &ErrorKind,
    message: &String,
    serializer: S,
) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut ser = serializer.serialize_struct("ObjectStoreError", 2)?;
    ser.serialize_field("kind", &kind.to_string())?;
    ser.serialize_field("message", message)?;
    ser.end()
}

impl StorageError {
    /// Returns an error of `kind` that did not come from the OS.
    pub fn stdio(kind: ErrorKind, operation: &'static str, path: impl ToString) -> Self {
        Self::StdIo {
            kind,
            operation,
            path: Some(path.to_string()),
            os_error: None,
        }
    }

    /// Returns an error for `error`, which keeps its OS error number.
    pub fn io(error: &std::io::Error, operation: &'static str, path: impl ToString) -> Self {
        Self::StdIo {
            kind: error.kind(),
            operation,
            path: Some(path.to_string()),
            os_error: error.raw_os_error().and_then(NonZeroI32::new),
        }
    }

    /// Returns the OS error number, if this error came from the OS.
    pub fn os_error(&self) -> Option<i32> {
        match self {
            StorageError::StdIo { os_error, .. } => os_error.map(NonZeroI32::get),
            _ => None,
        }
    }

    pub fn kind(&self) -> ErrorKind {
        match self {
            StorageError::StdIo { kind, .. } => *kind,
            StorageError::StorageLocked(..) => ErrorKind::ResourceBusy,
            StorageError::NoPersistentId(_) => ErrorKind::Other,
            StorageError::CheckpointNotFound(_) => ErrorKind::NotFound,
            StorageError::StorageDisabled => ErrorKind::Other,
            StorageError::BloomFilter | StorageError::RoaringBitmapFilter => ErrorKind::Other,
            StorageError::InvalidPath(_) => ErrorKind::Other,
            StorageError::InvalidURL(_) => ErrorKind::Other,
            StorageError::ObjectStore { kind, .. } => *kind,
            StorageError::BackendNotSupported(_) => ErrorKind::Other,
            StorageError::InvalidBackendConfig { .. } => ErrorKind::Other,
            StorageError::JsonError(_) => ErrorKind::Other,
        }
    }

    /// The text of this error for a log line at the `info` level and above.
    ///
    /// | Variant | Text |
    /// |---|---|
    /// | Object store | The kind only: the message of the store can quote an object path, which can hold partition values |
    /// | URL | Withheld: a URL can hold credentials |
    /// | JSON | Withheld: the decoder can quote stored state |
    /// | Others | The full text: a storage file, a PID, a checkpoint ID, configuration |
    ///
    /// The match lists all variants, so a new variant needs a decision here.
    pub fn log_message(&self) -> String {
        match self {
            StorageError::ObjectStore { kind, .. } => {
                format!(
                    "Error accessing object store: {kind} (the message is in the log at the debug level)"
                )
            }
            StorageError::InvalidURL(_) => {
                "Unable to parse URL (the URL is in the log at the debug level)".to_string()
            }
            StorageError::JsonError(_) => {
                "Error deserializing JSON (the error text is in the log at the debug level)"
                    .to_string()
            }
            StorageError::StdIo { .. }
            | StorageError::StorageLocked(..)
            | StorageError::CheckpointNotFound(_)
            | StorageError::NoPersistentId(_)
            | StorageError::StorageDisabled
            | StorageError::BloomFilter
            | StorageError::RoaringBitmapFilter
            | StorageError::InvalidPath(_)
            | StorageError::BackendNotSupported(_)
            | StorageError::InvalidBackendConfig { .. } => self.to_string(),
        }
    }

    pub fn ignore_notfound<T>(result: Result<T, Self>) -> Result<(), Self> {
        match result {
            Ok(_) => Ok(()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod log_message_test {
    use super::StorageError;
    use std::io::ErrorKind;

    /// The log text of an object store error keeps the kind and leaves out
    /// the message, which can quote an object path.
    #[test]
    fn the_log_text_has_no_object_path() {
        let error = StorageError::ObjectStore {
            kind: ErrorKind::PermissionDenied,
            message: "denied: s3://bucket/customer=42/checkpoint".to_string(),
        };
        assert!(error.to_string().contains("customer=42"));
        let log = error.log_message();
        assert!(!log.contains("customer=42"), "{log}");
        assert!(log.contains("permission denied"), "{log}");
        let error = StorageError::JsonError("expected `,` at 'value-2136'".to_string());
        assert!(!error.log_message().contains("value-2136"));
    }
}
