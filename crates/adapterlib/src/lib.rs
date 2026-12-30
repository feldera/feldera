use bytemuck::NoUninit;
use num_derive::FromPrimitive;
use serde::Serialize;

pub mod bootstrap;
pub mod catalog;
mod connector_metadata;
pub mod diagnostic;
pub mod errors;
pub mod format;
pub mod metrics;
pub mod postprocess;
pub mod preprocess;
pub mod soft_delete;
#[cfg(any(test, feature = "testing"))]
#[deny(clippy::disallowed_methods)]
pub mod test;
pub mod transport;
pub mod utils;

pub use connector_metadata::{ConnectorMetadata, JsonMetadataError};

#[doc(hidden)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, FromPrimitive, Serialize, NoUninit)]
#[repr(u8)]
pub enum PipelineState {
    /// All input endpoints are paused (or are in the process of being paused).
    #[default]
    Paused,

    /// Controller is running.
    Running,

    /// Controller is being terminated.
    Terminated,
}
