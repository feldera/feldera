use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Time series to make graphs in the web console easier.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct TimeSeries {
    /// Current time as of the creation of the structure.
    #[serde(with = "feldera_datetime::rfc3339::epoch_millis")]
    #[schema(value_type = String, format = DateTime)]
    pub now: Timestamp,

    /// Time series.
    ///
    /// These report 60 seconds of samples, one per second.
    pub samples: Vec<SampleStatistics>,
}

/// One sample of time-series data.
#[derive(Copy, Clone, Debug, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
pub struct SampleStatistics {
    /// Sample time.
    #[serde(with = "feldera_datetime::rfc3339::epoch_millis")]
    #[serde(rename = "t")]
    #[schema(value_type = String, format = DateTime)]
    pub time: Timestamp,

    /// Records processed.
    #[serde(rename = "r")]
    pub total_processed_records: u64,

    /// Memory usage in bytes.
    #[serde(rename = "m")]
    pub memory_bytes: u64,

    /// Storage usage in bytes.
    #[serde(rename = "s")]
    pub storage_bytes: u64,
}
