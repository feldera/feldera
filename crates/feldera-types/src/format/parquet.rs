use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Configuration for the parquet parser.
#[derive(Deserialize, Serialize, ToSchema)]
pub struct ParquetParserConfig {}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(default)]
pub struct ParquetEncoderConfig {
    /// Number of records before a new parquet file is written.
    ///
    /// A file can hold fewer records: the encoder also ends a file when the values of its records
    /// take about 128 MiB. This is their size in memory, before Parquet encodes and compresses
    /// them, so the file itself is usually smaller.
    ///
    /// The default is 100_000.
    pub buffer_size_records: usize,
}

impl Default for ParquetEncoderConfig {
    fn default() -> Self {
        Self {
            buffer_size_records: 100_000,
        }
    }
}
