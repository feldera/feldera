use crate::secret::Secret;
use crate::size::{ConfigSize, LegacySizeUnit};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Connectors by default start with 1 worker thread.
/// Increasing the number of threads helps scale the encoding process; however, for
/// DynamoDB, encoding is often not the bottleneck, writing to DynamoDB is.
fn default_threads() -> usize {
    1
}

/// Ten retries with the ~13s backoff ceiling retry for roughly one minute:
/// enough to ride out transient throttling, bounded enough not to stall the
/// pipeline forever. Set `max_retries` to `null` for unbounded.
fn default_max_retries() -> Option<u8> {
    Some(10)
}

fn default_max_buffer_size() -> ConfigSize {
    ConfigSize::from_mib(1)
}
fn schema_default_max_buffer_size() -> String {
    default_max_buffer_size().to_string()
}
crate::required_size_setting!(
    size_max_buffer_size,
    "max_buffer_size",
    LegacySizeUnit::Bytes
);

/// Number of concurrent requests made to DynamoDB at any time.
/// Increasing this may improve the throughput, but may also cause
/// throttling and increase retries.
///
/// 64 concurrent requests mean at any time, we submit a maximum of:
/// - 64 * 25 Batch items
/// - 64 * 100 Transactional items
fn default_max_concurrent_requests() -> usize {
    64
}

/// Batch mode allows for higher throughput than transactional mode.
fn default_write_mode() -> DynamoDBWriteMode {
    DynamoDBWriteMode::Batch
}

/// DynamoDB write API used by the output connector.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DynamoDBWriteMode {
    /// Use DynamoDB [`BatchWriteItem`].
    ///
    /// This is the high-throughput path. Each request writes up to 25 items,
    /// and each item costs one write capacity unit (WCU). Writes are flushed at
    /// batch end, but DynamoDB does not make the whole batch atomic: some items
    /// in a request may succeed while others fail (and are retried).
    ///
    /// [`BatchWriteItem`]: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html
    Batch,

    /// Use DynamoDB [`TransactWriteItems`].
    ///
    /// This provides atomicity for each transaction chunk: either all items in
    /// the request are written or none are. It is substantially slower than
    /// `Batch` and is limited to 100 writes per request.
    ///
    /// [`TransactWriteItems`]: https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html
    Transactional,
}

/// DynamoDB output connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct DynamoDBWriterConfig {
    /// Name of the DynamoDB table to write to.
    pub table: String,

    /// AWS region.
    pub region: String,

    /// Optional endpoint URL, for example when using a local
    /// DynamoDB-compatible service.
    pub endpoint_url: Option<String>,

    /// AWS access key ID.
    ///
    /// If both `aws_access_key_id` and `aws_secret_access_key` are specified,
    /// the connector uses these static credentials. Otherwise it uses the
    /// default AWS credential provider chain, including IAM Roles for Service
    /// Accounts (IRSA) in EKS.
    ///
    /// Static credentials are treated as long-lived IAM keys: no session token
    /// is sent, so STS-issued temporary credentials are not supported via these
    /// fields. To use temporary credentials, rely on the default provider chain
    /// instead (leave these unset).
    pub aws_access_key_id: Option<String>,

    /// AWS secret access key.
    #[schema(value_type = Option<String>)]
    pub aws_secret_access_key: Option<Secret>,

    /// Maximum number of write requests in one DynamoDB write call.
    ///
    /// DynamoDB supports at most 100 for `TransactWriteItems` and at most 25
    /// for `BatchWriteItem`. If omitted, the connector uses the maximum for
    /// the selected `write_mode`.
    #[serde(default)]
    pub batch_size: Option<usize>,

    /// Write API to use when flushing records at batch end.
    ///
    /// The default is `batch`, where each worker bulk-writes its own split
    /// using DynamoDB `BatchWriteItem`.
    #[serde(default = "default_write_mode")]
    #[schema(default = default_write_mode)]
    pub write_mode: DynamoDBWriteMode,

    /// Maximum size of the data buffered by each worker before flushing
    /// writes, such as `"1Mi"`.
    ///
    /// This is an approximate size based on encoded DynamoDB attributes.
    ///
    /// Before release 0.367.0 this setting was `max_buffer_size_bytes`, a
    /// number of bytes. That name is deprecated but still read.
    #[serde(
        default = "default_max_buffer_size",
        alias = "max_buffer_size_bytes",
        deserialize_with = "size_max_buffer_size"
    )]
    #[schema(value_type = String, default = schema_default_max_buffer_size)]
    pub max_buffer_size: ConfigSize,

    /// Maximum number of DynamoDB write requests in flight per worker thread.
    ///
    /// The total in-flight request count across the connector is
    /// `threads × max_concurrent_requests`. Size this accordingly when
    /// tuning against a provisioned-throughput table to avoid excessive
    /// throttling.
    #[serde(default = "default_max_concurrent_requests")]
    #[schema(default = default_max_concurrent_requests)]
    pub max_concurrent_requests: usize,

    /// Number of worker threads used to encode and write disjoint key ranges.
    #[serde(default = "default_threads")]
    #[schema(default = default_threads)]
    pub threads: usize,

    /// Maximum number of retries of a DynamoDB write chunk after its first request.
    ///
    /// One budget covers every reason a chunk is sent again: items that a successful
    /// `BatchWriteItem` response returns as unprocessed, a `TransactWriteItems` call cancelled by
    /// transient contention, and a request that fails with a retryable error, such as
    /// throttling, a timeout, a network failure, a server error, or a temporary failure to
    /// obtain credentials. The AWS SDK makes its own few attempts first; only a retry that this
    /// connector starts after the SDK gave up counts here. Each retry waits longer than the
    /// previous one (exponential backoff with random jitter), up to a ceiling of roughly 13
    /// seconds.
    ///
    /// `0` permits no retry. Set to `null` to retry indefinitely: the connector keeps retrying
    /// at the ceiling interval, and the pipeline waits behind it, until DynamoDB recovers or
    /// the pipeline stops. When a bounded budget runs out, the chunk's remaining records are
    /// discarded and counted in `dynamodb_output_failed_items_total`.
    ///
    /// An error that a retry cannot fix, such as a validation error, a missing table, denied
    /// access, or an invalid credential configuration, discards the chunk at once, whatever
    /// the budget. Items of a transaction that fail their condition expression are dropped
    /// without a retry, which costs nothing here.
    ///
    /// Once a chunk has retried for ten seconds, the connector reports itself unhealthy in
    /// the pipeline's statistics, with the cause; it reports healthy again once no chunk
    /// retries and a chunk has landed. Defaults to `10`.
    #[serde(default = "default_max_retries")]
    #[schema(default = default_max_retries)]
    pub max_retries: Option<u8>,

    /// [Condition expression] evaluated before each put (insert or upsert).
    ///
    /// When the condition is false, the record is skipped without failing the
    /// connector. This option requires `transactional` [`write_mode`].
    ///
    /// The condition gates every value write, and the connector cannot tell a
    /// replayed insert from a legitimate update: both arrive as puts. A guard
    /// such as `attribute_not_exists(id)` therefore also suppresses updates to
    /// existing keys, not just replayed duplicates. Choose the expression
    /// accordingly.
    ///
    /// The connector does not currently support `ExpressionAttributeNames` or
    /// `ExpressionAttributeValues`, so the expression cannot use placeholders.
    ///
    /// [Condition expression]: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html
    /// [`write_mode`]: Self::write_mode
    #[serde(default)]
    pub put_condition_expression: Option<String>,

    /// [Condition expression] evaluated before each delete.
    ///
    /// When the condition is false, the delete is skipped without failing the
    /// connector. This option requires `transactional` [`write_mode`]. The
    /// expression cannot use `ExpressionAttributeNames` or
    /// `ExpressionAttributeValues` placeholders.
    ///
    /// [Condition expression]: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.ConditionExpressions.html
    /// [`write_mode`]: Self::write_mode
    #[serde(default)]
    pub delete_condition_expression: Option<String>,
}

impl DynamoDBWriterConfig {
    pub fn effective_batch_size(&self) -> usize {
        self.batch_size
            .unwrap_or_else(|| self.write_mode.max_batch_size())
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.table.trim().is_empty() {
            return Err("table cannot be empty".to_string());
        }
        if self.table.len() < 3 || self.table.len() > 255 {
            return Err(format!(
                "table name '{}' is {} character(s); DynamoDB requires 3–255 characters",
                self.table,
                self.table.len()
            ));
        }
        if !self
            .table
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
        {
            return Err(format!(
                "table name '{}' contains invalid characters; DynamoDB requires [a-zA-Z0-9_.-]",
                self.table
            ));
        }
        if self.region.trim().is_empty() {
            return Err("region cannot be empty".to_string());
        }
        if let Some(batch_size) = self.batch_size {
            let max_batch_size = self.write_mode.max_batch_size();
            if batch_size == 0 || batch_size > max_batch_size {
                return Err(format!(
                    "batch_size must be between 1 and {max_batch_size} for {:?} write mode",
                    self.write_mode
                ));
            }
        }
        if self.threads == 0 {
            return Err("threads must be at least 1".to_string());
        }
        if self.max_buffer_size.is_zero() {
            return Err("max_buffer_size must be greater than 0".to_string());
        }
        if self.max_concurrent_requests == 0 {
            return Err("max_concurrent_requests must be greater than 0".to_string());
        }
        match (&self.aws_access_key_id, &self.aws_secret_access_key) {
            (Some(_), Some(_)) | (None, None) => {}
            _ => {
                return Err(
                    "aws_access_key_id and aws_secret_access_key must be specified together"
                        .to_string(),
                );
            }
        }
        for (field, expression) in [
            ("put_condition_expression", &self.put_condition_expression),
            (
                "delete_condition_expression",
                &self.delete_condition_expression,
            ),
        ] {
            if let Some(expression) = expression {
                if expression.trim().is_empty() {
                    return Err(format!("{field} cannot be empty"));
                }
                if self.write_mode != DynamoDBWriteMode::Transactional {
                    return Err(format!(
                        "{field} requires the 'transactional' write mode; conditional writes \
                         are not supported for 'batch' writes"
                    ));
                }
            }
        }
        Ok(())
    }
}

impl DynamoDBWriteMode {
    pub fn max_batch_size(self) -> usize {
        match self {
            Self::Batch => 25,
            Self::Transactional => 100,
        }
    }
}

impl crate::sensitive::SensitiveValues for DynamoDBWriterConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_optional(
            "aws_secret_access_key",
            self.aws_secret_access_key
                .as_ref()
                .map(Secret::expose_secret),
            visit,
        );
        if let Some(url) = &self.endpoint_url {
            crate::sensitive::visit_url("endpoint_url", url, visit);
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    /// The AWS secret key round-trips through JSON and stays hidden in Debug.
    #[test]
    fn aws_secret_key_round_trip_and_debug() {
        for key in ["literal-dynamodb-key", "${secret:kubernetes:name/key}"] {
            let config: DynamoDBWriterConfig = serde_json::from_value(serde_json::json!({
                "region": "r", "table": "t", "aws_secret_access_key": key
            }))
            .unwrap();
            let json = serde_json::to_value(&config).unwrap();
            assert_eq!(json["aws_secret_access_key"], key);
            assert_eq!(
                serde_json::from_value::<DynamoDBWriterConfig>(json).unwrap(),
                config
            );
            let debug = format!("{config:?}");
            assert!(!debug.contains(key), "{debug}");
            assert!(debug.contains("[REDACTED]"), "{debug}");
        }
    }

    fn config(write_mode: DynamoDBWriteMode, batch_size: Option<usize>) -> DynamoDBWriterConfig {
        DynamoDBWriterConfig {
            table: "test_table".to_string(),
            region: "us-east-1".to_string(),
            endpoint_url: None,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            batch_size,
            write_mode,
            max_buffer_size: ConfigSize::from_mib(1),
            max_concurrent_requests: 16,
            threads: 1,
            max_retries: Some(10u8),
            put_condition_expression: None,
            delete_condition_expression: None,
        }
    }

    #[test]
    fn default_batch_size_is_mode_specific() {
        assert_eq!(
            config(DynamoDBWriteMode::Batch, None).effective_batch_size(),
            25
        );
        assert_eq!(
            config(DynamoDBWriteMode::Transactional, None).effective_batch_size(),
            100
        );
    }

    #[test]
    fn explicit_batch_size_is_validated_against_mode_limit() {
        assert!(
            config(DynamoDBWriteMode::Batch, Some(25))
                .validate()
                .is_ok()
        );
        assert!(
            config(DynamoDBWriteMode::Batch, Some(26))
                .validate()
                .is_err()
        );
        assert!(
            config(DynamoDBWriteMode::Transactional, Some(100))
                .validate()
                .is_ok()
        );
        assert!(
            config(DynamoDBWriteMode::Transactional, Some(101))
                .validate()
                .is_err()
        );
    }

    #[test]
    fn table_name_validation() {
        let base = config(DynamoDBWriteMode::Batch, None);

        // too short
        assert!(
            DynamoDBWriterConfig {
                table: "ab".to_string(),
                ..base.clone()
            }
            .validate()
            .is_err()
        );
        // minimum length
        assert!(
            DynamoDBWriterConfig {
                table: "abc".to_string(),
                ..base.clone()
            }
            .validate()
            .is_ok()
        );
        // too long
        assert!(
            DynamoDBWriterConfig {
                table: "a".repeat(256),
                ..base.clone()
            }
            .validate()
            .is_err()
        );
        // maximum length
        assert!(
            DynamoDBWriterConfig {
                table: "a".repeat(255),
                ..base.clone()
            }
            .validate()
            .is_ok()
        );
        // invalid characters
        assert!(
            DynamoDBWriterConfig {
                table: "my/table".to_string(),
                ..base.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            DynamoDBWriterConfig {
                table: "my table".to_string(),
                ..base.clone()
            }
            .validate()
            .is_err()
        );
        // valid characters
        assert!(
            DynamoDBWriterConfig {
                table: "my.table-name_1".to_string(),
                ..base.clone()
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn condition_requires_transactional_write_mode() {
        // A put condition in batch mode is rejected.
        let batch = DynamoDBWriterConfig {
            put_condition_expression: Some("attribute_not_exists(id)".to_string()),
            ..config(DynamoDBWriteMode::Batch, None)
        };
        assert!(batch.validate().is_err());

        // The same condition is accepted in transactional mode.
        let transactional = DynamoDBWriterConfig {
            put_condition_expression: Some("attribute_not_exists(id)".to_string()),
            ..config(DynamoDBWriteMode::Transactional, None)
        };
        assert!(transactional.validate().is_ok());

        // A delete condition in batch mode is rejected as well.
        let batch_delete = DynamoDBWriterConfig {
            delete_condition_expression: Some("attribute_exists(id)".to_string()),
            ..config(DynamoDBWriteMode::Batch, None)
        };
        assert!(batch_delete.validate().is_err());
    }

    #[test]
    fn blank_condition_is_rejected() {
        let cfg = DynamoDBWriterConfig {
            put_condition_expression: Some("   ".to_string()),
            ..config(DynamoDBWriteMode::Transactional, None)
        };
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn null_max_retries_deserializes_as_unbounded() {
        let json = r#"{"table":"t","region":"us-east-1","max_retries":null}"#;
        let cfg: DynamoDBWriterConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.max_retries, None);
    }

    #[test]
    fn omitted_max_retries_deserializes_as_default() {
        let json = r#"{"table":"t","region":"us-east-1"}"#;
        let cfg: DynamoDBWriterConfig = serde_json::from_str(json).unwrap();
        assert_eq!(cfg.max_retries, Some(10u8));
    }
}
