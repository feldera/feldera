use crate::secret::Secret;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

fn default_max_concurrent_fetches() -> u32 {
    8
}

fn default_max_retries() -> u32 {
    5
}

/// Configuration for reading data from AWS S3.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct S3InputConfig {
    /// AWS Access Key id. This property must be specified unless `no_sign_request` is set to `true`.
    pub aws_access_key_id: Option<String>,

    /// Secret Access Key. This property must be specified unless `no_sign_request` is set to `true`.
    #[schema(value_type = Option<String>)]
    pub aws_secret_access_key: Option<Secret>,

    /// Do not sign requests. This is equivalent to the `--no-sign-request` flag in the AWS CLI.
    #[serde(default)]
    pub no_sign_request: bool,

    /// Read a single object specified by a key.
    pub key: Option<String>,

    /// Read all objects whose keys match a prefix. Set to an empty string to read all objects in the bucket.
    pub prefix: Option<String>,

    /// AWS region.
    pub region: String,

    /// S3 bucket name to access.
    pub bucket_name: String,

    /// The endpoint URL used to communicate with this service. Can be used to make this connector
    /// talk to non-AWS services with an S3 API.
    pub endpoint_url: Option<String>,

    /// Controls the number of S3 objects fetched in parallel.
    ///
    /// Increasing this value can improve throughput by enabling greater concurrency.
    /// However, higher concurrency may lead to timeouts or increased memory usage due to in-memory buffering.
    ///
    /// Recommended range: 1–10. Default: 8.
    #[serde(default = "default_max_concurrent_fetches")]
    pub max_concurrent_fetches: u32,

    /// Retry a failed object listing or object read `max_retries` times with exponential backoff.
    /// While a listing is retried, the connector reports itself as unhealthy.
    /// If a listing still fails after the retries, the connector stops with a fatal error.
    /// A listing error that a retry cannot fix, such as a missing bucket or wrong credentials,
    /// stops the connector at once.
    /// If the object changes during a retry attempt, the remaining part of the object will not be processed.
    /// Recommended range: 3-10. Default: 5.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
}

impl crate::sensitive::SensitiveValues for S3InputConfig {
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
        for key in ["literal-s3-key", "${secret:kubernetes:name/key}"] {
            let config: S3InputConfig = serde_json::from_value(serde_json::json!({
                "region": "r", "bucket_name": "b", "aws_secret_access_key": key
            }))
            .unwrap();
            let json = serde_json::to_value(&config).unwrap();
            assert_eq!(json["aws_secret_access_key"], key);
            assert_eq!(
                serde_json::from_value::<S3InputConfig>(json).unwrap(),
                config
            );
            let debug = format!("{config:?}");
            assert!(!debug.contains(key), "{debug}");
            assert!(debug.contains("[REDACTED]"), "{debug}");
        }
    }
}
