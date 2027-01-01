use crate::secret::Secret;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Where to start reading from the S2 stream.
#[derive(Debug, Clone, Default, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub enum S2StartFrom {
    /// Start from a specific sequence number.
    SeqNum(u64),
    /// Start from a specific timestamp (milliseconds since epoch).
    Timestamp(u64),
    /// Start from N records before the tail.
    TailOffset(u64),
    /// Start from the beginning (sequence number 0).
    #[default]
    Beginning,
    /// Start from the tail (new records only).
    Tail,
}

/// Configuration for reading from an S2 stream.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct S2InputConfig {
    /// S2 basin name.
    pub basin: String,
    /// S2 stream name.
    pub stream: String,
    /// S2 authentication token.
    #[schema(value_type = String)]
    pub auth_token: Secret,
    /// Custom S2 endpoint URL (e.g., "http://localhost:8080").
    /// If not set, uses the default S2 cloud endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    /// Where to start reading when no checkpoint exists.
    #[serde(default)]
    pub start_from: S2StartFrom,
}

/// Configuration for writing to an S2 stream.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct S2OutputConfig {
    /// S2 basin name.
    pub basin: String,
    /// S2 stream name.
    pub stream: String,
    /// S2 authentication token.
    #[schema(value_type = String)]
    pub auth_token: Secret,
    /// Custom S2 endpoint URL (e.g., "http://localhost:8080").
    /// If not set, uses the default S2 cloud endpoint.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

impl crate::sensitive::SensitiveValues for S2InputConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        visit("auth_token", self.auth_token.expose_secret());
    }
}

impl crate::sensitive::SensitiveValues for S2OutputConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        visit("auth_token", self.auth_token.expose_secret());
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn input_auth_token_round_trips_and_hides_from_debug() {
        for token in ["s2-input-token", "${secret:kubernetes:name/key}"] {
            let json = json!({
                "basin": "test-basin",
                "stream": "test-stream",
                "auth_token": token,
                "start_from": "Beginning",
            });
            let config: S2InputConfig = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(serde_json::to_value(&config).unwrap(), json);
            let debug = format!("{config:?}");
            assert!(!debug.contains(token));
            assert!(debug.contains("[REDACTED]"));
        }
    }

    #[test]
    fn output_auth_token_round_trips_and_hides_from_debug() {
        for token in ["s2-output-token", "${secret:kubernetes:name/key}"] {
            let json = json!({
                "basin": "test-basin",
                "stream": "test-stream",
                "auth_token": token,
            });
            let config: S2OutputConfig = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(serde_json::to_value(&config).unwrap(), json);
            let debug = format!("{config:?}");
            assert!(!debug.contains(token));
            assert!(debug.contains("[REDACTED]"));
        }
    }
}
