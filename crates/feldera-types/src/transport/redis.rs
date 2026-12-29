use super::tls::TlsConfig;
use crate::secret::Secret;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::duration::ConfigDuration;
use crate::size::ConfigSize;

/// Default time limit for each network operation of the Redis output connector.
pub const DEFAULT_REDIS_TIMEOUT: ConfigDuration = ConfigDuration::from_secs(10);

/// Ten retries take about two minutes in total (0s, 0.5s, 1s, ..., up to 32s):
/// enough time for a Redis restart or failover, but short enough that a server
/// that stays down does not stall the pipeline for long. Set `max_retries` to
/// `null` for no limit.
fn default_max_retries() -> Option<u32> {
    Some(10)
}

// The default as the OpenAPI schema shows it.
fn default_timeout() -> String {
    DEFAULT_REDIS_TIMEOUT.to_string()
}

/// Redis output connector configuration.
#[derive(Debug, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct RedisOutputConfig {
    /// The URL format: `redis[s]://[<username>][:<password>@]<hostname>[:port][/[<db>][?protocol=<protocol>]]`
    /// This is parsed by the [redis](https://docs.rs/redis/latest/redis/#connection-parameters) crate.
    pub connection_string: String,
    /// Separator used to join multiple components into a single key.
    /// ":" by default.
    #[serde(default = "default_separator")]
    pub key_separator: String,

    /// TLS configuration. Used only with the `rediss` scheme.
    ///
    /// Without a CA certificate, the connector verifies the server
    /// certificate against the system root certificates. A CA certificate
    /// replaces them. `verify_hostname: false` is not supported.
    #[serde(flatten)]
    #[schema(inline)]
    pub tls: TlsConfig,

    /// Maximum number of times to retry a failed batch, or a failed first
    /// connection, after the first attempt.
    ///
    /// The connector writes each batch as one Redis transaction (`MULTI`/`EXEC`)
    /// on one long-lived connection. If an attempt fails because of a network
    /// error, a lost connection, or a temporary server condition such as
    /// `LOADING`, `READONLY` (after a failover), or `OOM`, the connector opens a
    /// new connection and tries again. The first retry starts immediately. Each
    /// later retry waits twice as long as the one before it, starting at 0.5s
    /// and capped at 32s. The connector also retries the first connection when
    /// the pipeline starts.
    ///
    /// Retrying is safe because a batch only sets and deletes keys: writing the
    /// same batch twice leaves Redis in the same state as writing it once. This
    /// holds even when Redis applied the first attempt but its reply was lost.
    ///
    /// While the connector retries, its output accumulates in a queue. If the
    /// queue fills up, the pipeline stalls until the connector catches up.
    ///
    /// Set to `0` to disable retries, or to `null` to retry a batch until it
    /// succeeds or the pipeline stops. With `null`, the connector still retries
    /// the first connection at most 10 times, so that an error such as a wrong
    /// host name stops the pipeline at startup.
    ///
    /// The connector does not retry an error that a retry cannot fix, such as
    /// a wrong password, an untrusted TLS certificate, or a command that Redis
    /// rejects. After such an error, or when the connector runs out of
    /// retries, it reports an error:
    ///
    /// - At startup, the error stops the pipeline.
    /// - After startup, the connector drops the batch, and the pipeline
    ///   continues with the next batch.
    ///
    /// The connector reports itself as unhealthy when a retry fails, and as
    /// healthy again once Redis responds. Defaults to `10`.
    #[serde(default = "default_max_retries")]
    #[schema(default = default_max_retries)]
    pub max_retries: Option<u32>,

    /// Time limit for each network operation, for example `10s`.
    ///
    /// The connector waits at most this long to connect to Redis, and to send
    /// each part of about 8 MiB of a batch. Redis replies to a batch only after
    /// it runs the whole transaction, so the connector waits longer for that
    /// reply while Redis is busy. On a slow network, increase this value.
    ///
    /// Stopping the pipeline ends any wait immediately. Defaults to `10s`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, default = default_timeout)]
    pub timeout: Option<ConfigDuration>,

    /// Largest size of one Redis transaction, such as `"256Mi"`. Not set by
    /// default.
    ///
    /// Without this setting, the connector writes each batch as one transaction
    /// (`MULTI`/`EXEC`), so a reader sees all of a batch or none of it. Redis
    /// 7.4 and later do not accept a transaction that is larger than the
    /// server's `client-query-buffer-limit` (1 GiB by default), so a batch that
    /// is larger than that limit is lost.
    ///
    /// With this setting, the connector writes a larger batch as several
    /// transactions, each bounded by this size. A reader can then see a part of
    /// a batch. A key that the batch updates never disappears between two
    /// transactions: the connector sends no `DEL` for a key that the batch
    /// sets, and sends the other `DEL` commands after every `SET` of the batch.
    /// An update that is larger than this size gets a transaction of its own.
    ///
    /// Redis counts each `SET` as the length of its key and value plus 27
    /// bytes, and each `DEL` as the length of its key plus 19 bytes. Set this
    /// below the server's `client-query-buffer-limit`. It must be greater
    /// than 0.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub max_transaction_size: Option<ConfigSize>,
}

impl RedisOutputConfig {
    /// The time limit in effect for each network operation.
    pub fn timeout(&self) -> Duration {
        self.timeout.unwrap_or(DEFAULT_REDIS_TIMEOUT).into()
    }
}

fn default_separator() -> String {
    ":".to_string()
}

impl RedisOutputConfig {
    /// Checks the TLS options against each other and against the connection
    /// string.
    pub fn validate(&self) -> Result<(), String> {
        // A URL that does not parse fails later with the error of the redis crate.
        let url = url::Url::parse(&self.connection_string).ok();

        // The redis crate turns off server verification for `#insecure`, but
        // Feldera builds it without that feature, so the connection would fail
        // with an error about a missing crate feature.
        if url.as_ref().and_then(|url| url.fragment()) == Some("insecure") {
            return Err(
                "the Redis output connector does not support `#insecure`; to trust a private or self-signed CA, set `ssl_ca_pem` or `ssl_ca_location`"
                    .to_string(),
            );
        }

        let tls = &self.tls;
        if !tls.is_set() {
            return Ok(());
        }

        if let Some(url) = &url
            && url.scheme() != "rediss"
        {
            return Err(format!(
                "TLS options are set, but the connection string uses the `{}` scheme; use `rediss://` to connect with TLS",
                url.scheme()
            ));
        }

        if tls.verify_hostname == Some(false) {
            return Err(
                "the Redis output connector does not support `verify_hostname: false`".to_string(),
            );
        }

        for (inline_set, location_set, inline_name, location_name) in [
            (
                tls.ssl_ca_pem.is_some(),
                tls.ssl_ca_location.is_some(),
                "ssl_ca_pem",
                "ssl_ca_location",
            ),
            (
                tls.ssl_client_pem.is_some(),
                tls.ssl_client_location.is_some(),
                "ssl_client_pem",
                "ssl_client_location",
            ),
            (
                tls.ssl_client_key.is_some(),
                tls.ssl_client_key_location.is_some(),
                "ssl_client_key",
                "ssl_client_key_location",
            ),
        ] {
            if inline_set && location_set {
                return Err(format!(
                    "set only one of `{inline_name}` and `{location_name}`"
                ));
            }
        }

        if tls.has_client_cert() != tls.has_client_key() {
            return Err(
                "a client certificate (`ssl_client_pem` or `ssl_client_location`) and a client key (`ssl_client_key` or `ssl_client_key_location`) must be set together"
                    .to_string(),
            );
        }

        if tls.ssl_certificate_chain_location.is_some() && !tls.has_client_cert() {
            return Err(
                "`ssl_certificate_chain_location` needs a client certificate (`ssl_client_pem` or `ssl_client_location`)"
                    .to_string(),
            );
        }

        Ok(())
    }
}

impl crate::sensitive::SensitiveValues for RedisOutputConfig {
    fn visit_sensitive_values(&self, visit: &mut dyn FnMut(&str, &str)) {
        crate::sensitive::visit_url("connection_string", &self.connection_string, visit);
        crate::sensitive::visit_optional(
            "ssl_client_key",
            self.tls.ssl_client_key.as_ref().map(Secret::expose_secret),
            visit,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sensitive::SensitiveValues;
    use serde_json::json;

    fn config(value: serde_json::Value) -> RedisOutputConfig {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn config_without_tls_parses() {
        let config = config(json!({"connection_string": "redis://localhost:6379/0"}));
        assert!(!config.tls.is_set());
        assert_eq!(config.key_separator, ":");
        config.validate().unwrap();
    }

    #[test]
    fn tls_fields_are_flat() {
        let config = config(json!({
            "connection_string": "rediss://localhost:6380/0",
            "ssl_ca_pem": "ca",
            "ssl_client_location": "/client.crt",
            "ssl_client_key_location": "/client.key",
        }));
        assert_eq!(config.tls.ssl_ca_pem.as_deref(), Some("ca"));
        assert_eq!(
            config.tls.ssl_client_location.as_deref(),
            Some("/client.crt")
        );
        config.validate().unwrap();
    }

    /// `max_transaction_size` is not set by default, and takes a size string
    /// only, as other size settings do.
    #[test]
    fn max_transaction_size_parses() {
        let url = "redis://localhost:6379/0";
        assert_eq!(
            config(json!({"connection_string": url})).max_transaction_size,
            None
        );
        assert_eq!(
            config(json!({"connection_string": url, "max_transaction_size": "256Mi"}))
                .max_transaction_size,
            Some(ConfigSize::from_mib(256))
        );
        assert!(
            serde_json::from_value::<RedisOutputConfig>(
                json!({"connection_string": url, "max_transaction_size": 1024})
            )
            .is_err()
        );
    }

    #[test]
    fn rediss_without_tls_options_is_valid() {
        config(json!({"connection_string": "rediss://localhost:6380/0"}))
            .validate()
            .unwrap();
    }

    #[test]
    fn tls_options_need_rediss() {
        for url in ["redis://localhost:6379/0", "unix:///tmp/redis.sock"] {
            let err = config(json!({"connection_string": url, "ssl_ca_pem": "ca"}))
                .validate()
                .unwrap_err();
            assert!(err.contains("use `rediss://`"), "{err}");
        }
    }

    #[test]
    fn inline_and_location_conflict() {
        for (inline, location) in [
            ("ssl_ca_pem", "ssl_ca_location"),
            ("ssl_client_pem", "ssl_client_location"),
            ("ssl_client_key", "ssl_client_key_location"),
        ] {
            let mut value = json!({
                "connection_string": "rediss://localhost:6380/0",
                "ssl_client_pem": "cert",
                "ssl_client_key": "key",
            });
            value[inline] = json!("pem");
            value[location] = json!("/file.pem");
            let err = config(value).validate().unwrap_err();
            assert_eq!(err, format!("set only one of `{inline}` and `{location}`"));
        }
    }

    #[test]
    fn client_certificate_and_key_go_together() {
        for field in [
            "ssl_client_pem",
            "ssl_client_location",
            "ssl_client_key",
            "ssl_client_key_location",
        ] {
            let mut value = json!({"connection_string": "rediss://localhost:6380/0"});
            value[field] = json!("x");
            let err = config(value).validate().unwrap_err();
            assert!(err.contains("must be set together"), "{field}: {err}");
        }
    }

    /// `#insecure` is rejected with or without TLS options.
    #[test]
    fn insecure_is_rejected() {
        for value in [
            json!({"connection_string": "rediss://localhost:6380/0#insecure"}),
            json!({"connection_string": "rediss://localhost:6380/0#insecure", "ssl_ca_pem": "ca"}),
        ] {
            let err = config(value).validate().unwrap_err();
            assert!(err.contains("does not support `#insecure`"), "{err}");
        }
    }

    #[test]
    fn verify_hostname_false_is_rejected() {
        let err = config(json!({
            "connection_string": "rediss://localhost:6380/0",
            "verify_hostname": false,
        }))
        .validate()
        .unwrap_err();
        assert!(err.contains("`verify_hostname: false`"), "{err}");
        config(json!({
            "connection_string": "rediss://localhost:6380/0",
            "verify_hostname": true,
        }))
        .validate()
        .unwrap();
    }

    #[test]
    fn chain_needs_client_certificate() {
        let err = config(json!({
            "connection_string": "rediss://localhost:6380/0",
            "ssl_certificate_chain_location": "/chain.pem",
        }))
        .validate()
        .unwrap_err();
        assert!(err.contains("needs a client certificate"), "{err}");
    }

    #[test]
    fn client_key_is_sensitive() {
        let config = config(json!({
            "connection_string": "rediss://localhost:6380/0",
            "ssl_ca_pem": "public-ca",
            "ssl_client_pem": "public-cert",
            "ssl_client_key": "redis-key-secret-2136",
        }));
        let mut visited = Vec::new();
        config.visit_sensitive_values(&mut |path, value| {
            visited.push((path.to_string(), value.to_string()))
        });
        assert_eq!(
            visited,
            vec![(
                "ssl_client_key".to_string(),
                "redis-key-secret-2136".to_string()
            )]
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("redis-key-secret-2136"), "{debug}");
    }
}
