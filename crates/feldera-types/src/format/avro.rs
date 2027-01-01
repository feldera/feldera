use crate::display_url::{HiddenValues, REDACTED, url_without_credentials};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fmt::Display};
use utoipa::ToSchema;

use crate::{
    duration::{ConfigDuration, LegacyUnit},
    duration_setting,
};

duration_setting!(
    duration_registry_timeout,
    "registry_timeout",
    LegacyUnit::Secs
);

/// Supported Avro data change event formats.
#[derive(Deserialize, Serialize, Clone, Debug, PartialEq, Eq, ToSchema, Default)]
pub enum AvroUpdateFormat {
    /// Raw encoding.
    ///
    /// Each message in the stream represents a single-record update: an insert, upsert, or delete.
    ///
    /// ### Input Connectors
    /// Raw Avro encoding can be used for insert and upsert operations, but not deletes.
    /// - The message value contains the record to be inserted or updated.
    /// - The message key and headers are ignored.
    ///
    /// ### Output Connectors
    /// The raw format supports inserts, upserts, and deletes.
    /// - The message value contains the record to be inserted or deleted.
    /// - The operation type is specified in the `op` message header field, which can be
    ///   `insert`, `update`, or `delete`.
    /// - The message key can optionally store the primary key (see the `key_mode` property).
    #[serde(rename = "raw")]
    #[default]
    Raw,

    /// Debezium data change event format.
    ///
    /// ### Temporal types
    ///
    /// Debezium encodes temporal columns with a `connect.name` annotation
    /// rather than a native Avro logical type. The input connector recognizes
    /// these annotations and converts each value into the matching Feldera
    /// column type:
    ///
    /// | `connect.name`                          | wire encoding                     | Feldera column |
    /// |-----------------------------------------|-----------------------------------|----------------|
    /// | `io.debezium.time.Date`                 | `int` days since epoch            | `DATE`         |
    /// | `io.debezium.time.Time`                 | `int` milliseconds since midnight | `TIME`         |
    /// | `io.debezium.time.MicroTime`            | `long` microseconds since midnight| `TIME`         |
    /// | `io.debezium.time.NanoTime`             | `long` nanoseconds since midnight | `TIME`         |
    /// | `io.debezium.time.ZonedTime`            | ISO-8601 `string`                 | `TIME`         |
    /// | `io.debezium.time.Timestamp`            | `long` milliseconds since epoch   | `TIMESTAMP`    |
    /// | `io.debezium.time.MicroTimestamp`       | `long` microseconds since epoch   | `TIMESTAMP`    |
    /// | `io.debezium.time.NanoTimestamp`        | `long` nanoseconds since epoch    | `TIMESTAMP`    |
    /// | `io.debezium.time.ZonedTimestamp`       | ISO-8601 `string`                 | `TIMESTAMP`    |
    ///
    /// Any timestamp type populates either a `TIMESTAMP` or a `TIMESTAMP WITH
    /// TIME ZONE` column; the connector stores the same instant (microseconds
    /// since the Unix epoch) in both cases.
    ///
    /// The `org.apache.kafka.connect.data.{Date,Time,Timestamp}` types emitted
    /// with `time.precision.mode=connect` are also supported.
    ///
    /// `io.debezium.data.VariableScaleDecimal` (used for `NUMERIC`/`DECIMAL`
    /// columns without a fixed scale, encoded as a `{scale, value}` record) is
    /// parsed into a `DECIMAL` column.
    #[serde(rename = "debezium")]
    Debezium,

    /// Confluent JDBC connector change event format.
    #[serde(rename = "confluent_jdbc")]
    ConfluentJdbc,
}

impl Display for AvroUpdateFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Raw => f.write_str("raw"),
            Self::Debezium => f.write_str("debezium"),
            Self::ConfluentJdbc => f.write_str("confluent_jdbc"),
        }
    }
}

/// Schema registry configuration.
#[derive(Clone, Serialize, Deserialize, Default, ToSchema)]
pub struct AvroSchemaRegistryConfig {
    /// List of schema registry URLs.
    ///
    /// * **Input connector**: When non-empty, the connector retrieves Avro
    ///   message schemas from the registry.
    ///
    /// * **Output connector**: When non-empty, the connector will
    ///   post the schema to the registry and embed the schema id returned
    ///   by the registry in Avro messages.  Otherwise, schema id 0 is used.
    #[serde(default)]
    pub registry_urls: Vec<String>,

    /// Custom headers that will be added to every call to the schema registry.
    ///
    /// This property is only applicable to output connectors.
    ///
    /// Requires `registry_urls` to be set.
    #[serde(default)]
    pub registry_headers: HashMap<String, String>,

    /// Proxy that will be used to access the schema registry.
    ///
    /// Requires `registry_urls` to be set.
    pub registry_proxy: Option<String>,

    /// Timeout used to connect to the registry, for example `10s`.
    ///
    /// Requires `registry_urls` to be set. Unset leaves the HTTP client's own
    /// timeout in place.
    #[serde(
        default,
        alias = "registry_timeout_secs",
        deserialize_with = "duration_registry_timeout",
        skip_serializing_if = "Option::is_none"
    )]
    #[schema(value_type = Option<String>)]
    pub registry_timeout: Option<ConfigDuration>,

    /// Username used to authenticate with the registry.
    ///
    /// Requires `registry_urls` to be set. This option is mutually exclusive with
    /// token-based authentication (see `registry_authorization_token`).
    pub registry_username: Option<String>,

    /// Password used to authenticate with the registry.
    ///
    /// Requires `registry_urls` to be set.
    pub registry_password: Option<String>,

    /// Token used to authenticate with the registry.
    ///
    /// Requires `registry_urls` to be set. This option is mutually exclusive with
    /// password-based authentication (see `registry_username` and `registry_password`).
    pub registry_authorization_token: Option<String>,
}

/// Avro output format configuration.
#[derive(Clone, Serialize, Deserialize, Debug, Default, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AvroParserConfig {
    /// Format used to encode data change events in this stream.
    ///
    /// The default value is 'raw'.
    #[serde(default)]
    pub update_format: AvroUpdateFormat,

    /// Avro schema used to encode all records in this stream, specified as a JSON-encoded string.
    ///
    /// When this property is set, the connector uses the provided schema instead of
    /// retrieving the schema from the schema registry. This setting is mutually exclusive
    /// with `registry_urls`.
    pub schema: Option<String>,

    /// `true` if serialized messages only contain raw data without the
    /// header carrying schema ID.
    ///
    /// See <https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format>
    ///
    /// The default value is `false`.
    #[serde(default)]
    pub skip_schema_id: bool,

    /// Optional name of the field that holds the operation of each record.
    ///
    /// The field must be a `string` or `enum` with one of these values:
    /// - `"I"`: insert
    /// - `"U"`: upsert
    /// - `"D"`: delete
    ///
    /// If not set, every record is an insert.
    /// Only works with the `raw` update format.
    pub cdc_field: Option<String>,

    /// Schema registry configuration.
    #[serde(flatten)]
    pub registry_config: AvroSchemaRegistryConfig,
}

/// Subject name strategies used in registering key and value schemas
/// with the schema registry.
#[derive(Clone, Serialize, Deserialize, Debug, ToSchema)]
pub enum SubjectNameStrategy {
    /// The subject name is derived directly from the Kafka topic name.
    ///
    /// For update formats with both key and value components, use subject names
    /// `{topic_name}-key` and `{topic_name}-value` for key and value schemas respectively.
    /// For update formats without a key (e.g., `raw`), publish value schema
    /// under the subject name `{topic_name}`.
    ///
    /// Only applicable when using Kafka as a transport.
    #[serde(rename = "topic_name")]
    TopicName,

    /// The name of the SQL relation that the schema is derived from is used as the subject name:
    /// * the SQL view name for the message value schema.
    /// * the SQL index name for the message key schema.
    #[serde(rename = "record_name")]
    RecordName,

    /// Combines both the topic name and the record name to form the subject.
    ///
    /// For update formats with both key and value components, use subject names
    /// `{topic_name}-{record_name}-key` and `{topic_name}-{record_name}-value` for
    /// key and value schemas respectively.
    /// For update formats without a key (e.g., `raw`), publish value schema
    /// under the subject name `{topic_name}-{record_name}`.
    ///
    /// `{record_name}` is the name of the SQL view or index that this connector
    /// is attached to.
    ///
    /// Only applicable when using Kafka as a transport.
    #[serde(rename = "topic_record_name")]
    TopicRecordName,
}

/// Determines how the message key is generated when the Avro encoder is configured
/// in the `raw` mode.
#[derive(Clone, Serialize, Deserialize, Debug, ToSchema, PartialEq, Eq)]
pub enum AvroEncoderKeyMode {
    /// Produce messages without a key.
    #[serde(rename = "none")]
    None,

    /// Uses the unique key columns of the view as the message key.
    ///
    /// This setting is supported when the output connector is configured with the `index` property.
    /// It utilizes the values of the index columns specified in the associated `CREATE INDEX` statement
    /// as the Avro message key.
    ///
    /// A separate Avro schema will be created and registered in the schema registry
    /// for the key component of the message.
    #[serde(rename = "key_fields")]
    KeyFields,
}

/// Avro output format configuration.
#[derive(Clone, Serialize, Deserialize, Debug, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AvroEncoderConfig {
    /// Format used to encode data change events in this stream.
    ///
    /// The default value is `raw`.
    #[serde(default)]
    pub update_format: AvroUpdateFormat,

    /// Determines how the message key is generated when the Avro encoder is configured
    /// in the `raw` mode.
    ///
    /// The default is `key_fields` when the `index` property of the connector is configured and `none` otherwise.
    pub key_mode: Option<AvroEncoderKeyMode>,

    /// Avro schema used to encode output records.
    ///
    /// When specified, the encoder will use this schema; otherwise it will automatically
    /// generate an Avro schema based on the SQL view definition.
    ///
    /// Specified as a string containing schema definition in JSON format.
    /// This schema must match precisely the SQL view definition, modulo
    /// nullability of columns.
    pub schema: Option<String>,

    /// Optional name of the field used for Change Data Capture (CDC) annotations.
    ///
    /// Use this setting with data sinks that expect operation type
    /// (insert, delete, or update) encoded as a column in the Avro record, such
    /// as the [Iceberg Sink Kafka Connector](https://docs.feldera.com/connectors/sinks/iceberg).
    ///
    /// When set (e.g., `"cdc_field": "op"`), the specified field will be added to each record
    /// to indicate the type of change:
    /// - `"I"` for insert operations
    /// - `"U"` for upserts
    /// - `"D"` for deletions
    ///
    /// If not set, CDC metadata will not be included in the records.
    /// Only works with the `raw` update format.
    pub cdc_field: Option<String>,

    /// Avro namespace for the generated Avro schemas.
    pub namespace: Option<String>,

    /// Subject name strategy used to publish Avro schemas used by the connector
    /// in the schema registry.
    ///
    /// When this property is not specified, the connector chooses subject name strategy automatically:
    /// * `topic_name` for `confluent_jdbc` update format
    /// * `record_name` for `raw` update format
    pub subject_name_strategy: Option<SubjectNameStrategy>,

    /// Set to `true` if serialized messages should only contain raw data
    /// without the header carrying schema ID.
    /// `False` by default.
    ///
    /// See <https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format>
    #[serde(default)]
    pub skip_schema_id: bool,

    /// Schema registry configuration.
    ///
    /// When configured, the connector will push the Avro schema, whether it is specified as part of
    /// connector configuration or generated automatically, to the schema registry and use the schema id
    /// assigned by the registry in the
    #[serde(flatten)]
    pub registry_config: AvroSchemaRegistryConfig,

    /// The number of threads to use during encoding.
    ///
    /// Avro encoder supports encoding multiple records in parallel. This configuration specifies
    /// the number of threads to run in parallel.
    /// Default: 4
    #[serde(default = "default_encoder_threads")]
    pub threads: usize,
}

impl Default for AvroEncoderConfig {
    fn default() -> Self {
        Self {
            update_format: Default::default(),
            key_mode: Default::default(),
            schema: Default::default(),
            cdc_field: Default::default(),
            namespace: Default::default(),
            subject_name_strategy: Default::default(),
            skip_schema_id: Default::default(),
            registry_config: Default::default(),
            threads: default_encoder_threads(),
        }
    }
}

fn default_encoder_threads() -> usize {
    4
}

impl std::fmt::Debug for AvroSchemaRegistryConfig {
    /// Shows the URLs without credentials, the headers with hidden values,
    /// and the credential fields as present or absent.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The pattern names every field without `..`: a new field breaks the
        // build here until its display is decided.
        let Self {
            registry_urls,
            registry_headers,
            registry_proxy,
            registry_timeout,
            registry_username,
            registry_password,
            registry_authorization_token,
        } = self;
        let present = |value: &Option<String>| value.as_ref().map(|_| REDACTED);
        let urls: Vec<String> = registry_urls
            .iter()
            .map(|url| url_without_credentials(url))
            .collect();
        let headers = HiddenValues(registry_headers.keys().map(String::as_str).collect());
        f.debug_struct("AvroSchemaRegistryConfig")
            .field("registry_urls", &urls)
            .field("registry_headers", &headers)
            .field(
                "registry_proxy",
                &registry_proxy.as_deref().map(url_without_credentials),
            )
            .field("registry_timeout", registry_timeout)
            .field("registry_username", registry_username)
            .field("registry_password", &present(registry_password))
            .field(
                "registry_authorization_token",
                &present(registry_authorization_token),
            )
            .finish()
    }
}

/// The registry fields shared by input/output Avro configs, inspected before
/// typed parsing so a failure cannot bypass credential registration.
pub(crate) fn visit_sensitive_config(
    config: &serde_json::Value,
    visit: &mut dyn FnMut(&str, &str),
) {
    for name in ["registry_password", "registry_authorization_token"] {
        crate::sensitive::visit_optional(
            name,
            config.get(name).and_then(serde_json::Value::as_str),
            visit,
        );
    }
    if let Some(urls) = config
        .get("registry_urls")
        .and_then(serde_json::Value::as_array)
    {
        for (index, url) in urls.iter().enumerate() {
            if let Some(url) = url.as_str() {
                crate::sensitive::visit_url(&format!("registry_urls.{index}"), url, visit);
            }
        }
    }
    if let Some(proxy) = config
        .get("registry_proxy")
        .and_then(serde_json::Value::as_str)
    {
        crate::sensitive::visit_url("registry_proxy", proxy, visit);
    }
    if let Some(headers) = config
        .get("registry_headers")
        .and_then(serde_json::Value::as_object)
    {
        for (name, value) in headers {
            if crate::sensitive::credential_header(name) {
                crate::sensitive::visit_optional(
                    &format!("registry_headers.{}", name.to_ascii_lowercase()),
                    value.as_str(),
                    visit,
                );
            }
        }
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::*;

    /// The Debug output of the registry config holds no credential.
    #[test]
    fn registry_debug_omits_credentials() {
        let config = AvroSchemaRegistryConfig {
            registry_urls: vec!["http://u:pw-url@registry:8081/v1".to_string()],
            registry_headers: HashMap::from([(
                "Authorization".to_string(),
                "pw-header".to_string(),
            )]),
            registry_proxy: Some("http://u:pw-proxy@proxy:3128".to_string()),
            registry_username: Some("u".to_string()),
            registry_password: Some("pw-pass".to_string()),
            registry_authorization_token: Some("pw-token".to_string()),
            ..Default::default()
        };
        let text = format!("{config:?}");
        for secret in ["pw-url", "pw-header", "pw-proxy", "pw-pass", "pw-token"] {
            assert!(!text.contains(secret), "{secret} in Debug: {text}");
        }
        for name in [
            "registry:8081/v1",
            r#""Authorization": "[REDACTED]""#,
            "proxy:3128",
        ] {
            assert!(text.contains(name), "{name} missing: {text}");
        }
    }

    /// The schema registry timeout has no default of its own: with neither
    /// field set the accessor yields `None`, which leaves the HTTP client's own
    /// timeout in place.  Both spellings reach one field, so writing both is
    /// rejected as a duplicate.
    #[test]
    fn registry_timeout_accepts_both_spellings() {
        for (json, expected) in [
            (r#"{}"#, None),
            (
                r#"{"registry_timeout": "100ms"}"#,
                Some(ConfigDuration::from_millis(100)),
            ),
            (
                r#"{"registry_timeout_secs": 10}"#,
                Some(ConfigDuration::from_secs(10)),
            ),
        ] {
            let config: AvroSchemaRegistryConfig = serde_json::from_str(json).unwrap();
            assert_eq!(config.registry_timeout, expected, "parsing {json}");
        }

        // Both spellings reach one field, so writing both is a duplicate.
        let error = serde_json::from_str::<AvroSchemaRegistryConfig>(
            r#"{"registry_timeout": "100ms", "registry_timeout_secs": 10}"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("duplicate field `registry_timeout`"),
            "{error}"
        );
    }
}
