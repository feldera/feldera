//! Semantic checks run only after the complete configuration decodes.
//! Keep their order aligned with the Java validators: it is observable in C0.

mod transport;

use crate::{decode::blank, quantity::Quantity};
use feldera_sql_source::java_whitespace;
use serde_json::{Map, Value};

pub(crate) struct Diagnostic {
    pub warning: bool,
    /// None points at the configuration value; Some points at a field key.
    pub field: Option<String>,
    pub message: String,
}

fn warn(out: &mut Vec<Diagnostic>, field: Option<&str>, message: impl Into<String>) {
    out.push(Diagnostic {
        warning: true,
        field: field.map(str::to_owned),
        message: message.into(),
    });
}

fn quantity(
    supplied: &Map<String, Value>,
    out: &mut Vec<Diagnostic>,
    names: (&str, &str),
    kind: Quantity,
    minimum: u128,
    required: bool,
) {
    let (current, legacy) = names;
    let get = |path: &str| match path.split_once('/') {
        Some((parent, key)) => supplied.get(parent)?.get(key),
        None => supplied.get(path),
    };
    let (field, value) = match (get(current), get(legacy)) {
        (Some(_), Some(_)) => {
            warn(
                out,
                Some(legacy),
                format!("{legacy:?} is another spelling of {current:?}; write one of the two"),
            );
            return;
        }
        (Some(value), None) => (current, value),
        (None, Some(value)) => (legacy, value),
        (None, None) => return,
    };
    if value.is_null() {
        if required {
            warn(
                out,
                Some(field),
                format!("{field:?} cannot be null; remove it to use the default"),
            );
        }
        return;
    }
    match kind.parse(value) {
        None => warn(
            out,
            Some(field),
            format!(
                "{field:?}: invalid {}",
                match kind {
                    Quantity::Duration { .. } => "duration",
                    Quantity::Size => "size",
                    Quantity::Expiry => "duration or {secs, nanos} expiry",
                }
            ),
        ),
        Some(n) if n < minimum => warn(
            out,
            Some(field),
            format!("{field:?} is below the minimum of {minimum}"),
        ),
        Some(_) => {}
    }
}

pub(crate) fn validate(
    name: &str,
    config: &Map<String, Value>,
    supplied: &Map<String, Value>,
) -> Result<Vec<Diagnostic>, String> {
    let mut out = Vec::new();
    let seconds = Quantity::Duration {
        bare_nanos: 1_000_000_000,
    };
    let durations: &[(&str, &str)] = match name {
        "KafkaInputConfig" => &[("group_join_timeout", "group_join_timeout_secs")],
        "KafkaOutputConfig" => &[("initialization_timeout", "initialization_timeout_secs")],
        "AvroParserConfig" | "AvroEncoderConfig" => {
            &[("registry_timeout", "registry_timeout_secs")]
        }
        "UrlInputConfig" => &[("pause_linger", "pause_timeout")],
        "PubSubInputConfig" => &[
            ("timeout", "timeout_seconds"),
            ("connect_timeout", "connect_timeout_seconds"),
        ],
        _ => &[],
    };
    for &names in durations {
        quantity(supplied, &mut out, names, seconds, 0, false);
    }
    match name {
        "NatsInputConfig" => transport::nats(config, supplied, &mut out)?,
        "PostgresCdcReaderConfig" => transport::postgres_cdc(config, supplied, &mut out)?,
        "KafkaOutputConfig" => transport::required(config, &["topic"], false, &mut out)?,
        "S3InputConfig" => transport::required(config, &["region", "bucket_name"], true, &mut out)?,
        "S2OutputConfig" => {
            transport::required(config, &["basin", "stream", "auth_token"], true, &mut out)?
        }
        "S2InputConfig" => transport::s2_input(config, supplied, &mut out)?,
        "DynamoDBWriterConfig" => transport::dynamodb(config, supplied, &mut out)?,
        "PostgresWriterConfig" => transport::postgres_writer(config, supplied, &mut out)?,
        "PostgresReaderConfig" => {
            // The Java validator short-circuits after the first missing field.
            for field in ["uri", "query"] {
                if blank(&config[field]) {
                    warn(
                        &mut out,
                        Some(field),
                        format!("required field {field:?} is missing or empty"),
                    );
                    break;
                }
            }
        }
        "KafkaInputConfig" => {
            let count = config["topics"].as_array().map_or(0, Vec::len);
            if count == 0 && blank(&config["topic"]) {
                warn(&mut out, None, "required field \"topic\" is missing or empty (or use the legacy \"topics\" form)");
            } else if count > 0 && !blank(&config["topic"]) {
                warn(
                    &mut out,
                    Some("topics"),
                    "\"topic\" and the legacy \"topics\" are mutually exclusive",
                );
            } else if count > 1 {
                warn(
                    &mut out,
                    Some("topics"),
                    format!("the legacy \"topics\" accepts exactly one topic, not {count}"),
                );
            }
        }
        "AvroParserConfig" | "AvroEncoderConfig" => {
            if name == "AvroParserConfig" {
                if config["registry_urls"].is_null() {
                    out.push(Diagnostic {
                        warning: false,
                        field: Some("registry_urls".into()),
                        message: "\"registry_urls\" cannot be null. Remove it to use the default"
                            .into(),
                    });
                } else if !config["schema"].is_null()
                    && config["registry_urls"]
                        .as_array()
                        .is_some_and(|v| !v.is_empty())
                {
                    warn(
                        &mut out,
                        Some("schema"),
                        "\"schema\" and \"registry_urls\" are mutually exclusive",
                    );
                }
            } else if !config["cdc_field"].is_null() && config["update_format"] != "raw" {
                warn(
                    &mut out,
                    Some("cdc_field"),
                    "\"cdc_field\" is only valid with \"update_format\": \"raw\"",
                );
            }
            if !config["registry_authorization_token"].is_null()
                && (!config["registry_username"].is_null()
                    || !config["registry_password"].is_null())
            {
                warn(&mut out, Some("registry_authorization_token"), "\"registry_authorization_token\" is mutually exclusive with \"registry_username\" and \"registry_password\"");
            }
        }
        "IcebergReaderConfig" => iceberg(config, &mut out),
        "CsvParserConfig" | "CsvEncoderConfig" => {
            let fields: &[&str] = if name == "CsvParserConfig" {
                &["delimiter", "quote", "escape", "comment"]
            } else {
                &["delimiter"]
            };
            for &field in fields {
                if let Some(value) = config[field].as_str().filter(|s| !s.is_ascii()) {
                    warn(
                        &mut out,
                        Some(field),
                        format!("field {field:?} must be an ASCII character; got '{value}'"),
                    );
                }
            }
            if name == "CsvParserConfig" && out.is_empty() && config["delimiter"] == config["quote"]
            {
                warn(
                    &mut out,
                    Some("delimiter"),
                    "fields \"delimiter\" and \"quote\" must be different characters",
                );
            }
        }
        "JsonEncoderConfig" if config["update_format"] != "debezium" => {
            if let Some(field) = ["key_fields", "tombstones_on_delete"]
                .into_iter()
                .find(|field| !config[*field].is_null())
            {
                warn(
                    &mut out,
                    Some(field),
                    format!("{field:?} is only valid with \"update_format\": \"debezium\""),
                );
            }
        }
        "PubSubInputConfig" => {
            if !config["snapshot"].is_null() && !config["timestamp"].is_null() {
                warn(
                    &mut out,
                    Some("snapshot"),
                    "\"snapshot\" and \"timestamp\" are mutually exclusive",
                );
            }
        }
        "ClockConfig" => quantity(
            supplied,
            &mut out,
            ("clock_resolution", "clock_resolution_usecs"),
            Quantity::Duration { bare_nanos: 1_000 },
            1,
            false,
        ),
        "FileInputConfig" => quantity(
            supplied,
            &mut out,
            ("buffer_size", "buffer_size_bytes"),
            Quantity::Size,
            0,
            false,
        ),
        "UrlInputConfig" => {}
        "DeltaTableWriterConfig" => {
            if config["threads"].as_i64() == Some(0) {
                warn(
                    &mut out,
                    Some("threads"),
                    "\"threads\" must be greater than 0",
                );
            }
            if let Some(value) = config["log_retention_duration"].as_str() {
                if let Err(reason) = delta_interval(value) {
                    warn(
                        &mut out,
                        Some("log_retention_duration"),
                        format!("invalid \"log_retention_duration\" value \"{value}\": {reason}"),
                    );
                }
            }
        }
        "DeltaTableReaderConfig" => delta_reader(config, &mut out),
        "HttpOutputConfig"
        | "FileOutputConfig"
        | "JsonParserConfig"
        | "JsonEncoderConfig"
        | "ParquetParserConfig"
        | "ParquetEncoderConfig"
        | "RawParserConfig"
        | "RedisOutputConfig" => {}
        _ => return Err(format!("unsupported connector configuration class {name}")),
    }
    Ok(out)
}

// Java String.strip and Pattern's default \s use different whitespace sets.
fn delta_interval(value: &str) -> Result<(), String> {
    let mut words = value
        .trim_matches(java_whitespace)
        .split(|c| matches!(c, ' ' | '\t'..='\r'))
        .filter(|s| !s.is_empty());
    let (Some(prefix), Some(count), Some(unit), None) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        return Err("expected format \"interval <N> <unit>\" (e.g. \"interval 30 days\")".into());
    };
    if prefix != "interval" {
        return Err("expected the value to start with lowercase \"interval\"".into());
    }
    let count = feldera_sql_source::ascii_decimal_characters(count)
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| {
            format!("cannot parse '{count}' as integer: For input string: \"{count}\"")
        })?;
    if count < 0 {
        return Err("interval cannot be negative".into());
    }
    match unit.strip_suffix('s').unwrap_or(unit) {
        "nanosecond" | "microsecond" | "millisecond" | "second" | "minute" | "hour" | "day" | "week" => Ok(()),
        _ => Err(format!("unknown unit '{unit}'; expected one of nanosecond[s], microsecond[s], millisecond[s], second[s], minute[s], hour[s], day[s], week[s]")),
    }
}

fn delta_reader(config: &Map<String, Value>, out: &mut Vec<Diagnostic>) {
    let Some(mode) = config["mode"].as_str() else {
        warn(out, None, "required field \"mode\" is missing");
        return;
    };
    if !config["version"].is_null() && !config["datetime"].is_null() {
        warn(
            out,
            Some("version"),
            "\"version\" and \"datetime\" are mutually exclusive",
        );
    }
    if !config["snapshot_filter"].is_null() && !matches!(mode, "snapshot" | "snapshot_and_follow") {
        warn(out, Some("snapshot_filter"), "\"snapshot_filter\" is only valid with \"mode\": \"snapshot\" or \"snapshot_and_follow\"");
    }
    for field in ["cdc_delete_filter", "cdc_order_by"] {
        if mode != "cdc" && !config[field].is_null() {
            warn(
                out,
                Some(field),
                format!("{field:?} is only valid with \"mode\": \"cdc\""),
            );
        }
    }
    if out.is_empty() && blank(&config["uri"]) {
        warn(
            out,
            Some("uri"),
            "required field \"uri\" is missing or empty",
        );
    }
}

fn iceberg(config: &Map<String, Value>, out: &mut Vec<Diagnostic>) {
    if config["mode"].is_null() {
        warn(out, None, "required field \"mode\" is missing");
        return;
    }
    if !config["snapshot_id"].is_null() && !config["datetime"].is_null() {
        warn(
            out,
            Some("snapshot_id"),
            "\"snapshot_id\" and \"datetime\" are mutually exclusive",
        );
    }
    let catalog = config["catalog_type"].as_str();
    if catalog.is_none() && config["metadata_location"].is_null() {
        warn(out, None, "missing metadata location: specify an Iceberg catalog via \"catalog_type\" or provide a table metadata location via \"metadata_location\"");
    } else if catalog.is_some() && !config["metadata_location"].is_null() {
        warn(
            out,
            Some("metadata_location"),
            "\"metadata_location\" is not supported when \"catalog_type\" is set",
        );
    }
    if catalog.is_none() && !config["table_name"].is_null() {
        warn(
            out,
            Some("table_name"),
            "\"table_name\" is only valid when \"catalog_type\" is set",
        );
    } else if catalog.is_some() && config["table_name"].is_null() {
        warn(
            out,
            None,
            "\"table_name\" must be specified when \"catalog_type\" is set",
        );
    }
    for (kind, fields, missing) in [
        ("glue", "warehouse endpoint access-key-id secret-access-key profile-name region session-token id",
         "missing Iceberg warehouse location—set \"glue.warehouse\" when using \"catalog_type\": \"glue\""),
        ("rest", "uri warehouse oauth2-server-uri credential token scope prefix headers audience resource",
         "missing Iceberg REST catalog URI—set \"rest.uri\" when using \"catalog_type\": \"rest\""),
        ("s3tables", "table-bucket-arn endpoint access-key-id secret-access-key session-token profile-name region",
         "missing S3 table bucket ARN—set \"s3tables.table-bucket-arn\" when using \"catalog_type\": \"s3tables\""),
    ] {
        for (i, field) in fields.split_whitespace().enumerate() {
            let field = format!("{kind}.{field}");
            if catalog == Some(kind) {
                if i == 0 && config[&field].is_null() { warn(out, None, missing); }
            } else if !config[&field].is_null() {
                warn(out, Some(&field), format!("{field:?} is only valid when \"catalog_type\": {kind:?}"));
            }
        }
    }
}
