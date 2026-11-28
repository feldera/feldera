//! Semantic checks for input positions and database writer modes.

use super::{quantity, warn, Diagnostic};
use crate::{decode::java_whitespace, quantity::Quantity};
use serde_json::{Map, Value};

type Fields = Map<String, Value>;

// Some reference validators dereference explicit JSON nulls. A schema default
// applies only to a missing field. Keep an unverified null out of a successful preview.
fn string<'a>(config: &'a Fields, key: &str) -> Result<&'a str, String> {
    config[key]
        .as_str()
        .ok_or_else(|| format!("unsupported explicit null in connector field {key:?}"))
}

pub(super) fn required(
    config: &Fields,
    keys: &[&str],
    located: bool,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    for &key in keys {
        if string(config, key)?.chars().all(java_whitespace) {
            warn(
                out,
                located.then_some(key),
                format!("required field {key:?} is missing or empty"),
            );
        }
    }
    Ok(())
}

pub(super) fn s2_input(
    config: &Fields,
    supplied: &Fields,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    required(config, &["basin", "stream", "auth_token"], true, out)?;
    if let Some(start) = supplied.get("start_from") {
        let valid = match start {
            Value::String(s) => matches!(s.as_str(), "Beginning" | "Tail"),
            Value::Object(obj) if obj.len() == 1 => obj.iter().any(|(key, n)| {
                matches!(key.as_str(), "SeqNum" | "Timestamp" | "TailOffset")
                    && n.as_i64().is_some_and(|n| n >= 0)
            }),
            _ => false,
        };
        if !valid {
            warn(out, Some("start_from"), "\"start_from\" must be \"Beginning\", \"Tail\", or an object containing exactly one of \"SeqNum\", \"Timestamp\", or \"TailOffset\" with a non-negative integer value");
        }
    }
    Ok(())
}

fn buffer_size(supplied: &Fields, out: &mut Vec<Diagnostic>) {
    quantity(
        supplied,
        out,
        ("max_buffer_size", "max_buffer_size_bytes"),
        Quantity::Size,
        1,
        true,
    );
}

pub(super) fn dynamodb(
    config: &Fields,
    supplied: &Fields,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    let name = string(config, "table")?;
    let length = name.encode_utf16().count();
    if name.chars().all(java_whitespace) {
        warn(out, Some("table"), "\"table\" cannot be empty");
    } else if !(3..=255).contains(&length) {
        warn(out, Some("table"), format!("table name \"{name}\" is {length} character(s); DynamoDB requires 3–255 characters"));
    } else if !name
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        warn(out, Some("table"), format!("table name \"{name}\" contains invalid characters; DynamoDB requires [a-zA-Z0-9_.-]"));
    }
    if string(config, "region")?.chars().all(java_whitespace) {
        warn(out, Some("region"), "\"region\" cannot be empty");
    }
    let (mode, maximum) = if config["write_mode"] == "batch" {
        ("batch", 25)
    } else {
        ("transactional", 100)
    };
    if config["batch_size"]
        .as_i64()
        .is_some_and(|n| n == 0 || n > maximum)
    {
        warn(
            out,
            Some("batch_size"),
            format!("\"batch_size\" must be between 1 and {maximum} for \"{mode}\" write mode"),
        );
    }
    threads(config, out);
    buffer_size(supplied, out);
    if config["max_concurrent_requests"] == 0 {
        warn(
            out,
            Some("max_concurrent_requests"),
            "\"max_concurrent_requests\" must be greater than 0",
        );
    }
    if config["aws_access_key_id"].is_null() != config["aws_secret_access_key"].is_null() {
        warn(
            out,
            None,
            "\"aws_access_key_id\" and \"aws_secret_access_key\" must be specified together",
        );
    }
    Ok(())
}

fn threads(config: &Fields, out: &mut Vec<Diagnostic>) {
    if config["threads"] == 0 {
        warn(out, Some("threads"), "\"threads\" must be at least 1");
    }
}

pub(super) fn postgres_writer(
    config: &Fields,
    supplied: &Fields,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    buffer_size(supplied, out);
    match string(config, "mode")? {
        "cdc" => {
            for key in ["cdc_op_column", "cdc_ts_column"] {
                let column = string(config, key)?;
                if column.chars().all(java_whitespace) {
                    warn(
                        out,
                        Some(key),
                        format!("{key:?} cannot be empty in CDC mode"),
                    );
                } else if !column.is_ascii() {
                    warn(
                        out,
                        Some(key),
                        format!("{key:?} must contain only ASCII characters"),
                    );
                }
            }
            if config["on_conflict_do_nothing"] == true {
                warn(
                    out,
                    Some("on_conflict_do_nothing"),
                    "\"on_conflict_do_nothing\" is not supported in CDC mode",
                );
            }
        }
        "materialized" => {
            for (key, default) in [
                ("cdc_ts_column", "__feldera_ts"),
                ("cdc_op_column", "__feldera_op"),
            ] {
                let column = string(config, key)?;
                if column != default && !column.chars().all(java_whitespace) {
                    warn(
                        out,
                        Some(key),
                        format!("{key:?} must not be set in MATERIALIZED mode"),
                    );
                }
            }
        }
        _ => return Err("unsupported PostgreSQL writer mode".into()),
    }
    threads(config, out);
    Ok(())
}

pub(super) fn nats(
    config: &Fields,
    supplied: &Fields,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    required(config, &["stream_name"], true, out)?;
    let seconds = Quantity::Duration {
        bare_nanos: 1_000_000_000,
    };
    for names in [
        ("inactivity_timeout", "inactivity_timeout_secs"),
        ("retry_interval", "retry_interval_secs"),
    ] {
        quantity(supplied, out, names, seconds, 1_000_000_000, false);
    }
    if let Some(connection) = config["connection_config"].as_object() {
        if string(connection, "server_url")?
            .chars()
            .all(java_whitespace)
        {
            warn(
                out,
                Some("connection_config/server_url"),
                "required field \"connection_config.server_url\" is missing or empty",
            );
        }
        for names in [
            (
                "connection_config/connection_timeout",
                "connection_config/connection_timeout_secs",
            ),
            (
                "connection_config/request_timeout",
                "connection_config/request_timeout_secs",
            ),
        ] {
            quantity(supplied, out, names, seconds, 0, false);
        }
    } else {
        warn(out, None, "required field \"connection_config\" is missing");
    }
    if let Some(consumer) = config["consumer_config"].as_object() {
        if consumer["deliver_policy"].is_null() {
            warn(
                out,
                Some("consumer_config/deliver_policy"),
                "required field \"consumer_config.deliver_policy\" is missing",
            );
        }
        quantity(
            supplied,
            out,
            ("consumer_config/max_expiry", "consumer_config/max_expires"),
            Quantity::Expiry,
            0,
            false,
        );
    } else {
        warn(out, None, "required field \"consumer_config\" is missing");
    }
    Ok(())
}

pub(super) fn postgres_cdc(
    config: &Fields,
    supplied: &Fields,
    out: &mut Vec<Diagnostic>,
) -> Result<(), String> {
    for field in ["uri", "publication", "source_table"] {
        if crate::decode::blank(&config[field]) {
            warn(
                out,
                Some(field),
                format!("required field {field:?} is missing or empty"),
            );
            break;
        }
    }
    let number = |group: &str, field: &str| {
        let v = &config[group][field];
        v.as_f64()
            .or_else(|| v.as_str()?.parse::<f64>().ok())
            .ok_or_else(|| format!("unsupported explicit null in connector field {group:?}"))
    };
    let ratio = number("batch", "memory_budget_ratio")?;
    if ratio <= 0.0 || ratio > 1.0 {
        warn(
            out,
            Some("batch/memory_budget_ratio"),
            "\"batch.memory_budget_ratio\" must be in the (0.0, 1.0] interval",
        );
    }
    quantity(
        supplied,
        out,
        ("batch/max_size", "batch/max_bytes"),
        Quantity::Size,
        1,
        true,
    );
    let activate = number("memory_backpressure", "activate_threshold")?;
    let resume = number("memory_backpressure", "resume_threshold")?;
    if activate <= 0.0 || activate > 1.0 {
        warn(
            out,
            Some("memory_backpressure/activate_threshold"),
            "\"memory_backpressure.activate_threshold\" must be in the (0.0, 1.0] interval",
        );
    }
    if resume < 0.0 || resume >= 1.0 {
        warn(
            out,
            Some("memory_backpressure/resume_threshold"),
            "\"memory_backpressure.resume_threshold\" must be in the [0.0, 1.0) interval",
        );
    }
    if resume >= activate {
        warn(out, Some("memory_backpressure/resume_threshold"), "\"memory_backpressure.resume_threshold\" must be lower than \"memory_backpressure.activate_threshold\"");
    }
    Ok(())
}
