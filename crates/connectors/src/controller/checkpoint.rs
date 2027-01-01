use feldera_datetime::DateTime;
use feldera_types::{
    adapter_stats::ConnectorError, checkpoint::CheckpointMetadata, config::PipelineConfig,
    coordination::InputDistribution,
};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use crate::{
    controller::stats::{InputEndpointMetrics, InputEndpointStatus, OutputEndpointStatus},
    transport::Step,
};

/// Initial offsets for the input endpoints in a [Checkpoint].
///
/// This is a subset of [StepMetadata](crate::controller::StepMetadata) that is
/// useful for seeking input endpoints to a starting point.
#[derive(Clone, Serialize, Deserialize, Debug, Default)]
pub struct CheckpointOffsets(
    /// Maps from an input endpoint name to its metadata.
    pub HashMap<String, JsonValue>,
);

/// Checkpoint for a pipeline.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Checkpoint {
    /// The circuit's checkpoint.
    pub circuit: Option<CheckpointMetadata>,

    /// Step number.
    pub step: Step,

    /// Pipeline configuration.
    pub config: PipelineConfig,

    /// Number of records processed.
    pub processed_records: u64,

    /// The engine's per-transaction counter at checkpoint time.
    ///
    /// Restored on startup so transaction ids are reproduced across replay
    /// and continue monotonically afterward, rather than restarting at 0.
    #[serde(default)]
    pub transaction_number: u64,

    /// Time at which the ultimate ancestor pipeline process of this
    /// checkpoint started.
    #[serde(
        with = "feldera_datetime::rfc3339::epoch_seconds",
        default = "unix_epoch"
    )]
    pub initial_start_time: Timestamp,

    /// Initial offsets for the input endpoints.
    pub input_metadata: CheckpointOffsets,

    /// Statistics for the input endpoints.
    #[serde(default)]
    pub input_statistics: HashMap<String, CheckpointInputEndpointMetrics>,

    /// Statistics for the output endpoints.
    #[serde(default)]
    pub output_statistics: HashMap<String, CheckpointOutputEndpointMetrics>,

    /// The distribution of the distributed input connectors that this host
    /// used (see `CoordinationActivate::input_distribution`).
    ///
    /// A distributed connector's resume state on each host covers only the
    /// part of the input that its distribution gave that host, so resuming
    /// from this checkpoint must keep the distribution.  This is empty without
    /// a coordinator and in checkpoints that predate distributed connectors.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub input_distribution: BTreeMap<String, InputDistribution>,

    /// The host that the coordinator assigned each output stream of a
    /// multihost pipeline to (see `CoordinationActivate::output_assignment`).
    ///
    /// The state of a materialized view or index is on the workers of its
    /// host, so a restart must keep the assignment.  The coordinator reads it
    /// from here to do that.  This is `None` for a pipeline that is not
    /// multihost and in checkpoints that predate this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_assignment: Option<BTreeMap<String, usize>>,

    /// Where a multihost pipeline kept the integrals of its materialized views
    /// when it wrote this checkpoint.
    ///
    /// The integrals' state is stored under names that include their workers,
    /// so a pipeline that keeps them elsewhere finds no state for them and
    /// rebuilds them, which the pipeline diff must then report.
    #[serde(default)]
    pub view_integrals: ViewIntegrals,

    /// Version of the runtime that wrote this checkpoint, the same value that
    /// the pipeline reports as `runtime_version` in its status.  This is
    /// `None` in checkpoints that predate this field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_version: Option<String>,
}

/// Returns the version of this runtime: the same value that the pipeline
/// reports as `runtime_version` in its status.
pub fn runtime_version() -> &'static str {
    // A pipeline-manager older than FELDERA_RUNTIME_VERSION still sets the
    // override, which holds the resolved git SHA of the selected runtime.
    option_env!("FELDERA_RUNTIME_VERSION")
        .or(option_env!("FELDERA_RUNTIME_OVERRIDE"))
        .unwrap_or(env!("CARGO_PKG_VERSION"))
}

/// Where a multihost pipeline keeps the integrals of its materialized views.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewIntegrals {
    /// Each one on the host that writes the view's output connectors.  This is
    /// the layout of checkpoints that predate [Checkpoint::view_integrals].
    #[default]
    OneHost,

    /// Sharded over all of the workers of all of the hosts.
    AllHosts,
}

impl Checkpoint {
    pub fn display_summary(&self) -> String {
        // The position of a connector can hold values of the data, for
        // example an object key with a partition value or a bound of a
        // timestamp column. The summary names the connectors that have one.
        let mut input_metadata = self
            .input_metadata
            .0
            .keys()
            .map(|name| format!("    {name}"))
            .collect::<Vec<_>>();
        input_metadata.sort();
        let input_metadata = input_metadata.join("\n");

        // The stored error texts can quote records, so the summary has the
        // numbers of the errors and not their texts.
        let input_statistics = self
            .input_statistics
            .iter()
            .map(|(name, value)| {
                let value = serde_json::json!({
                    "circuit_input_records": value.circuit_input_records,
                    "circuit_input_bytes": value.circuit_input_bytes,
                    "num_transport_errors": value.num_transport_errors,
                    "num_parse_errors": value.num_parse_errors,
                });
                format!("    {name}: {value}")
            })
            .collect::<Vec<_>>()
            .join("\n");

        let output_statistics = self
            .output_statistics
            .iter()
            .map(|(name, value)| {
                let value = serde_json::json!({
                    "transmitted_records": value.transmitted_records,
                    "transmitted_bytes": value.transmitted_bytes,
                    "num_encode_errors": value.num_encode_errors,
                    "num_transport_errors": value.num_transport_errors,
                    "snapshot_sent": value.snapshot_sent,
                });
                format!("    {name}: {value}")
            })
            .collect::<Vec<_>>()
            .join("\n");

        let checkpoint_timestamp = self
            .circuit
            .as_ref()
            .and_then(|circuit| circuit.uuid.get_timestamp())
            .and_then(|timestamp| {
                let (seconds, nanosecond) = timestamp.to_unix();
                DateTime::from_epoch_seconds(seconds as i64, nanosecond)
            })
            .map(|timestamp| timestamp.to_rfc3339())
            .unwrap_or_else(|| "Unknown".to_string());

        format!(
            r#"Checkpoint made at step {}:
  Runtime version: {}
  Initial pipeline start time: {}
  Checkpoint timestamp: {}
  Records processed before the checkpoint: {}
  Checkpoint metadata: {}
  Input connectors with a checkpointed position (positions withheld):
{}
  Checkpointed input connector metrics:
{}
  Checkpointed output connector metrics:
{}"#,
            self.step,
            self.runtime_version.as_deref().unwrap_or("Unknown"),
            DateTime::from(self.initial_start_time).format_utc("%F %T%.f %Z"),
            checkpoint_timestamp,
            self.processed_records,
            if let Some(circuit) = &self.circuit {
                serde_json::to_string(circuit).unwrap()
            } else {
                "None".to_string()
            },
            input_metadata,
            input_statistics,
            output_statistics
        )
    }
}

/// Checkpoint for the statistics for an input endpoint.
///
/// This is the checkpointed form of [InputEndpointMetrics] and of the
/// recent error messages associated with the endpoint.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CheckpointInputEndpointMetrics {
    /// Number of records pushed from the endpoint's queue to the circuit.
    pub circuit_input_records: u64,

    /// Number of bytes pushed from the endpoint's queue to the circuit.
    pub circuit_input_bytes: u64,

    /// Number of transport errors.
    pub num_transport_errors: u64,

    /// Number of parse errors.
    pub num_parse_errors: u64,

    /// Recent transport error messages captured at checkpoint time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transport_errors: Vec<ConnectorError>,

    /// Recent parse error messages captured at checkpoint time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parse_errors: Vec<ConnectorError>,
}

impl CheckpointInputEndpointMetrics {
    pub fn from_endpoint_status(status: &InputEndpointStatus) -> Self {
        Self {
            circuit_input_records: status.metrics.circuit_input_records.load(Ordering::Relaxed),
            circuit_input_bytes: status.metrics.circuit_input_bytes.load(Ordering::Relaxed),
            num_transport_errors: status.metrics.num_transport_errors.load(Ordering::Relaxed),
            num_parse_errors: status.metrics.num_parse_errors.load(Ordering::Relaxed),
            transport_errors: status.transport_errors.lock().unwrap().to_api_type(),
            parse_errors: status.parse_errors.lock().unwrap().to_api_type(),
        }
    }
}

impl From<&CheckpointInputEndpointMetrics> for InputEndpointMetrics {
    fn from(value: &CheckpointInputEndpointMetrics) -> Self {
        Self {
            total_bytes: AtomicU64::new(value.circuit_input_bytes),
            total_records: AtomicU64::new(value.circuit_input_records),
            buffered_records: AtomicU64::new(0),
            buffered_bytes: AtomicU64::new(0),
            circuit_input_records: AtomicU64::new(value.circuit_input_records),
            circuit_input_bytes: AtomicU64::new(value.circuit_input_bytes),
            latest_batch_records: AtomicU64::new(0),
            latest_batch_bytes: AtomicU64::new(0),
            num_transport_errors: AtomicU64::new(value.num_transport_errors),
            num_parse_errors: AtomicU64::new(value.num_parse_errors),
            end_of_input: AtomicBool::new(false),
            processing_latency_micros_histogram: Mutex::new(
                InputEndpointMetrics::processing_latency_histogram(),
            ),
            completion_latency_micros_histogram: Mutex::new(
                InputEndpointMetrics::completion_latency_histogram(),
            ),
        }
    }
}

/// Checkpoint for the statistics for an output endpoint.
///
/// This is the checkpointed form of [`super::stats::OutputEndpointMetrics`] and of the
/// recent error messages associated with the endpoint.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CheckpointOutputEndpointMetrics {
    /// Records sent on the underlying transport (HTTP, Kafka, etc.)  to the
    /// endpoint.
    pub transmitted_records: u64,

    /// Bytes sent on the underlying transport (HTTP, Kafka, etc.)  to the
    /// endpoint.
    pub transmitted_bytes: u64,

    /// Number of encoding errors.
    pub num_encode_errors: u64,

    /// Number of transport errors.
    pub num_transport_errors: u64,

    /// Recent encode error messages captured at checkpoint time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub encode_errors: Vec<ConnectorError>,

    /// Recent transport error messages captured at checkpoint time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub transport_errors: Vec<ConnectorError>,

    /// `true` once the endpoint has delivered its initial snapshot (or
    /// initialized to `true` when `send_snapshot` was `false`). Preserved
    /// across restart so resuming from a checkpoint does not re-send the
    /// snapshot. Cleared when the connector is modified across a restart, to
    /// force a fresh snapshot.
    #[serde(default)]
    pub snapshot_sent: bool,
}

impl CheckpointOutputEndpointMetrics {
    /// Build the checkpoint form from the live endpoint status. `snapshot_sent`
    /// is read from the controller's [`super::OutputEndpointControl`] (which lives
    /// alongside the endpoint rather than in [`OutputEndpointStatus`]) and
    /// passed in explicitly.
    pub fn from_endpoint_status(status: &OutputEndpointStatus, snapshot_sent: bool) -> Self {
        let snapshot = status.metrics.snapshot();
        Self {
            // What the endpoint had transmitted when the checkpoint started.
            // `CheckpointThread` replaces both figures with what it had
            // transmitted once it caught up with the checkpoint, which is what
            // the checkpoint needs; these stand only for an endpoint that goes
            // away before it gets there.
            transmitted_records: snapshot.transmitted_records,
            transmitted_bytes: snapshot.transmitted_bytes,

            // We can't predict how many errors there will be by the time we
            // commit.
            num_encode_errors: snapshot.num_encode_errors,
            num_transport_errors: snapshot.num_transport_errors,

            encode_errors: status.encode_errors.lock().unwrap().to_api_type(),
            transport_errors: status.transport_errors.lock().unwrap().to_api_type(),

            snapshot_sent,
        }
    }
}

/// This is only used if the checkpoint lacks an initial start time, which will
/// only happen if it is old enough that this feature did not exist when it was
/// written.
fn unix_epoch() -> Timestamp {
    Timestamp::UNIX_EPOCH
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use super::{
        Checkpoint, CheckpointInputEndpointMetrics, CheckpointOutputEndpointMetrics,
        runtime_version,
    };
    use crate::controller::stats::{ConnectorErrorList, MAX_CONNECTOR_ERRORS};
    use feldera_types::adapter_stats::ConnectorError;
    use feldera_types::secret_redaction::SecretRedactor;

    fn mk_error(index: u64, tag: Option<&str>, msg: &str) -> ConnectorError {
        ConnectorError {
            timestamp: "2026-04-22T12:00:00Z".parse().unwrap(),
            index,
            tag: tag.map(str::to_string),
            message: msg.to_string(),
            record: None,
            fatal: false,
        }
    }

    /// A checkpoint containing error messages round-trips through JSON
    /// serialization, and replaying the errors into a fresh
    /// `ConnectorErrorList` yields the same flat form.
    #[test]
    fn input_checkpoint_roundtrip_preserves_errors() {
        let original = CheckpointInputEndpointMetrics {
            circuit_input_records: 42,
            circuit_input_bytes: 1024,
            num_transport_errors: 2,
            num_parse_errors: 1,
            transport_errors: vec![
                mk_error(0, Some("kafka"), "broker unavailable"),
                ConnectorError {
                    fatal: true,
                    ..mk_error(1, Some("kafka"), "offset out of range")
                },
            ],
            parse_errors: vec![ConnectorError {
                record: Some("unexpected token".into()),
                ..mk_error(0, None, "bad JSON: unexpected token")
            }],
        };

        let json = serde_json::to_string(&original).unwrap();
        let restored: CheckpointInputEndpointMetrics = serde_json::from_str(&json).unwrap();

        assert_eq!(restored.num_transport_errors, 2);
        assert_eq!(restored.num_parse_errors, 1);

        // Replay into a ConnectorErrorList (what InputEndpointStatus::new does).
        let transport = ConnectorErrorList::from_api_type(
            restored.transport_errors.clone(),
            &SecretRedactor::new(),
        );
        let parse = ConnectorErrorList::from_api_type(
            restored.parse_errors.clone(),
            &SecretRedactor::new(),
        );

        assert_eq!(transport.to_api_type(), original.transport_errors);
        assert_eq!(parse.to_api_type(), original.parse_errors);
    }

    #[test]
    fn input_checkpoint_accepts_error_without_record() {
        let old = serde_json::json!({
            "circuit_input_records": 1,
            "circuit_input_bytes": 7,
            "num_transport_errors": 0,
            "num_parse_errors": 1,
            "parse_errors": [{"timestamp": "2026-04-22T12:00:00Z", "index": 1, "message": "bad row"}]
        });
        let checkpoint: CheckpointInputEndpointMetrics = serde_json::from_value(old).unwrap();
        let list =
            ConnectorErrorList::from_api_type(checkpoint.parse_errors, &SecretRedactor::new());
        let errors = list.to_api_type();
        assert_eq!(errors[0].record, None);
        assert_eq!(errors[0].message, "bad row");
    }

    #[test]
    fn output_checkpoint_roundtrip_preserves_errors() {
        let original = CheckpointOutputEndpointMetrics {
            transmitted_records: 99,
            transmitted_bytes: 2048,
            num_encode_errors: 3,
            num_transport_errors: 1,
            encode_errors: vec![
                mk_error(0, Some("avro"), "schema mismatch"),
                mk_error(1, Some("avro"), "null field"),
                mk_error(2, None, "unknown"),
            ],
            transport_errors: vec![ConnectorError {
                fatal: true,
                ..mk_error(0, None, "permission denied")
            }],
            snapshot_sent: false,
        };

        let json = serde_json::to_string(&original).unwrap();
        let restored: CheckpointOutputEndpointMetrics = serde_json::from_str(&json).unwrap();
        let encode = ConnectorErrorList::from_api_type(
            restored.encode_errors.clone(),
            &SecretRedactor::new(),
        );

        assert_eq!(encode.to_api_type(), original.encode_errors);
        let transport =
            ConnectorErrorList::from_api_type(restored.transport_errors, &SecretRedactor::new());
        assert_eq!(transport.to_api_type(), original.transport_errors);
    }

    /// Old-format checkpoint (written before the error-list fields existed)
    /// must still deserialize — missing fields default to empty vectors
    /// which produce empty `ConnectorErrorList`s on restore, matching the
    /// behavior the pipeline had before this change.
    #[test]
    fn input_checkpoint_backcompat_accepts_missing_error_fields() {
        let old_format = r#"{
            "circuit_input_records": 7,
            "circuit_input_bytes": 128,
            "num_transport_errors": 0,
            "num_parse_errors": 0
        }"#;
        let m: CheckpointInputEndpointMetrics = serde_json::from_str(old_format).unwrap();

        assert_eq!(m.circuit_input_records, 7);
        assert!(m.transport_errors.is_empty());
        assert!(m.parse_errors.is_empty());
        assert!(
            ConnectorErrorList::from_api_type(m.transport_errors, &SecretRedactor::new())
                .to_api_type()
                .is_empty()
        );
    }

    /// A checkpoint written before output connectors could be paused has no
    /// `paused` field in its output connector configurations.  It must still
    /// open, with the connectors coming back running, which is how those
    /// pipelines behaved.
    #[test]
    fn checkpoint_backcompat_defaults_output_connector_to_running() {
        let old_format = serde_json::json!({
            "circuit": null,
            "step": 3,
            "config": {
                "workers": 4,
                "outputs": {
                    "v.c": {
                        "stream": "v",
                        "transport": { "name": "file_output", "config": { "path": "/dev/null" } },
                    },
                },
            },
            "processed_records": 100,
            "input_metadata": {},
        });

        let checkpoint: Checkpoint = serde_json::from_value(old_format).unwrap();
        let connector = &checkpoint.config.outputs["v.c"];

        assert!(!connector.connector_config.paused);
    }

    /// A checkpoint records the runtime version that wrote it, through a JSON
    /// round trip.  A checkpoint written before this field existed still
    /// opens, with an unknown version.
    #[test]
    fn checkpoint_runtime_version() {
        let old_format = serde_json::json!({
            "circuit": null,
            "step": 3,
            "config": { "workers": 4 },
            "processed_records": 100,
            "input_metadata": {},
        });
        let mut checkpoint: Checkpoint = serde_json::from_value(old_format).unwrap();
        assert_eq!(checkpoint.runtime_version, None);
        assert!(
            checkpoint
                .display_summary()
                .contains("Runtime version: Unknown")
        );

        checkpoint.runtime_version = Some(runtime_version().to_string());
        let json = serde_json::to_value(&checkpoint).unwrap();
        assert_eq!(json["runtime_version"], runtime_version());
        let checkpoint: Checkpoint = serde_json::from_value(json).unwrap();
        assert_eq!(
            checkpoint.runtime_version.as_deref(),
            Some(runtime_version())
        );
        assert!(
            checkpoint
                .display_summary()
                .contains(&format!("Runtime version: {}", runtime_version()))
        );
    }

    #[test]
    fn output_checkpoint_backcompat_accepts_missing_error_fields() {
        let old_format = r#"{
            "transmitted_records": 3,
            "transmitted_bytes": 64,
            "num_encode_errors": 0,
            "num_transport_errors": 0
        }"#;
        let m: CheckpointOutputEndpointMetrics = serde_json::from_str(old_format).unwrap();

        assert!(m.encode_errors.is_empty());
        assert!(m.transport_errors.is_empty());
    }

    /// Serializing a checkpoint whose error lists are empty must not emit
    /// the new fields as JSON keys, so checkpoint files written in the
    /// common case stay as compact as before. (Substring check uses
    /// quoted field names to avoid matching `num_transport_errors`.)
    #[test]
    fn input_checkpoint_omits_empty_error_fields_in_json() {
        let m = CheckpointInputEndpointMetrics::default();
        let json = serde_json::to_string(&m).unwrap();
        assert!(!json.contains("\"transport_errors\""));
        assert!(!json.contains("\"parse_errors\""));
    }

    /// A malformed checkpoint could hold more errors for a single tag than
    /// `MAX_CONNECTOR_ERRORS` (e.g. written by a build with a higher cap).
    /// `from_api_type` must drop the oldest excess so the in-memory list
    /// stays bounded; the newest entries are the ones kept.
    #[test]
    fn from_api_type_truncates_excess_per_tag() {
        let overflow = 5usize;
        let errors: Vec<ConnectorError> = (0..(MAX_CONNECTOR_ERRORS + overflow) as u64)
            .map(|i| mk_error(i, Some("kafka"), &format!("err {i}")))
            .collect();

        let restored =
            ConnectorErrorList::from_api_type(errors, &SecretRedactor::new()).to_api_type();

        assert_eq!(restored.len(), MAX_CONNECTOR_ERRORS);
        // The first `overflow` entries must have been dropped; the oldest
        // retained entry has index == overflow.
        assert_eq!(restored.first().unwrap().index, overflow as u64);
        assert_eq!(
            restored.last().unwrap().index,
            (MAX_CONNECTOR_ERRORS + overflow - 1) as u64
        );
    }
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod summary_test {
    use super::Checkpoint;

    /// The summary of a checkpoint goes to the log at each resume. The error
    /// texts that the checkpoint stores can quote records, so the summary has
    /// the numbers of the errors and not their texts.
    #[test]
    fn the_summary_has_no_stored_error_text() {
        const RECORD: &str = "record-value-2136";
        let error = serde_json::json!({
            "timestamp": "2026-12-15T10:00:00.000000Z",
            "index": 1,
            "tag": null,
            "message": format!("Parse error (event #3): invalid value {RECORD}"),
        });
        let checkpoint: Checkpoint = serde_json::from_value(serde_json::json!({
            "circuit": null,
            "step": 3,
            "config": { "workers": 4 },
            "processed_records": 100,
            "input_metadata": {
                "orders.s3": { "key": format!("customer={RECORD}/part-0.json") },
            },
            "input_statistics": {
                "orders.kafka": {
                    "circuit_input_records": 10,
                    "circuit_input_bytes": 100,
                    "num_transport_errors": 1,
                    "num_parse_errors": 5,
                    "transport_errors": [error],
                    "parse_errors": [error],
                },
            },
            "output_statistics": {
                "totals.http": {
                    "transmitted_records": 10,
                    "transmitted_bytes": 100,
                    "num_encode_errors": 6,
                    "num_transport_errors": 1,
                    "encode_errors": [error],
                    "transport_errors": [error],
                },
            },
        }))
        .unwrap();
        // The checkpoint has the texts.
        assert!(serde_json::to_string(&checkpoint).unwrap().contains(RECORD));
        let summary = checkpoint.display_summary();
        assert!(!summary.contains(RECORD), "{summary}");
        assert!(summary.contains("\"num_parse_errors\":5"), "{summary}");
        assert!(summary.contains("\"num_encode_errors\":6"), "{summary}");
        assert!(summary.contains("orders.kafka"), "{summary}");
        // A connector with a stored position is named, without the position.
        assert!(summary.contains("orders.s3"), "{summary}");
        assert!(!summary.contains("part-0.json"), "{summary}");
    }
}
