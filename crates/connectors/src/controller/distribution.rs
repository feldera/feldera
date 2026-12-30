//! Distributed input and output connectors.
//!
//! A distributed input connector runs on every host of a multihost pipeline,
//! and each host reads a different part of its input.  The coordinator decides
//! which connectors to distribute and tells each host through
//! `CoordinationActivate::input_distribution`.

use std::collections::{BTreeMap, BTreeSet};

use feldera_adapterlib::errors::controller::ConfigError;
use feldera_types::circuit::Layout;
use feldera_types::{
    config::{ConnectorConfig, TransportConfig},
    coordination::{InputDistribution, InputShard, legacy_output_distribution},
    program_schema::Relation,
};
use serde_json::Value as JsonValue;
use tracing::{info, warn};

/// The coordinator's instructions for one distributed input connector at
/// activation.
#[derive(Clone, Debug)]
pub struct ActivationInput {
    pub distribution: InputDistribution,

    /// See `CoordinationActivate::input_choices`.
    pub choice: Option<JsonValue>,

    /// Whether the coordinator synchronizes the connector (see
    /// `CoordinationActivate::synchronized_inputs`).
    pub synchronized: bool,
}

/// Returns the distribution of each distributed connector when this host
/// resumes from a checkpoint.  `current` is the distribution that the
/// coordinator computed now, and `checkpointed` is the one in the checkpoint.
///
/// The home host sets which part of the input each host reads (see
/// [InputDistribution::home]), and each host's checkpoint has its position
/// only in its own part.  The coordinator can now compute a different home
/// host than when the hosts wrote the checkpoint, for example because input
/// connectors were added or removed.  A new home host would give each host a
/// different part, and its checkpoint has no position for that part.
///
/// Thus, a connector that both distribute keeps the home host from the
/// checkpoint.  A connector that only `current` distributes uses the
/// coordinator's home host.  Every host resumes from the same checkpoint
/// step, so all of the hosts make the same choice.
pub fn resume_distribution(
    current: BTreeMap<String, InputDistribution>,
    checkpointed: &BTreeMap<String, InputDistribution>,
) -> BTreeMap<String, InputDistribution> {
    current
        .into_iter()
        .map(|(name, distribution)| match checkpointed.get(&name) {
            Some(&old) if old != distribution => {
                info!(
                    "{name}: keeping home host {} from the checkpoint instead of home host {} from the coordinator",
                    old.home, distribution.home
                );
                (name, old)
            }
            _ => (name, distribution),
        })
        .collect()
}

/// Returns an error if `config` sets `distributed` but its transport cannot
/// divide its input among hosts.
pub fn validate_distribution(
    endpoint_name: &str,
    config: &ConnectorConfig,
) -> Result<(), ConfigError> {
    if config.distributed && !config.transport.supports_distribution() {
        return Err(ConfigError::invalid_transport_configuration(
            endpoint_name,
            &format!(
                "the '{}' transport does not support the 'distributed' property",
                config.transport.name()
            ),
        ));
    }
    Ok(())
}

/// Returns whether output connector `endpoint_name`, with configuration `config`, runs as a
/// distributed connector, with a part on every host.
///
/// On one host, no connector is distributed.  On multihost, the coordinator decides, from what
/// every host reported (see `CoordinationStatus::distributable_outputs`), and names the
/// connectors that it distributes in `distributed_outputs` (see
/// `CoordinationActivate::distributed_outputs`).  A coordinator that predates that list sends
/// `None`, and then a connector is distributed if [legacy_output_distribution] accepts it.
///
/// Returns an error if the coordinator distributes a connector that this pipeline cannot run as
/// a distributed connector, which it does not report as distributable.
pub fn output_is_distributed(
    endpoint_name: &str,
    config: &ConnectorConfig,
    multihost: bool,
    distributed_outputs: Option<&BTreeSet<String>>,
) -> Result<bool, ConfigError> {
    if !multihost {
        return Ok(false);
    }
    let Some(distributed_outputs) = distributed_outputs else {
        return Ok(legacy_output_distribution(config));
    };
    if !distributed_outputs.contains(endpoint_name) {
        return Ok(false);
    }
    let refusal = if config.distributed {
        config.output_distribution_refusal()
    } else {
        Some("the connector does not set 'distributed'".into())
    };
    match refusal {
        None => Ok(true),
        Some(refusal) => Err(ConfigError::invalid_transport_configuration(
            endpoint_name,
            &format!(
                "the coordinator runs this connector on every host, but this host cannot: {refusal}"
            ),
        )),
    }
}

/// Returns an error if output connector `config` can run as a distributed connector in a way
/// that its transport does not support.
pub fn validate_output_distribution(
    endpoint_name: &str,
    config: &ConnectorConfig,
    multihost: bool,
) -> Result<(), ConfigError> {
    // The parts commit through a leader one transaction at a time, but output buffering flushes
    // each host's buffer at its own time, so the hosts' batches would not line up.
    if config.distributed
        && config.supports_output_distribution()
        && multihost
        && matches!(config.transport, TransportConfig::DeltaTableOutput(_))
        && config.output_buffer_config.enable_output_buffer
    {
        return Err(ConfigError::invalid_transport_configuration(
            endpoint_name,
            "a distributed 'delta_table_output' connector does not support output buffering ('enable_output_buffer')",
        ));
    }
    Ok(())
}

/// Returns the part of the input that this host reads for input connector
/// `endpoint_name`, or `None` if this host reads all of it as an ordinary
/// connector.
///
/// `distribution` is the coordinator's instruction for the connector, if any.
///
/// A distributed connector in a single-host pipeline gets
/// [InputShard::ALL], so that it runs the same code as on multiple hosts.  In
/// a multihost pipeline, a distributed connector that the coordinator did not
/// distribute (for example, because the coordinator predates distribution)
/// reads all of its input on the one host that has it.
pub fn input_shard(
    endpoint_name: &str,
    config: &ConnectorConfig,
    layout: &Layout,
    distribution: Option<&InputDistribution>,
) -> Result<Option<InputShard>, ConfigError> {
    validate_distribution(endpoint_name, config)?;
    match (config.distributed, distribution) {
        (false, None) => Ok(None),
        (false, Some(_)) => Err(ConfigError::invalid_transport_configuration(
            endpoint_name,
            "the coordinator distributed a connector that does not set the 'distributed' property",
        )),
        (true, _) if layout.is_solo() => Ok(Some(InputShard::ALL)),
        (true, Some(distribution)) => {
            InputShard::new(layout.local_host_idx(), layout.n_hosts(), *distribution)
                .map(Some)
                .map_err(|error| {
                    // The coordinator computes homes for the current hosts, so
                    // an out-of-range home comes from a checkpoint (see
                    // [resume_distribution]).
                    ConfigError::invalid_transport_configuration(
                        endpoint_name,
                        &format!(
                            "invalid input distribution ({error}): the pipeline's checkpoint was probably taken with a different number of hosts, which is not supported; restart the pipeline with the number of hosts that it had when it took the checkpoint, or without the checkpoint"
                        ),
                    )
                })
        }
        (true, None) => {
            warn!(
                "{endpoint_name}: the coordinator did not distribute this connector, so this host reads all of its input"
            );
            Ok(None)
        }
    }
}

/// Where a synchronized input connector gets its global floor (see the
/// `feldera_types::coordination` module).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloorSync {
    /// This host reads all of the connector's input, so the host's own floor
    /// is the global floor.
    Local,

    /// The hosts divide the connector's input, so the coordinator computes the
    /// global floor from the floors of all of the hosts.
    Coordinated,
}

/// Returns how input connector `endpoint_name`, with `config`, which reads
/// `shard`, synchronizes its input, or `None` if it does not.
/// `coordinator_synchronizes` says whether the coordinator listed the
/// connector in `CoordinationActivate::synchronized_inputs`.
///
/// Returns an error if the hosts divide the input but the coordinator does
/// not synchronize the connector, because then the connector would never get
/// a floor.
pub fn floor_sync(
    endpoint_name: &str,
    config: &ConnectorConfig,
    shard: Option<&InputShard>,
    coordinator_synchronizes: bool,
) -> Result<Option<FloorSync>, ConfigError> {
    if !config.transport.synchronizes_input() {
        Ok(None)
    } else if shard.is_none_or(|shard| shard.n_hosts() <= 1) {
        Ok(Some(FloorSync::Local))
    } else if coordinator_synchronizes {
        Ok(Some(FloorSync::Coordinated))
    } else {
        Err(ConfigError::invalid_transport_configuration(
            endpoint_name,
            "the coordinator does not synchronize this distributed connector across the hosts, probably because it is too old; upgrade the coordinator, or remove the 'distributed' property",
        ))
    }
}

/// Returns an error if input connector `endpoint_name`, which reads `shard`
/// and synchronizes its input as `sync` says, feeds `table` and `table` has a
/// column with `LATENESS`.
///
/// The waterline of a table is global across the hosts, but each host reads
/// its part of the input at its own pace.  If one host gets ahead, the
/// waterline passes the input that the other hosts did not read yet, and the
/// pipeline drops that input as late.  A connector that the coordinator
/// synchronizes avoids that.
pub fn validate_lateness(
    endpoint_name: &str,
    shard: Option<&InputShard>,
    sync: Option<FloorSync>,
    table: &Relation,
) -> Result<(), ConfigError> {
    if shard.is_none_or(|shard| shard.n_hosts() <= 1) || sync == Some(FloorSync::Coordinated) {
        return Ok(());
    }
    let columns = table
        .fields
        .iter()
        .filter(|field| field.lateness.is_some())
        .map(|field| field.name.sql_name())
        .collect::<Vec<_>>();
    if columns.is_empty() {
        return Ok(());
    }
    Err(ConfigError::invalid_transport_configuration(
        endpoint_name,
        &format!(
            "a distributed input connector does not support table {}, because its column(s) {} have LATENESS: the hosts read their parts of the input independently, so the pipeline could drop input as late; synchronize the connector (with 'synchronize_partitions' for Kafka, or 'timestamp_column' for Delta Lake and Iceberg), remove the 'distributed' property, or run the pipeline on one host",
            table.name.sql_name(),
            columns.join(", "),
        ),
    ))
}

#[cfg(test)]
#[deny(clippy::disallowed_methods)]
mod tests {
    use std::net::SocketAddr;

    use feldera_types::circuit::Layout;
    use feldera_types::{
        config::{ConnectorConfig, TransportConfig},
        coordination::{InputDistribution, InputShard},
        postprocess::PostprocessorConfig,
        program_schema::{ColumnType, Field, Relation, SqlIdentifier},
        transport::{datagen::DatagenInputConfig, kafka::KafkaInputConfig},
    };

    use std::collections::{BTreeMap, BTreeSet};

    use super::{
        FloorSync, floor_sync, input_shard, output_is_distributed, resume_distribution,
        validate_distribution, validate_lateness, validate_output_distribution,
    };

    /// Table `t` with an `id` column and a `ts` column, with `LATENESS` on
    /// `ts` if `lateness` is true.
    fn table(lateness: bool) -> Relation {
        let ts = Field::new(SqlIdentifier::from("ts"), ColumnType::timestamp(false));
        let ts = if lateness {
            ts.with_lateness("INTERVAL '1' HOUR")
        } else {
            ts
        };
        Relation::new(
            SqlIdentifier::from("t"),
            vec![
                Field::new(SqlIdentifier::from("id"), ColumnType::bigint(false)),
                ts,
            ],
            false,
            BTreeMap::new(),
        )
    }

    /// Only a connector that more than one host reads is refused, only for a
    /// table with `LATENESS`, and only if the coordinator does not synchronize
    /// it.
    #[test]
    fn distributed_lateness_is_rejected() {
        let multihost = InputShard::new(0, 3, HOME_1).unwrap();
        let error = validate_lateness("c", Some(&multihost), None, &table(true)).unwrap_err();
        assert!(error.to_string().contains("LATENESS"), "{error}");
        assert!(error.to_string().contains("ts"), "{error}");

        validate_lateness("c", Some(&multihost), None, &table(false)).unwrap();
        validate_lateness("c", Some(&InputShard::ALL), None, &table(true)).unwrap();
        validate_lateness("c", None, None, &table(true)).unwrap();
        validate_lateness(
            "c",
            Some(&multihost),
            Some(FloorSync::Coordinated),
            &table(true),
        )
        .unwrap();
        assert!(
            validate_lateness("c", Some(&multihost), Some(FloorSync::Local), &table(true)).is_err()
        );
    }

    /// A Kafka connector with `synchronize_partitions`.
    fn synchronized_kafka() -> ConnectorConfig {
        let config: KafkaInputConfig = serde_json::from_value(serde_json::json!({
            "topic": "t",
            "bootstrap.servers": "localhost:9092",
            "synchronize_partitions": true,
        }))
        .unwrap();
        ConnectorConfig {
            distributed: true,
            ..ConnectorConfig::new(TransportConfig::KafkaInput(config), None)
        }
    }

    /// A connector that synchronizes is local on one host, coordinated on
    /// several, and refused on several if the coordinator does not synchronize
    /// it.
    #[test]
    fn floor_sync_depends_on_hosts_and_coordinator() {
        let multihost = InputShard::new(0, 3, HOME_1).unwrap();
        let sync = synchronized_kafka();
        assert_eq!(
            floor_sync("c", &kafka(true), Some(&multihost), true).unwrap(),
            None
        );
        assert_eq!(
            floor_sync("c", &sync, None, false).unwrap(),
            Some(FloorSync::Local)
        );
        assert_eq!(
            floor_sync("c", &sync, Some(&InputShard::ALL), false).unwrap(),
            Some(FloorSync::Local)
        );
        assert_eq!(
            floor_sync("c", &sync, Some(&multihost), true).unwrap(),
            Some(FloorSync::Coordinated)
        );
        let error = floor_sync("c", &sync, Some(&multihost), false).unwrap_err();
        assert!(error.to_string().contains("coordinator"), "{error}");
    }

    fn kafka(distributed: bool) -> ConnectorConfig {
        let config: KafkaInputConfig = serde_json::from_value(serde_json::json!({
            "topic": "t",
            "bootstrap.servers": "localhost:9092",
        }))
        .unwrap();
        ConnectorConfig {
            distributed,
            ..ConnectorConfig::new(TransportConfig::KafkaInput(config), None)
        }
    }

    fn datagen(distributed: bool) -> ConnectorConfig {
        ConnectorConfig {
            distributed,
            ..ConnectorConfig::new(
                TransportConfig::Datagen(DatagenInputConfig::default()),
                None,
            )
        }
    }

    /// Host `local` of a three-host layout.
    fn multihost(local: usize) -> Layout {
        let addresses = (0..3)
            .map(|i| (SocketAddr::from(([127, 0, 0, 1], 1000 + i)), 1))
            .collect::<Vec<_>>();
        Layout::new_multihost(&addresses, addresses[local].0).unwrap()
    }

    const HOME_1: InputDistribution = InputDistribution { home: 1 };

    #[test]
    fn ordinary_connectors_read_everything() {
        for layout in [Layout::new_solo(4), multihost(2)] {
            assert_eq!(
                input_shard("c", &kafka(false), &layout, None).unwrap(),
                None
            );
        }
    }

    #[test]
    fn single_host_gets_the_whole_shard() {
        let shard = input_shard("c", &kafka(true), &Layout::new_solo(4), None).unwrap();
        assert_eq!(shard, Some(InputShard::ALL));
    }

    #[test]
    fn multihost_follows_the_coordinator() {
        let shard = input_shard("c", &kafka(true), &multihost(2), Some(&HOME_1)).unwrap();
        assert_eq!(shard, Some(InputShard::new(2, 3, HOME_1).unwrap()));
    }

    /// An old coordinator puts a distributed connector on one host and sends
    /// no distribution.  That host must read everything, or input is lost.
    #[test]
    fn undistributed_by_coordinator_reads_everything() {
        assert_eq!(
            input_shard("c", &kafka(true), &multihost(0), None).unwrap(),
            None
        );
    }

    #[test]
    fn inconsistent_instructions_are_rejected() {
        // Distributing a connector that did not ask for it would make every
        // host read all of its input.
        assert!(input_shard("c", &kafka(false), &multihost(0), Some(&HOME_1)).is_err());

        // A home host that does not exist.
        let bad = InputDistribution { home: 3 };
        assert!(input_shard("c", &kafka(true), &multihost(0), Some(&bad)).is_err());
    }

    /// A checkpoint taken with more hosts can give a connector a home host
    /// that no longer exists.  The error says why, and what to do.
    #[test]
    fn resume_on_fewer_hosts_blames_the_checkpoint() {
        let resumed = resume_distribution(
            BTreeMap::from([("c".to_string(), InputDistribution { home: 0 })]),
            &BTreeMap::from([("c".to_string(), InputDistribution { home: 3 })]),
        );
        let error = input_shard("c", &kafka(true), &multihost(0), resumed.get("c")).unwrap_err();
        assert!(error.to_string().contains("checkpoint"), "{error}");
        assert!(error.to_string().contains("number of hosts"), "{error}");
    }

    #[test]
    fn unsupported_transports_are_rejected() {
        assert!(validate_distribution("c", &datagen(true)).is_err());
        assert!(validate_distribution("c", &datagen(false)).is_ok());
        assert!(validate_distribution("c", &kafka(true)).is_ok());
        assert!(input_shard("c", &datagen(true), &Layout::new_solo(1), None).is_err());
    }

    #[test]
    fn resume_keeps_checkpointed_homes() {
        let home = |home| InputDistribution { home };
        let current = BTreeMap::from([("a".to_string(), home(0)), ("new".to_string(), home(1))]);
        let checkpointed =
            BTreeMap::from([("a".to_string(), home(2)), ("gone".to_string(), home(1))]);
        assert_eq!(
            resume_distribution(current, &checkpointed),
            BTreeMap::from([("a".to_string(), home(2)), ("new".to_string(), home(1))])
        );
    }

    /// An output connector with `config` as its transport config.
    fn output(transport: TransportConfig) -> ConnectorConfig {
        ConnectorConfig {
            distributed: true,
            ..ConnectorConfig::new(transport, None)
        }
    }

    /// A Delta Lake output connector config with `config` added to its URI.
    fn delta(config: serde_json::Value) -> TransportConfig {
        let mut json = serde_json::json!({"uri": "memory://"});
        json.as_object_mut()
            .unwrap()
            .extend(config.as_object().unwrap().clone());
        TransportConfig::DeltaTableOutput(serde_json::from_value(json).unwrap())
    }

    /// A Kafka output connector config.
    fn kafka_output() -> TransportConfig {
        TransportConfig::KafkaOutput(
            serde_json::from_value(serde_json::json!({
                "topic": "t",
                "bootstrap.servers": "localhost:9092",
            }))
            .unwrap(),
        )
    }

    /// Returns whether output connector `c`, with `config`, is distributed on multihost, with
    /// `list` as the coordinator's list of distributed connectors.
    fn distributed(config: &ConnectorConfig, list: Option<&[&str]>) -> bool {
        let list = list.map(|list| list.iter().map(|name| name.to_string()).collect());
        output_is_distributed("c", config, true, list.as_ref()).unwrap()
    }

    /// A Kafka output connector supports distribution only if it reads an index, which shards
    /// its stream by the message key, and has no postprocessor, which could change the key.
    /// It is distributed only if the coordinator says so, because a coordinator that predates
    /// the list of distributed connectors gives it to one host.
    #[test]
    fn kafka_output_distribution() {
        let indexed = ConnectorConfig {
            index: Some("v_idx".into()),
            ..output(kafka_output())
        };
        assert_eq!(indexed.output_distribution_refusal(), None);
        assert!(distributed(&indexed, Some(&["c"])));
        assert!(!distributed(&indexed, Some(&[])));
        assert!(!distributed(&indexed, None));
        assert!(!output_is_distributed("c", &indexed, false, Some(&["c".into()].into())).unwrap());
        validate_output_distribution("c", &indexed, true).unwrap();

        // An empty list of postprocessors is the same as none.
        let no_postprocessors = ConnectorConfig {
            postprocessor: Some(Vec::new()),
            ..indexed.clone()
        };
        assert!(no_postprocessors.supports_output_distribution());

        let not_indexed = output(kafka_output());
        let refusal = not_indexed.output_distribution_refusal().unwrap();
        assert!(refusal.contains("requires 'index'"), "{refusal}");

        let postprocessed = ConnectorConfig {
            postprocessor: Some(vec![PostprocessorConfig {
                name: "p".into(),
                config: serde_json::Value::Null,
            }]),
            ..indexed.clone()
        };
        let refusal = postprocessed.output_distribution_refusal().unwrap();
        assert!(refusal.contains("'postprocessor'"), "{refusal}");

        // The coordinator distributes only connectors that every host reported, so one that
        // this host cannot distribute means that the hosts disagree.
        for config in [
            not_indexed,
            postprocessed,
            ConnectorConfig {
                distributed: false,
                ..indexed
            },
        ] {
            let list = BTreeSet::from(["c".to_string()]);
            let error = output_is_distributed("c", &config, true, Some(&list)).unwrap_err();
            assert!(error.to_string().contains("this host cannot"), "{error}");
        }
    }

    /// The null output, the Delta Lake output that appends a change log, and the Kafka output of
    /// an index support distribution.  Without a list from the coordinator, the first two are
    /// distributed, as they were before the list.  Elsewhere `distributed` has no effect and is
    /// accepted, as it was before output connectors could be distributed.
    #[test]
    fn output_distribution_depends_on_the_transport() {
        let legacy = [
            TransportConfig::NullOutput,
            delta(serde_json::json!({"mode": "append"})),
            delta(serde_json::json!({"mode": "append", "update_mode": "cdc"})),
        ];
        for transport in legacy {
            let config = output(transport);
            assert!(config.supports_output_distribution());
            assert!(distributed(&config, None));
            assert!(distributed(&config, Some(&["c"])));
            assert!(!distributed(&config, Some(&[])));
            assert!(!output_is_distributed("c", &config, false, None).unwrap());
            validate_output_distribution("c", &config, true).unwrap();
        }

        let unsupported = [
            delta(serde_json::json!({"mode": "truncate"})),
            delta(serde_json::json!({"mode": "error_if_exists"})),
            delta(serde_json::json!({"mode": "append", "update_mode": "merge"})),
            kafka_output(),
            TransportConfig::FileOutput(
                serde_json::from_value(serde_json::json!({"path": "f"})).unwrap(),
            ),
        ];
        for transport in unsupported {
            let config = output(transport);
            assert!(config.output_distribution_refusal().is_some());
            assert!(!distributed(&config, None));
            assert!(!distributed(&config, Some(&[])));
            validate_output_distribution("c", &config, true).unwrap();
        }

        // Output buffering is refused on a distributed Delta Lake output on multihost, but not on
        // one host, where the connector is not distributed, and not on the null output.
        let mut buffered = output(delta(serde_json::json!({"mode": "append"})));
        buffered.output_buffer_config.enable_output_buffer = true;
        let error = validate_output_distribution("c", &buffered, true).unwrap_err();
        assert!(error.to_string().contains("output buffering"), "{error}");
        validate_output_distribution("c", &buffered, false).unwrap();
        let mut buffered = output(TransportConfig::NullOutput);
        buffered.output_buffer_config.enable_output_buffer = true;
        validate_output_distribution("c", &buffered, true).unwrap();
    }
}
