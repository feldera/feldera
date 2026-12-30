//! Tests for defects found while reviewing the NATS input hardening
//! (retry backoff, `retry_max_attempts`, named and deleted consumers).
//!
//! Each test states the behavior the connector should have.

use crate::{
    test::{engine_test, pipeline::PipelineTestEngine},
    transport::nats::input::test::{
        control_tests::{
            NatsControllerAction, NatsControllerRunner, fatal_runner, run_nats_controller_test,
            test_controller_stop_waits_for_delete,
        },
        jetstream_proxy::ProxyFaults,
        mock_tests::{NatsMockAction, run_nats_mock_test},
    },
};
use feldera_adapterlib::test::ConnectorTestEngine;
use serde_json::{Value as JsonValue, json};

/// `retry_max_attempts` must also stop a connector whose consumer creates
/// succeed but whose readers fail at once.
///
/// Every reconnect then creates a consumer and fails, which is the
/// consumer-creation storm the breaker exists to stop.
#[engine_test(services(Nats))]
pub fn retry_max_attempts_stops_create_then_fail_loop(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({"retry_max_attempts": 2}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            SetFaults(ProxyFaults {
                fail_pulls: true,
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForFatalError("gave up after 3 consecutive failed attempts"),
            Disconnect,
        ],
    );
}

/// After the breaker gives up, the pipeline must keep showing the failed
/// connector and its fatal error, so that an operator can find it and decide
/// when to resume, as the documentation promises.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn fatal_connector_stays_in_pipeline_status(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        fatal_runner(engine).unwrap(),
        &[
            StartNats,
            CreateStream,
            RunUntilConnectorFatal { publish: 5 },
            AssertInputKeepsFatalError,
        ],
    )
    .unwrap();
}

/// The controller injects the pipeline's `given_name` into the consumer's
/// metadata under `pipeline`, so consumers are traceable from the NATS side.
/// Consumers are named after the input table and are deleted when the
/// pipeline stops.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn pipeline_metadata_on_consumer(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        NatsControllerRunner::new(engine)
            .unwrap()
            .with_given_name("orders_pipeline"),
        &[
            StartNats,
            CreateStream,
            RunAndInspectConsumers {
                publish: 3,
                name_prefix: "test_input1",
                metadata: &[("pipeline", "orders_pipeline")],
            },
        ],
    )
    .unwrap();
}

/// A user-supplied `pipeline` metadata value takes precedence over the
/// injected pipeline name, and other user metadata is preserved.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn pipeline_metadata_does_not_overwrite_user_value(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        NatsControllerRunner::new(engine)
            .unwrap()
            .with_given_name("orders_pipeline")
            .with_connector_overrides(json!({
                "consumer_config": {
                    "name": "orders_reader",
                    "metadata": {"pipeline": "user_specified", "team": "ingest"},
                },
            })),
        &[
            StartNats,
            CreateStream,
            RunAndInspectConsumers {
                publish: 3,
                name_prefix: "orders_reader",
                metadata: &[("pipeline", "user_specified"), ("team", "ingest")],
            },
        ],
    )
    .unwrap();
}

/// A checkpoint taken after a connector failed must keep that connector,
/// so that a restart with the same configuration sees no changes (and does
/// not wait for approval of a connector the user never added).
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn fatal_connector_survives_checkpoint(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        fatal_runner(engine).unwrap(),
        &[
            StartNats,
            CreateStream,
            RunUntilConnectorFatal { publish: 5 },
            CheckpointAndStop,
            AssertRestartSeesNoConnectorChanges,
        ],
    )
    .unwrap();
}

/// A connector that failed keeps its position: restarting from a checkpoint
/// taken after the failure must not ingest the stream again from the start.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn fatal_connector_keeps_cursor_across_restart(engine: &dyn PipelineTestEngine) {
    use NatsControllerAction::*;
    run_nats_controller_test(
        fatal_runner(engine).unwrap(),
        &[
            StartNats,
            CreateStream,
            RunUntilConnectorFatal { publish: 5 },
            CheckpointAndStop,
            RunFtCycle {
                publish: 1,
                checkpoint: false,
            },
        ],
    )
    .unwrap();
}

/// Separate outages on a stream with no new messages must not add up to
/// `retry_max_attempts`: a passed health check ends an outage.
#[engine_test(services(Nats))]
pub fn retry_max_attempts_counts_one_outage_at_a_time(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    // One failed health check: the probe and its fallback.
    let outage = ProxyFaults {
        reject_stream_infos: 2,
        ..Default::default()
    };
    run_nats_mock_test(
        engine,
        json!({"retry_max_attempts": 1, "inactivity_timeout": "1s"}),
        &[
            StartNats,
            CreateStream,
            Publish(1),
            CreatePipeline,
            Extend,
            WaitForRecords(1),
            SetFaults(outage.clone()),
            WaitForUnhealthy("Health check failed"),
            WaitForHealthy,
            WaitForHealthChecks(1),
            SetFaults(outage),
            WaitForUnhealthy("Health check failed"),
            WaitForHealthy,
            Disconnect,
        ],
    );
}

/// The settings of a connector whose attempts fail, and that then waits for an
/// hour before it retries.
fn missing_stream_with_long_retry() -> JsonValue {
    json!({
        "stream_name": "missing_stream",
        "retry_interval": "1h",
        "retry_max_interval": "1h",
    })
}

/// A disconnect must interrupt the wait between replay retries.
#[engine_test(services(Nats))]
pub fn disconnect_interrupts_replay_retry_wait(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        missing_stream_with_long_retry(),
        &[
            StartNats,
            CreatePipeline,
            Replay { start: 1, end: 2 },
            WaitForRetryDelay(3600),
            Disconnect,
        ],
    );
}

/// A disconnect must interrupt the wait between replay retries, also when
/// other commands arrived before it. The controller sends a command on every
/// step, so this is the usual order.
#[engine_test(services(Nats))]
pub fn disconnect_behind_queue_interrupts_replay_retry_wait(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        missing_stream_with_long_retry(),
        &[
            StartNats,
            CreatePipeline,
            Replay { start: 1, end: 2 },
            WaitForRetryDelay(3600),
            Queue,
            Queue,
            Disconnect,
        ],
    );
}

/// Pausing a connector must not delay its next step while the server has not
/// answered the consumer delete.
///
/// The controller waits for every connector's step, so a delay stalls the whole
/// pipeline.
#[engine_test(services(Nats))]
pub fn pause_does_not_stall_next_step(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            SetFaults(ProxyFaults {
                hold_deletes: true,
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForRecords(2),
            Pause,
            WaitForHeldRequest,
            CompleteStep,
            SetFaults(ProxyFaults::default()),
            Disconnect,
        ],
    );
}

/// Runs a connector that reads two records and then ends with the actions in
/// `end`, while the server never hears of a consumer delete. The worker must not
/// exit before the connector gives the delete up, because the process can end
/// right after the worker.
fn check_exit_waits_for_consumer_delete(engine: &dyn ConnectorTestEngine, end: &[NatsMockAction]) {
    use NatsMockAction::*;
    let start = [
        StartNats,
        CreateStream,
        Publish(2),
        SetFaults(ProxyFaults {
            hold_deletes: true,
            ..Default::default()
        }),
        CreatePipeline,
        Extend,
        WaitForRecords(2),
    ];
    run_nats_mock_test(
        engine,
        // The time after which the connector gives a delete up.
        json!({"connection_config": {"request_timeout": "2s"}}),
        &[&start, end, &[AssertNoConsumerAbandonedAtExit]].concat(),
    );
}

/// When the connector stops, its worker must delete the consumer before it
/// exits.
#[engine_test(services(Nats))]
pub fn disconnect_deletes_consumer_before_exit(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    check_exit_waits_for_consumer_delete(engine, &[Disconnect]);
}

/// Disconnect must join cleanup already detached by Pause, not just cleanup
/// belonging to a reader still active at the time of Disconnect.
#[engine_test(services(Nats))]
pub fn pause_then_disconnect_waits_for_consumer_delete(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    check_exit_waits_for_consumer_delete(engine, &[Pause, Disconnect]);
}

/// Channel closure is also a worker exit: it must not bypass Pause cleanup.
#[engine_test(services(Nats))]
pub fn pause_then_drop_waits_for_consumer_delete(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    check_exit_waits_for_consumer_delete(engine, &[Pause, DropEndpoint]);
}

/// A process may exit when Controller::stop returns. Waiting only for the
/// circuit thread does not guarantee the NATS worker finished its delete.
#[engine_test(requires(Storage, Checkpoints, FaultTolerance), services(Nats))]
pub fn controller_stop_waits_for_consumer_delete(engine: &dyn PipelineTestEngine) {
    test_controller_stop_waits_for_delete(engine, false, false).unwrap();
}

/// Pausing and disconnecting delete the connector's consumer on the server.
#[engine_test(services(Nats))]
pub fn pause_and_disconnect_delete_consumer(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            CreatePipeline,
            Extend,
            WaitForRecords(2),
            WaitForConsumers(1),
            Pause,
            WaitForConsumers(0),
            Extend,
            Publish(1),
            WaitForRecords(3),
            WaitForConsumers(1),
            Disconnect,
            WaitForConsumers(0),
        ],
    );
}

/// Deleting the connector's consumer must not make it ingest the stream a
/// second time.
///
/// After a pause and resume, the connector reads from a consumer positioned
/// after the last message. If that consumer is deleted before it delivers
/// anything (for example by an operator cleaning up consumers by prefix),
/// the client library recreates it with `DeliverPolicy::All`, which delivers
/// every earlier message before the new one.
#[engine_test(services(Nats))]
pub fn deleted_positioned_consumer_does_not_reingest(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(3),
            CreatePipeline,
            Extend,
            WaitForRecords(3),
            Pause,
            WaitForConsumers(0),
            Extend,
            WaitForConsumers(1),
            DeleteConsumers,
            Publish(1),
            WaitForRecords(4),
            AssertRecordCount(4),
            VerifyRecords {
                output_index: 0,
                count: 4,
            },
            Disconnect,
        ],
    );
}

/// A consumer the client library recreated must not outlive a pause.
///
/// The library names a recreated ordered consumer `{name}_{n}` and deletes
/// the one it replaces, so the connector must delete the recreated consumer
/// rather than the name it chose itself.
#[engine_test(services(Nats))]
pub fn library_recreated_consumer_is_deleted_on_pause(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            CreatePipeline,
            Extend,
            WaitForRecords(2),
            DeleteConsumers,
            // The library notices the deletion and recreates the consumer.
            WaitForConsumers(1),
            Pause,
            WaitForConsumers(0),
            Disconnect,
        ],
    );
}

/// The consumer counters must agree with the server when a create fails at the
/// client but the server created the consumer anyway: the connector deletes
/// that consumer, so it must count both the create and the delete.
#[engine_test(services(Nats))]
pub fn consumer_counters_count_creates_with_lost_replies(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            SetFaults(ProxyFaults {
                lose_create_reply: Some(1),
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForUnhealthy("Failed to create consumer"),
            WaitForRecords(2),
            WaitForConsumers(1),
            Disconnect,
            WaitForConsumers(0),
        ],
    );
}

/// A consumer whose create failed at the client must not outlive the
/// connector, even when the server applies the create after the cleanup delete,
/// as a JetStream meta-leader change between the two requests can make it do.
#[engine_test(services(Nats))]
pub fn failed_create_applied_after_delete_is_cleaned_up(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(2),
            SetFaults(ProxyFaults {
                lose_create_reply: Some(1),
                hold_create_until_delete: Some(1),
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForUnhealthy("Failed to create consumer"),
            WaitForRecords(2),
            Disconnect,
            WaitForConsumers(0),
        ],
    );
}

/// A replay consumer is deleted as soon as the replay completes.
#[engine_test(services(Nats))]
pub fn replay_deletes_consumer(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            Publish(3),
            CreatePipeline,
            Replay { start: 1, end: 4 },
            WaitForReplayedRecords(3),
            WaitForConsumers(0),
            Disconnect,
        ],
    );
}

/// A consumer that the client library is recreating when the connector
/// pauses must not outlive the pause, even when the server applies the create
/// after the cleanup; the proxy forces that order.
#[engine_test(services(Nats))]
pub fn inflight_library_recreate_is_cleaned_up_on_pause(engine: &dyn ConnectorTestEngine) {
    use NatsMockAction::*;
    run_nats_mock_test(
        engine,
        json!({}),
        &[
            StartNats,
            CreateStream,
            SetFaults(ProxyFaults {
                consumer_deleted_on_first_pull: true,
                // The library's recreate.
                hold_create_until_delete: Some(2),
                ..Default::default()
            }),
            CreatePipeline,
            Extend,
            WaitForHeldRequest,
            Pause,
            WaitForConsumers(0),
            Disconnect,
        ],
    );
}
