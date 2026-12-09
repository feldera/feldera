"""End-to-end test for JSON ``insert_delete`` output with an index over Kafka.

A Kafka output connector with an ``index`` writes one message for each key
that a step changes, keyed by the index columns.  The test checks that a table
with a primary key on the same columns, which reads the topic in the
``insert_delete`` format, holds the rows of the view after each step, and
checks the keys and the values of the messages in the topic.  A second
connector on the same index writes each event in an array and a tombstone
after each delete; a second table reads its topic and skips the tombstones.
"""

import json
import time
import uuid

from confluent_kafka import Consumer, KafkaError

from feldera import Pipeline, PipelineBuilder
from tests import KAFKA_BOOTSTRAP, TEST_CLIENT
from tests.kafka import (
    create_topic,
    delete_topic_best_effort,
    kafka_admin,
    random_topic,
)
from tests.platform.helper import wait_for_condition


def _consume_all(
    topic: str, timeout_s: float = 60.0
) -> list[tuple[bytes | None, bytes | None]]:
    """Read every message that the single partition of a topic holds.

    Args:
        topic: Name of the topic to read from its first offset.
        timeout_s: How long to wait for the consumer to reach the end of the
            partition.

    Returns:
        The key and the value of each message, in the order of the partition.

    Raises:
        TimeoutError: If the consumer does not reach the end of the partition
            within ``timeout_s``.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"test-{uuid.uuid4().hex}",
            "auto.offset.reset": "earliest",
            # Reports the end of the partition, which ends the loop below.
            "enable.partition.eof": True,
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    messages = []
    deadline = time.monotonic() + timeout_s
    try:
        while True:
            remaining_s = deadline - time.monotonic()
            if remaining_s <= 0:
                raise TimeoutError(
                    f"consumer did not reach the end of topic '{topic}' within "
                    f"{timeout_s:g}s; it read {len(messages)} messages"
                )
            message = consumer.poll(timeout=remaining_s)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    break
                raise RuntimeError(f"Kafka consumer error: {message.error()}")
            messages.append((message.key(), message.value()))
    finally:
        consumer.close()
    return messages


def _values_by_key(topic: str) -> dict[bytes | None, list]:
    """Read the values of the messages of a topic, grouped by message key.

    Args:
        topic: Name of the topic to read from its first offset.

    Returns:
        For each key, the JSON values of its messages in the order of the
        partition.  The value of a tombstone is ``None``.
    """
    values: dict[bytes | None, list] = {}
    for key, value in _consume_all(topic):
        values.setdefault(key, []).append(None if value is None else json.loads(value))
    return values


def _with_arrays_and_tombstones(events: list[dict]) -> list[list[dict] | None]:
    """Return the values that a connector with ``array`` and
    ``tombstones_on_delete`` writes for the events of one key.

    Args:
        events: The ``insert`` and ``delete`` events of the key, in order.

    Returns:
        Each event in an array of its own, and ``None``, the value of a
        tombstone, after each ``delete``.
    """
    values: list[list[dict] | None] = []
    for event in events:
        values.append([event])
        if "delete" in event:
            values.append(None)
    return values


def _json_format(**options) -> dict:
    """Return the JSON ``insert_delete`` format of a connector, with ``options``."""
    return {"name": "json", "config": {"update_format": "insert_delete", **options}}


def _output_connector(name: str, topic: str, **format_options) -> dict:
    """Build a Kafka output connector on the index ``v_idx``.

    Args:
        name: Name of the connector.
        topic: Name of the topic to write.
        format_options: Options of the JSON ``insert_delete`` format.

    Returns:
        The connector configuration.
    """
    return {
        "name": name,
        "index": "v_idx",
        "transport": {
            "name": "kafka_output",
            "config": {"topic": topic, "bootstrap.servers": KAFKA_BOOTSTRAP},
        },
        "format": _json_format(**format_options),
    }


def _input_connector(topic: str, **format_options) -> dict:
    """Build the Kafka input connector ``kafka_in``, which reads a topic from
    its first offset.

    Args:
        topic: Name of the topic to read.
        format_options: Options of the JSON ``insert_delete`` format.

    Returns:
        The connector configuration.
    """
    return {
        "name": "kafka_in",
        "transport": {
            "name": "kafka_input",
            "config": {
                "topic": topic,
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "start_from": "earliest",
            },
        },
        "format": _json_format(**format_options),
    }


def _rows(pipeline: Pipeline, relation: str) -> list[dict]:
    """Return the rows of a materialized relation with columns ``id`` and ``s``, by ``id``."""
    rows = pipeline.query(f"SELECT id, s FROM {relation}")
    return sorted(rows, key=lambda row: row["id"])


def test_kafka_insert_delete_index(pipeline_name):
    """An indexed view written to Kafka as ``insert_delete`` events, one keyed
    message for each changed key, feeds a table with a primary key that then
    holds the rows of the view.  The same holds with each event in an array
    and a tombstone after each delete."""
    admin = kafka_admin()
    topic = random_topic("insert-delete-index")
    array_topic = random_topic("insert-delete-index-arrays")
    create_topic(admin, topic)
    create_topic(admin, array_topic)

    output_connectors = [
        _output_connector("kafka_out", topic),
        _output_connector(
            "kafka_out_arrays", array_topic, array=True, tombstones_on_delete=True
        ),
    ]

    sql = f"""
    CREATE TABLE t(id INT NOT NULL PRIMARY KEY, s VARCHAR);
    CREATE MATERIALIZED VIEW v WITH (
      'connectors' = '{json.dumps(output_connectors)}'
    ) AS SELECT * FROM t;
    CREATE INDEX v_idx ON v(id);

    CREATE TABLE replica(id INT NOT NULL PRIMARY KEY, s VARCHAR) WITH (
      'connectors' = '{json.dumps([_input_connector(topic)])}'
    );
    CREATE MATERIALIZED VIEW replica_v AS SELECT * FROM replica;

    CREATE TABLE array_replica(id INT NOT NULL PRIMARY KEY, s VARCHAR) WITH (
      'connectors' = '{json.dumps([_input_connector(array_topic, array=True)])}'
    );
    CREATE MATERIALIZED VIEW array_replica_v AS SELECT * FROM array_replica;
    """.strip()

    # Each step: the changes to `t`, and the rows of `v` after the step.
    steps = [
        (
            [
                {"insert": {"id": 1, "s": "a"}},
                {"insert": {"id": 2, "s": "b"}},
                {"insert": {"id": 3, "s": "c"}},
            ],
            [{"id": 1, "s": "a"}, {"id": 2, "s": "b"}, {"id": 3, "s": "c"}],
        ),
        # An update, a delete, and an insert.
        (
            [
                {"insert": {"id": 1, "s": "a2"}},
                {"delete": {"id": 2}},
                {"insert": {"id": 4, "s": "d"}},
            ],
            [{"id": 1, "s": "a2"}, {"id": 3, "s": "c"}, {"id": 4, "s": "d"}],
        ),
        (
            [{"delete": {"id": 1}}],
            [{"id": 3, "s": "c"}, {"id": 4, "s": "d"}],
        ),
        # An insert after the last delete, so that a replica that holds its
        # row has read every tombstone.
        (
            [{"insert": {"id": 5, "s": "e"}}],
            [{"id": 3, "s": "c"}, {"id": 4, "s": "d"}, {"id": 5, "s": "e"}],
        ),
    ]
    # The events of each key, in the order of the steps.
    expected_events = {
        b'{"id":1}': [
            {"insert": {"id": 1, "s": "a"}},
            {"insert": {"id": 1, "s": "a2"}},
            {"delete": {"id": 1, "s": "a2"}},
        ],
        b'{"id":2}': [
            {"insert": {"id": 2, "s": "b"}},
            {"delete": {"id": 2, "s": "b"}},
        ],
        b'{"id":3}': [{"insert": {"id": 3, "s": "c"}}],
        b'{"id":4}': [{"insert": {"id": 4, "s": "d"}}],
        b'{"id":5}': [{"insert": {"id": 5, "s": "e"}}],
    }

    pipeline: Pipeline = PipelineBuilder(
        TEST_CLIENT, name=pipeline_name, sql=sql
    ).create_or_replace()
    pipeline.start()

    try:
        for changes, expected_rows in steps:
            pipeline.input_json("t", changes, update_format="insert_delete")
            assert _rows(pipeline, "v") == expected_rows
            for replica in ("replica_v", "array_replica_v"):
                wait_for_condition(
                    f"{replica} holds the rows of the view",
                    lambda: _rows(pipeline, replica) == expected_rows,
                    timeout_s=60.0,
                    poll_interval_s=1.0,
                )

        # Each replica has read the last message of its topic, so the topics
        # hold every message.
        assert _values_by_key(topic) == expected_events
        assert _values_by_key(array_topic) == {
            key: _with_arrays_and_tombstones(events)
            for key, events in expected_events.items()
        }

        # A tombstone is an error neither to write nor to read.
        for connector in ("kafka_out", "kafka_out_arrays"):
            metrics = pipeline.output_connector_stats("v", connector).metrics
            assert (metrics.num_encode_errors, metrics.num_transport_errors) == (0, 0)
        for table in ("replica", "array_replica"):
            metrics = pipeline.input_connector_stats(table, "kafka_in").metrics
            assert (metrics.num_parse_errors, metrics.num_transport_errors) == (0, 0)
    finally:
        pipeline.stop(force=True)
        delete_topic_best_effort(admin, topic)
        delete_topic_best_effort(admin, array_topic)
