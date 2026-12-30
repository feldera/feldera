"""Tests for Pipeline.wait_for_idle(), which polls `/stats` until the input and
processed record counts stop changing and agree.

A paused pipeline holds the input that its connectors buffered until it
resumes, so for a paused pipeline, that input counts as processed.  The
exception is HTTP input connectors, which a paused pipeline still polls.
"""

from types import SimpleNamespace

import pytest

from feldera.enums import PipelineStatus
from feldera.pipeline import Pipeline


def endpoint(name, buffered):
    return SimpleNamespace(
        endpoint_name=name, metrics=SimpleNamespace(buffered_records=buffered)
    )


def pipeline_with_stats(state, total_input, total_processed, buffered, http=0):
    """`buffered` records wait in a Kafka connector, `http` in an HTTP one."""
    pipeline = Pipeline.__new__(Pipeline)
    metrics = SimpleNamespace(
        state=state,
        total_input_records=total_input,
        total_processed_records=total_processed,
        buffered_input_records=buffered + http,
    )
    inputs = [
        endpoint("t.kafka", buffered),
        endpoint("t.api-ingress-0123456789abcdef", http),
    ]
    pipeline.stats = lambda: SimpleNamespace(global_metrics=metrics, inputs=inputs)
    return pipeline


@pytest.fixture(name="wait")
def wait_fixture(monkeypatch, fake_clock):
    monkeypatch.setattr("feldera.pipeline.time", fake_clock)
    return lambda pipeline: pipeline.wait_for_idle(
        idle_interval_s=5, timeout_s=50, poll_interval_s=1
    )


def test_paused_pipeline_with_held_input_is_idle(wait, fake_clock):
    wait(pipeline_with_stats(PipelineStatus.PAUSED, 10, 7, 3))
    # The second poll finds the counts unchanged, and the idle interval follows.
    assert fake_clock.now_s == 1 + 5


def test_running_pipeline_with_buffered_input_is_not_idle(wait):
    with pytest.raises(RuntimeError, match="reached timeout"):
        wait(pipeline_with_stats(PipelineStatus.RUNNING, 10, 7, 3))


def test_paused_pipeline_with_input_in_flight_is_not_idle(wait):
    # 10 received = 7 processed + 2 buffered + 1 in the circuit.
    with pytest.raises(RuntimeError, match="reached timeout"):
        wait(pipeline_with_stats(PipelineStatus.PAUSED, 10, 7, 2))


def test_paused_pipeline_with_buffered_http_input_is_not_idle(wait):
    # A paused pipeline still processes forced HTTP input, so wait for it.
    with pytest.raises(RuntimeError, match="reached timeout"):
        wait(pipeline_with_stats(PipelineStatus.PAUSED, 10, 7, 2, http=1))
