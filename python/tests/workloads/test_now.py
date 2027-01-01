import unittest

from feldera.enums import PipelineStatus
from feldera.pipeline import Pipeline
from feldera.runtime_config import Resources
from feldera.testutils import (
    ViewSpec,
    build_pipeline,
    validate_outputs,
    unique_pipeline_name,
)
from tests.wait import log_duration, wait_for_condition

# Add now() value to a table in a transaction.

INPUT_RECORDS = 500000

# After restart, the implicit `now` clock connector uses this resolution (see
# `now_endpoint_config` in the connectors crate). Stats only expose `stream` for
# the endpoint; the effective resolution is the pipeline runtime setting.
# Older spelling: the runtime integration platform may predate the rename.
CLOCK_RESOLUTION_USECS_AFTER_RESTART = 3_000_000


def _clock_input_endpoint(pipeline: Pipeline):
    """Return stats for the built-in real-time clock input (`endpoint_name` ``now``)."""
    for inp in pipeline.stats().inputs:
        if inp.endpoint_name == "now":
            return inp
    names = [i.endpoint_name for i in pipeline.stats().inputs]
    raise AssertionError(f"clock input endpoint 'now' not found; have {names!r}")


def _wait_datagen_end_of_input(pipeline: Pipeline) -> None:
    """Wait for this test's bounded datagen input to read its final record."""
    wait_for_condition(
        "datagen reaches the end of its input",
        lambda: pipeline.input_connector_stats("t", "datagen").metrics.end_of_input,
        progress=lambda: pipeline.stats().global_metrics.progress_summary(),
    )


def _wait_clock_record_ticks(pipeline: Pipeline, count: int) -> None:
    """Wait until the clock connector's ingested record count increases by ``count``."""
    baseline = _clock_input_endpoint(pipeline).metrics.total_records
    assert baseline is not None
    wait_for_condition(
        f"the clock ingests {count} records more than {baseline}",
        lambda: (
            (_clock_input_endpoint(pipeline).metrics.total_records or 0)
            >= baseline + count
        ),
    )


class TestNow(unittest.TestCase):
    def test_now(self):
        tables = {
            "t": f"""
            create table t(
                id bigint not null primary key,
                company_id bigint,
                name string
            ) with (
            'materialized' = 'true',
            'connectors' = '[{{
                "name": "datagen",
                "transport": {{
                    "name": "datagen",
                    "config": {{
                        "plan": [{{
                            "limit": {INPUT_RECORDS},
                            "fields": {{
                                "name": {{ "strategy": "sentence" }}
                            }}
                        }}]
                    }}
                }}
            }}]');
            """
        }

        views = [
            ViewSpec(
                # Have a deterministic now() for testing against datafusion.
                "v_now",
                """
                select
                    now() as now_ts
                """,
            ),
            ViewSpec(
                "v",
                """
                select /*+ BROADCAST(v_now) */
                    t.*,
                    v_now.now_ts as now_ts
                from t, v_now
                """,
            ),
        ]

        # 12288 MB covers this test's data volume (>2GB ad-hoc query
        # storage, peaks above 5GB memory on arm64).
        datafusion_memory_mb = 12288
        pipeline = build_pipeline(
            unique_pipeline_name("now-test"),
            tables,
            views,
            # An honest memory request keeps k8s from scheduling the pipeline
            # onto a node where that overshoot gets it OOM-killed. No
            # memory_mb_max: it would cap the DataFusion pool at 5% and the
            # big ad-hoc validation queries exhaust that.
            resources=Resources(
                storage_mb_max=16384,
                memory_mb_min=16384,
            ),
            datafusion_memory_mb=datafusion_memory_mb,
        )

        pipeline.start()
        with log_duration("Reading the datagen input"):
            pipeline.start_transaction()
            _wait_datagen_end_of_input(pipeline)

        # Freeze the streaming NOW() input. The bounded datagen source has
        # reached EOI, and commit(wait=True) is the barrier for its transaction.
        pipeline.pause()

        with log_duration("Commit"):
            pipeline.commit_transaction(transaction_id=None, wait=True)

        # Don't validate v_now which depends on the real-time clock.
        views = [view for view in views if view.name != "v_now"]
        validate_outputs(pipeline, tables, views)

        # Tighten clock resolution, restart, confirm runtime and clock endpoint,
        # then wait for one more clock tick before validating again.
        pipeline.stop(force=False)
        runtime_cfg = pipeline.runtime_config()
        runtime_cfg.clock_resolution_usecs = CLOCK_RESOLUTION_USECS_AFTER_RESTART
        pipeline.set_runtime_config(runtime_cfg)
        pipeline.start()
        pipeline.wait_for_status(PipelineStatus.RUNNING)

        assert (
            pipeline.runtime_config().clock_resolution_usecs
            == CLOCK_RESOLUTION_USECS_AFTER_RESTART
        )
        clock_status = _clock_input_endpoint(pipeline)
        assert clock_status.config is not None
        assert clock_status.config.get("stream") == "now"

        # A tick changes `now_ts` in every row of `v`, so the step that
        # ingests it updates all INPUT_RECORDS rows.  That takes longer than
        # the 3s resolution, more so on a loaded CI node.
        _wait_clock_record_ticks(pipeline, 1)

        validate_outputs(pipeline, tables, views)

        assert next(pipeline.query("select count(*) as cnt from v_now"))["cnt"] == 1

        pipeline.stop(force=True)


if __name__ == "__main__":
    unittest.main()
