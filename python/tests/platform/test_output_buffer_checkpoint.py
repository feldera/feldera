"""
A checkpoint must not stop the pipeline while an output buffer holds records.

A checkpoint waits for the output connectors to transmit the records up to the
checkpoint, but a connector with an output buffer holds them until the buffer is due.
The circuit skips non-barrier inputs (datagen, ad-hoc queries, etc.) for a checkpoint
that is requested, so it must take them again once a checkpoint runs.
"""

import uuid

from feldera import PipelineBuilder
from feldera.enums import FaultToleranceModel
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import (
    FELDERA_TEST_NUM_HOSTS,
    FELDERA_TEST_NUM_WORKERS,
    enterprise_only,
    single_host_only,
)
from tests import TEST_CLIENT, runs_on_gen2
from tests.wait import wait_for_condition

from .helper import gen_pipeline_name, pipeline_stats


@enterprise_only
@single_host_only
@gen_pipeline_name
def test_output_buffer_does_not_stall_checkpoint(pipeline_name):
    """The pipeline processes input while one checkpoint waits for the output buffer and
    another checkpoint is requested."""
    output_path = f"/tmp/feldera_ob_{uuid.uuid4().hex}.jsonl"

    # The buffer is due long after the test, so the first checkpoint cannot end.
    sql = f"""
CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY)
WITH (
    'connectors' = '[{{
        "transport": {{
            "name": "datagen",
            "config": {{"plan": [{{"rate": 1000}}]}}
        }}
    }}]'
);

CREATE MATERIALIZED VIEW v
WITH (
    'connectors' = '[{{
        "transport": {{
            "name": "file_output",
            "config": {{"path": "{output_path}"}}
        }},
        "format": {{"name": "json"}},
        "enable_output_buffer": true,
        "max_output_buffer_time": "1h"
    }}]'
) AS SELECT * FROM t;
""".strip()

    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql,
        runtime_config=RuntimeConfig(
            workers=FELDERA_TEST_NUM_WORKERS,
            hosts=FELDERA_TEST_NUM_HOSTS,
            # Without an interval: the test requests the checkpoints.
            fault_tolerance_model=FaultToleranceModel.AtLeastOnce,
        ),
    ).create_or_replace()

    pipeline.start()

    def wait_for_more_input():
        before = pipeline.stats().global_metrics.total_processed_records or 0
        wait_for_condition(
            f"the pipeline processes more than {before} records",
            lambda: (
                (pipeline.stats().global_metrics.total_processed_records or 0) > before
            ),
        )

    try:
        wait_for_more_input()
        pipeline.checkpoint()
        # Gen-2 does not report the activity.
        if not runs_on_gen2():
            wait_for_condition(
                "the checkpoint waits for the output buffer",
                lambda: (
                    pipeline_stats(pipeline_name)["checkpoint_activity"]["status"]
                    == "in_progress"
                ),
            )
        pipeline.checkpoint()
        # Steps that started before the request can still add records.
        for _ in range(5):
            wait_for_more_input()
    finally:
        pipeline.stop(force=True)
