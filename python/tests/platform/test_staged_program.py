from http import HTTPStatus

import pytest

from feldera.enums import PipelineStatus
from feldera.pipeline_builder import PipelineBuilder
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_HOSTS, FELDERA_TEST_NUM_WORKERS
from tests import TEST_CLIENT, enterprise_only

from .helper import (
    API_PREFIX,
    gen_pipeline_name,
    get,
    get_pipeline,
    patch_json,
    post_no_body,
    wait_for_condition,
    wait_until_compiled,
)

SQL_V1 = """CREATE TABLE t(x INT) WITH ('materialized' = 'true');
CREATE MATERIALIZED VIEW v1 AS SELECT x FROM t;
"""
SQL_V2 = SQL_V1 + "CREATE MATERIALIZED VIEW v2 AS SELECT x * 2 AS y FROM t;\n"


def start_running_pipeline(pipeline_name: str, **runtime_config):
    if "staged_program" not in (
        get(f"{API_PREFIX}/config").json().get("unstable_features") or ""
    ).split(","):
        pytest.skip("The manager does not enable the unstable feature 'staged_program'")
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql=SQL_V1,
        runtime_config=RuntimeConfig(
            workers=FELDERA_TEST_NUM_WORKERS,
            hosts=FELDERA_TEST_NUM_HOSTS,
            **runtime_config,
        ),
    ).create_or_replace()
    wait_until_compiled(pipeline)
    pipeline.start()
    pipeline.input_json("t", [{"x": 1}])
    return pipeline


def stage_and_compile(pipeline) -> int:
    """Stage SQL_V2 on the running pipeline and wait until it compiles."""
    r = patch_json(
        f"{API_PREFIX}/pipelines/{pipeline.name}/staged", {"program_code": SQL_V2}
    )
    assert r.status_code == HTTPStatus.OK, r.text
    staged_version = r.json()["staged_program"]["program_version"]
    assert staged_version == pipeline.program_version() + 1

    def staged_status():
        info = get_pipeline(pipeline.name, "status").json()
        return info["staged_program"]["program_status"]

    wait_for_condition(
        "the staged program compiles",
        lambda: staged_status() == "Success",
        timeout_s=600.0,
        poll_interval_s=1.0,
    )

    # The active program ran during the compilation.
    assert pipeline.status() == PipelineStatus.RUNNING
    assert list(pipeline.query("SELECT x FROM v1")) == [{"x": 1}]
    return staged_version


def start_staged(pipeline, staged_version: int, expected: PipelineStatus):
    staged = get_pipeline(pipeline.name, "status").json()["staged_program"]
    r = post_no_body(
        f"{API_PREFIX}/pipelines/{pipeline.name}/start"
        f"?staged_program_version={staged_version}"
    )
    assert r.status_code == HTTPStatus.ACCEPTED, r.text
    wait_for_condition(
        f"the pipeline with the staged program becomes {expected}",
        lambda: pipeline.status() == expected,
        timeout_s=300.0,
        poll_interval_s=1.0,
    )
    info = get_pipeline(pipeline.name, "all").json()
    assert info["program_version"] == staged_version
    assert info["program_code"] == SQL_V2
    assert "staged_program" not in info
    # A compilation at start would change this timestamp.
    assert info["program_status_since"] == staged["program_status_since"]


@gen_pipeline_name
def test_staged_program_compiles_while_running(pipeline_name):
    """A staged program compiles while the pipeline runs, and the next start uses it."""
    pipeline = start_running_pipeline(pipeline_name)
    staged_version = stage_and_compile(pipeline)

    pipeline.stop(force=True)
    start_staged(pipeline, staged_version, PipelineStatus.RUNNING)

    pipeline.input_json("t", [{"x": 3}])
    assert list(pipeline.query("SELECT y FROM v2")) == [{"y": 6}]


@enterprise_only
@gen_pipeline_name
def test_staged_program_bootstraps_from_checkpoint(pipeline_name):
    """A start with the staged program bootstraps the new view from the checkpoint."""
    pipeline = start_running_pipeline(pipeline_name, fault_tolerance_model=None)
    staged_version = stage_and_compile(pipeline)

    pipeline.checkpoint(True)
    pipeline.stop(force=True)
    start_staged(pipeline, staged_version, PipelineStatus.AWAITINGAPPROVAL)

    diff = pipeline.deployment_runtime_status_details()["approval_diff"]
    assert diff["program_diff"]["added_views"] == ["v2"]
    pipeline.approve()
    pipeline.wait_for_status(PipelineStatus.RUNNING, timeout=300)

    assert list(pipeline.query("SELECT y FROM v2")) == [{"y": 2}]
