import pytest

from feldera.enums import PipelineFieldSelector, PipelineStatus
from feldera.pipeline_builder import PipelineBuilder
from feldera.rest.errors import FelderaAPIError
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_HOSTS, FELDERA_TEST_NUM_WORKERS
from tests import TEST_CLIENT, enterprise_only

from .helper import (
    API_PREFIX,
    gen_pipeline_name,
    get,
    wait_until_compiled,
)

SQL_V1 = """CREATE TABLE t(x INT) WITH ('materialized' = 'true');
CREATE MATERIALIZED VIEW v1 AS SELECT x FROM t;
"""
SQL_V2 = SQL_V1 + "CREATE MATERIALIZED VIEW v2 AS SELECT x * 2 AS y FROM t;\n"


def start_running_pipeline(pipeline_name: str, sql: str = SQL_V1, **runtime_config):
    if "staged_program" not in (
        get(f"{API_PREFIX}/config").json().get("unstable_features") or ""
    ).split(","):
        pytest.skip("The manager does not enable the unstable feature 'staged_program'")
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql=sql,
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
    staged_version = pipeline.stage(sql=SQL_V2, timeout_s=600.0)
    assert staged_version == pipeline.program_version() + 1

    # The active program ran during the compilation.
    assert pipeline.status() == PipelineStatus.RUNNING
    assert list(pipeline.query("SELECT x FROM v1")) == [{"x": 1}]
    return staged_version


def start_staged(pipeline, staged_version: int, expected: PipelineStatus):
    staged = pipeline.staged_program()
    assert staged["program_code"] == SQL_V2
    pipeline.start(staged_program_version=staged_version, timeout_s=300.0)
    assert pipeline.status() == expected
    assert pipeline.program_version() == staged_version
    assert pipeline.program_code() == SQL_V2
    assert pipeline.staged_program() is None
    # A compilation at start would change this timestamp.
    active = TEST_CLIENT.get_pipeline(pipeline.name, PipelineFieldSelector.STATUS)
    assert active.program_status_since == staged["program_status_since"]


def assert_staged_diff_error(pipeline_name: str, error_code: str) -> dict:
    """GET the diff of the staged program and check that it fails with `error_code`."""
    response = get(f"{API_PREFIX}/pipelines/{pipeline_name}/staged/diff")
    assert response.status_code == 404, response.text
    error = response.json()
    assert error["error_code"] == error_code, error
    return error


@gen_pipeline_name
def test_staged_program_compiles_while_running(pipeline_name):
    """A staged program compiles while the pipeline runs, and the next start uses it."""
    pipeline = start_running_pipeline(pipeline_name)
    staged_version = stage_and_compile(pipeline)

    diff = get(f"{API_PREFIX}/pipelines/{pipeline_name}/staged/diff")
    assert diff.status_code == 200, diff.text
    assert diff.json()["program_diff"]["added_views"] == ["v2"]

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


@gen_pipeline_name
def test_staged_program_discard_and_errors(pipeline_name):
    """The SDK discards a staged program, reports a failed compilation, and refuses its start."""
    pipeline = start_running_pipeline(pipeline_name)
    assert_staged_diff_error(pipeline_name, "StagedProgramNotFound")

    # Staging the active program stages nothing.
    active_code = pipeline.program_code()
    assert pipeline.stage(sql=active_code) is None
    assert pipeline.staged_program() is None

    staged_version = pipeline.stage(sql=SQL_V2, wait=False)
    assert pipeline.staged_program()["program_version"] == staged_version
    pipeline.discard_staged_program()
    assert pipeline.staged_program() is None
    with pytest.raises(FelderaAPIError) as err:
        pipeline.discard_staged_program()
    assert err.value.error_code == "StagedProgramNotFound"

    with pytest.raises(RuntimeError, match="SqlError"):
        pipeline.stage(sql="CREATE VIEW broken AS SELECT * FROM missing;")
    # A staged program that does not compile has no dataflow to compare.
    error = assert_staged_diff_error(pipeline_name, "StagedProgramNotCompiled")
    assert "compilation status is sql_error" in error["message"]

    pipeline.stop(force=True)
    with pytest.raises(FelderaAPIError) as err:
        pipeline.start(
            staged_program_version=pipeline.staged_program()["program_version"]
        )
    assert err.value.error_code == "StagedProgramNotReady"
    assert pipeline.status() == PipelineStatus.STOPPED
    assert pipeline.program_code() == active_code


@gen_pipeline_name
def test_staged_program_diff_refuses_lateness(pipeline_name):
    """The diff of a staged program fails if the program has lateness, which blocks a bootstrap."""
    sql = """CREATE TABLE t(x INT) WITH ('materialized' = 'true');
CREATE MATERIALIZED VIEW v1 AS SELECT COUNT(*) AS c FROM t;
LATENESS v1.c 0;
"""
    pipeline = start_running_pipeline(pipeline_name, sql=sql)
    pipeline.stage(
        sql=sql + "CREATE MATERIALIZED VIEW v2 AS SELECT MAX(x) AS m FROM t;\n",
        timeout_s=600.0,
    )

    response = get(f"{API_PREFIX}/pipelines/{pipeline_name}/staged/diff")
    assert response.status_code == 400, response.text
    error = response.json()
    assert error["error_code"] == "BootstrapNotAllowed", error
    assert "lateness" in error["message"]
