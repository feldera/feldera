import gzip
import io
import json
import zipfile
from http import HTTPStatus

import pytest

from feldera.pipeline_builder import PipelineBuilder
from feldera.rest.errors import FelderaAPIError
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_HOSTS, FELDERA_TEST_NUM_WORKERS
from tests import TEST_CLIENT, runs_on_gen2
from .helper import gen_pipeline_name, wait_for_condition

# Time that one call of `slow` takes, so the time of a circuit step that
# processes a record.
STEP_SECS = 45


@gen_pipeline_name
def test_support_bundle_starts_during_slow_step(pipeline_name):
    """
    A support bundle that collects new data sends its first bytes before a
    long circuit step completes, and it holds the circuit profile.

    Regression test for feldera/cloud#2163: the bundle sent no byte until it
    had all of its data, so a proxy closed the idle connection.
    """
    sql = """
CREATE TABLE t (x BIGINT NOT NULL);
CREATE FUNCTION slow(x BIGINT NOT NULL) RETURNS BIGINT NOT NULL;
CREATE MATERIALIZED VIEW v AS SELECT slow(x) AS y FROM t;
"""
    udf_rust = f"""
pub fn slow(x: i64) -> Result<i64, Box<dyn std::error::Error>> {{
    std::thread::sleep(std::time::Duration::from_secs({STEP_SECS}));
    Ok(x)
}}
"""
    if runs_on_gen2():
        udf_rust = f"""
use feldera_udf::prelude::*;

#[feldera_udf]
pub fn slow(x: i64) -> i64 {{
    std::thread::sleep(std::time::Duration::from_secs({STEP_SECS}));
    x
}}
"""
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql,
        udf_rust=udf_rust,
        runtime_config=RuntimeConfig(
            workers=FELDERA_TEST_NUM_WORKERS,
            hosts=FELDERA_TEST_NUM_HOSTS,
            fault_tolerance_model=None,
        ),
    ).create_or_replace()
    pipeline.start()

    def bundle_that_starts_during_a_step() -> bytes | None:
        """Start a slow step and collect a bundle. None if the step ended before the
        first bytes arrived: always so with the bug, and else only after a stall."""
        completed_before = pipeline.stats().global_metrics.total_completed_records
        pipeline.input_json("t", {"x": 1}, wait=False)
        wait_for_condition("a step takes the record", record_is_in_a_step)
        response = TEST_CLIENT.http.get(
            path=f"/pipelines/{pipeline_name}/support_bundle",
            stream=True,
        )
        chunks = response.iter_content(chunk_size=None)
        first = next(chunks)
        completed = pipeline.stats().global_metrics.total_completed_records
        bundle = first + b"".join(chunks)
        return bundle if completed == completed_before else None

    def record_is_in_a_step() -> bool:
        metrics = pipeline.stats().global_metrics
        return (
            metrics.total_input_records > metrics.total_completed_records
            and metrics.buffered_input_records == 0
        )

    bundle = wait_for_condition(
        "a bundle starts during a slow step", bundle_that_starts_during_a_step
    )
    with zipfile.ZipFile(io.BytesIO(bundle)) as zip_file:
        names = zip_file.namelist()
        profiles = [n for n in names if n.endswith("/circuit_profile.json.gz")]
        assert profiles, names
        with zip_file.open(profiles[0]) as member:
            with gzip.GzipFile(fileobj=member) as gz:
                profile = json.load(gz)
    assert "worker_profiles" in profile

    pipeline.stop(force=True)


@gen_pipeline_name
def test_support_bundle_no_user_data(pipeline_name):
    # The bundle removes the log lines that have this text.
    target = "feldera_user_data"
    sql = f"""
        CREATE TABLE t (x INT);
        CREATE TABLE {target} (x INT);
        CREATE MATERIALIZED VIEW v AS SELECT * FROM t;
    """
    # The pipeline log has the text of a parse error only at the debug level.
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql,
        runtime_config=RuntimeConfig(logging="debug"),
    ).create_or_replace()
    pipeline.start()
    try:
        bad_value = "support_bundle_invalid_integer"
        for table in ("t", target):
            with pytest.raises(FelderaAPIError) as error:
                TEST_CLIENT.push_to_pipeline(
                    pipeline_name,
                    table,
                    "json",
                    [{"x": bad_value}],
                    array=True,
                    update_format="raw",
                )
            assert error.value.status_code == HTTPStatus.BAD_REQUEST
        wait_for_condition(
            "the input connectors report the parse errors",
            lambda: (
                sum(e.metrics.num_parse_errors for e in pipeline.stats().inputs) == 2
            ),
        )

        # A manager with `RUST_LOG` gives it to the pipeline, and `logging` then has no
        # effect: the log can have no debug line. The name of the endpoint is in the
        # parse error line at each level, so the second table gives a line to remove.
        kept_line = "parse error on input endpoint 't.api-ingress"
        removed_line = f"parse error on input endpoint '{target}.api-ingress"
        wait_for_condition(
            "the pipeline log has the two parse error lines",
            lambda: (
                {kept_line, removed_line}
                <= {
                    text
                    for line in pipeline.logs(follow=False)
                    for text in (kept_line, removed_line)
                    if text in line
                }
            ),
        )
        with zipfile.ZipFile(io.BytesIO(pipeline.support_bundle(limit=1))) as archive:
            (logs_path,) = [
                name for name in archive.namelist() if name.endswith("/logs.txt")
            ]
            logs = archive.read(logs_path)
            assert kept_line.encode() in logs
            assert removed_line.encode() in logs

        bundle = pipeline.support_bundle(no_user_data=True, limit=1)
        with zipfile.ZipFile(io.BytesIO(bundle)) as archive:
            names = archive.namelist()
            (logs_path,) = [name for name in names if name.endswith("/logs.txt")]
            logs = archive.read(logs_path)
            assert kept_line.encode() in logs
            assert target.encode() not in logs
            (stats_path,) = [name for name in names if name.endswith("/stats.json")]
            stats_bytes = archive.read(stats_path)
            for name in names:
                content = archive.read(name)
                if name.endswith(".gz"):
                    content = gzip.decompress(content)
                assert bad_value.encode() not in content, name
        stats = json.loads(stats_bytes)
        entries = [
            entry
            for connector in stats["inputs"]
            for entry in connector.get("parse_errors") or []
        ]
        assert len(entries) == 2
        for entry in entries:
            assert "record" not in entry
            assert entry["message"] == "Message removed because no_user_data is true."
    finally:
        pipeline.stop(force=True)
