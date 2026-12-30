from feldera.enums import PipelineStatus, ProgramStatus, StorageStatus
from feldera.rest.errors import FelderaAPIError
import pytest
from http import HTTPStatus
from feldera import PipelineBuilder, Pipeline
from feldera.runtime_config import RuntimeConfig
from feldera.enums import BootstrapPolicy, FaultToleranceModel
from tests import TEST_CLIENT
from .helper import (
    STORAGE_CLASS,
    VOLUME_ATTRIBUTES_CLASS,
    wait_for_condition,
    create_pipeline,
    patch_json,
    post_json,
    put_json,
    http_request,
    compilation_refreshes,
    wait_for_program_success,
    gen_pipeline_name,
    get_pipeline,
    start_pipeline,
    start_pipeline_as_paused,
    start_up_to,
    pause_pipeline,
    resume_pipeline,
    stop_pipeline,
    clear_pipeline,
    delete_pipeline,
    cleanup_pipeline,
    api_url,
    adhoc_query_json,
    post_no_body,
    wait_for_pipeline_reachable,
)
from tests import enterprise_only
from feldera.testutils import (
    FELDERA_TEST_NUM_WORKERS,
    FELDERA_TEST_NUM_HOSTS,
)


def _wait_for_stopped_with_error(name: str):
    pipeline = Pipeline.get(name, TEST_CLIENT)
    pipeline.wait_for_status(PipelineStatus.STOPPED)
    error = pipeline.deployment_error()
    if error is None:
        raise AssertionError("pipeline did stop but not with an error as expected")
    return error


def _ingress(name: str, table: str, body: str):
    r = http_request(
        "POST",
        api_url(f"/pipelines/{name}/ingress/{table}"),
        headers={"Content-Type": "text/plain"},
        data=body,
    )
    return r


def _ingest(name: str, table: str, body: str):
    """Ingest `body`, which must succeed, and wait until it is processed."""
    r = _ingress(name, table, body)
    assert r.status_code == HTTPStatus.OK, r.text
    TEST_CLIENT.wait_for_token(name, r.json()["token"])


# A start without a bootstrap goes through these statuses, in this order.
START_PHASES = [
    PipelineStatus.STOPPED,
    PipelineStatus.PROVISIONING,
    PipelineStatus.INITIALIZING,
    PipelineStatus.RUNNING,
]


@gen_pipeline_name
def test_deploy_pipeline(pipeline_name):
    """
    - Create pipeline with materialized table and view.
    - Start, ingest data, pause, query, restart, query again, stop & clear.
    """
    sql = (
        "CREATE TABLE t1(c1 INTEGER) WITH ('materialized' = 'true'); "
        "CREATE VIEW v1 AS SELECT * FROM t1;"
    )
    create_pipeline(pipeline_name, sql)

    start_pipeline(pipeline_name)
    wait_for_pipeline_reachable(pipeline_name)
    _ingest(pipeline_name, "t1", "1\n2\n3\n")
    _ingest(pipeline_name, "t1", "4\r\n5\r\n6")

    pause_pipeline(pipeline_name)
    got = adhoc_query_json(pipeline_name, "select * from t1 order by c1")
    assert got == [{"c1": i} for i in range(1, 7)]

    resume_pipeline(pipeline_name)
    wait_for_pipeline_reachable(pipeline_name)
    got = adhoc_query_json(pipeline_name, "select * from t1 order by c1")
    assert got == [{"c1": i} for i in range(1, 7)]

    stop_pipeline(pipeline_name, force=True)
    clear_pipeline(pipeline_name)


@gen_pipeline_name
def test_pipeline_panic(pipeline_name):
    """
    Pipeline that panics at runtime. Verify reported error_code == RuntimeError.WorkerPanic.
    """
    sql = (
        "CREATE TABLE t1(c1 INTEGER); "
        "CREATE VIEW v1 AS SELECT ELEMENT(ARRAY [2, 3]) FROM t1;"
    )
    create_pipeline(pipeline_name, sql)

    start_pipeline(pipeline_name)
    wait_for_pipeline_reachable(pipeline_name)
    _ingress(pipeline_name, "t1", "1\n2\n3\n")

    err = _wait_for_stopped_with_error(pipeline_name)
    assert err.get("error_code") == "RuntimeError.WorkerPanic"

    stop_pipeline(pipeline_name, force=True)
    clear_pipeline(pipeline_name)


@gen_pipeline_name
def test_pipeline_restart(pipeline_name):
    """
    Start -> stop (force) -> start -> stop (force & clear).
    """
    sql = "CREATE TABLE t1(c1 INTEGER); CREATE VIEW v1 AS SELECT * FROM t1;"
    create_pipeline(pipeline_name, sql)

    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=True)
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=True)
    clear_pipeline(pipeline_name)


@gen_pipeline_name
def test_pipeline_start_without_compiling(pipeline_name):
    """
    Attempt to start before compilation fully finishes (early start).
    Poll until state moves beyond Pending/CompilingSql then start.
    """
    r = post_json(
        api_url("/pipelines"),
        {
            "name": pipeline_name,
            "program_code": "CREATE TABLE foo (bar INTEGER);",
        },
    )
    assert r.status_code == HTTPStatus.CREATED

    # Wait until program status moves beyond early compilation states.
    # Keep a long timeout because parallel test runs can queue compilation.
    pipeline = Pipeline.get(pipeline_name, TEST_CLIENT)
    wait_for_condition(
        "program status moves past Pending/CompilingSql",
        lambda: (
            pipeline.program_status()
            not in (ProgramStatus.Pending, ProgramStatus.CompilingSql)
        ),
    )

    start_pipeline(pipeline_name, wait=False)


@gen_pipeline_name
def test_pipeline_deleted_during_program_compilation(pipeline_name):
    """
    Delete pipeline in each phase of its compilation; ensure no server failure
    and later we can still compile a simple program.
    """
    phases = [
        ProgramStatus.Pending,
        ProgramStatus.CompilingSql,
        ProgramStatus.SqlCompiled,
        ProgramStatus.CompilingRust,
    ]
    for idx, phase in enumerate(phases):
        name = f"{pipeline_name}_{idx}"
        cleanup_pipeline(name)
        r = post_json(
            api_url("/pipelines"),
            {
                "name": name,
                "program_code": "",
            },
        )
        assert r.status_code == HTTPStatus.CREATED
        pipeline = Pipeline.get(name, TEST_CLIENT)
        # A phase can pass between two polls, so a later one will do.
        wait_for_condition(
            f"the compilation reaches {phase}",
            lambda: pipeline.program_status().value >= phase.value,
            poll_interval_s=0.1,
        )
        dr = delete_pipeline(name)
        assert dr.status_code == HTTPStatus.OK, dr.text

    # Final validation: create a new pipeline and compile successfully
    final_name = pipeline_name
    r = post_json(
        api_url("/pipelines"),
        {"name": final_name, "program_code": ""},
    )
    assert r.status_code == HTTPStatus.CREATED
    wait_for_program_success(final_name, 1)


@gen_pipeline_name
def test_pipeline_stop_with_force_after_start(pipeline_name):
    """
    Force stop in each phase of a start.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT, pipeline_name, "CREATE TABLE t1(c1 INTEGER);"
    ).create_or_replace()

    for phase in START_PHASES:
        start_up_to(pipeline, phase)
        pipeline.stop(force=True)
        pipeline.start(wait=False)
        pipeline.stop(force=True)
        pipeline.clear_storage()


@gen_pipeline_name
def test_pipeline_stop_with_force(pipeline_name):
    """
    Sequences of starting/stopping with force.
    """
    create_pipeline(pipeline_name, "")

    # Already stopped
    stop_pipeline(pipeline_name, force=True)

    # Start (don't wait), immediately stop
    start_pipeline(pipeline_name, wait=False)
    stop_pipeline(pipeline_name, force=True)

    # Start (wait for running), stop
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=True)

    # Start (wait for paused), stop
    start_pipeline_as_paused(pipeline_name)
    stop_pipeline(pipeline_name, force=True)

    # Start (wait for running), stop twice in a row
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=True, wait=False)
    stop_pipeline(pipeline_name, force=True)

    # Stopping must complete before starting again.
    #
    # It is possible that the stopping happens very quickly, as such only if an error occurs,
    # is it checked that it is the correct error code.
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=True, wait=False)
    error = None
    try:
        start_pipeline(pipeline_name)
    except FelderaAPIError as e:
        error = e
    if error is not None:
        assert error.error_code == "IllegalPipelineAction"
    stop_pipeline(pipeline_name, force=True, wait=False)


@enterprise_only
@gen_pipeline_name
def test_pipeline_stop_without_force_after_start(pipeline_name):
    """
    Stop in each phase of a start.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT, pipeline_name, "CREATE TABLE t1(c1 INTEGER);"
    ).create_or_replace()

    for phase in START_PHASES:
        start_up_to(pipeline, phase)
        pipeline.stop(force=False)
        pipeline.start(wait=False)
        pipeline.stop(force=False)
        pipeline.clear_storage()


@enterprise_only
@gen_pipeline_name
def test_pipeline_stop_without_force(pipeline_name):
    """
    Sequences of starting/stopping without force (Enterprise only).
    """
    create_pipeline(pipeline_name, "")

    # Already stopped
    stop_pipeline(pipeline_name, force=False)

    # Start (don't wait), immediately stop
    start_pipeline(pipeline_name, wait=False)
    stop_pipeline(pipeline_name, force=False)

    # Start (wait for running), stop
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=False)

    # Start (wait for paused), stop
    start_pipeline_as_paused(pipeline_name)
    stop_pipeline(pipeline_name, force=False)

    # Start (wait for running), stop twice in a row
    start_pipeline(pipeline_name)
    stop_pipeline(pipeline_name, force=False, wait=False)
    stop_pipeline(pipeline_name, force=False)


@gen_pipeline_name
def test_pipeline_clear(pipeline_name):
    """
    Validate storage_status transitions and clear behavior.
    """
    create_pipeline(pipeline_name, "")

    obj = get_pipeline(pipeline_name, "status").json()
    assert StorageStatus.from_str(obj.get("storage_status")) == StorageStatus.CLEARED

    # Calling /clear does not have an effect
    cr = clear_pipeline(pipeline_name)
    assert cr.status_code == HTTPStatus.ACCEPTED

    # Start (becomes InUse)
    start_pipeline(pipeline_name)
    wait_for_pipeline_reachable(pipeline_name)
    obj = get_pipeline(pipeline_name, "status").json()
    assert StorageStatus.from_str(obj.get("storage_status")) == StorageStatus.INUSE

    # While running, clear is not possible
    cr = clear_pipeline(pipeline_name)
    assert cr.status_code == HTTPStatus.BAD_REQUEST, cr.text

    # Force stop -> still InUse
    stop_pipeline(pipeline_name, force=True)
    obj = get_pipeline(pipeline_name, "status").json()
    assert StorageStatus.from_str(obj.get("storage_status")) == StorageStatus.INUSE

    # Start then pause
    start_pipeline(pipeline_name)
    pause_pipeline(pipeline_name)
    obj = get_pipeline(pipeline_name, "status").json()
    assert StorageStatus.from_str(obj.get("storage_status")) == StorageStatus.INUSE

    # Clear while paused -> BAD_REQUEST
    cr = clear_pipeline(pipeline_name)
    assert cr.status_code == HTTPStatus.BAD_REQUEST

    # Force stop again, it should still be InUse
    stop_pipeline(pipeline_name, force=True)
    obj = get_pipeline(pipeline_name, "status").json()
    assert StorageStatus.from_str(obj.get("storage_status")) == StorageStatus.INUSE

    # Clear (may go through Clearing then Cleared). Allow two attempts.
    first = clear_pipeline(pipeline_name, wait=False)
    assert first.status_code == HTTPStatus.ACCEPTED
    second = clear_pipeline(pipeline_name, wait=True)
    assert second.status_code == HTTPStatus.ACCEPTED
    assert (
        StorageStatus.from_str(
            get_pipeline(pipeline_name, "status").json().get("storage_status")
        )
        == StorageStatus.CLEARED
    )


@gen_pipeline_name
def test_pipeline_clear_using_api(pipeline_name):
    """
    Validate storage_status transitions and clear behavior using the Python API.
    """
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()

    # Initially should be cleared
    assert pipeline.storage_status() == StorageStatus.CLEARED

    # Clearing should not fail or have an effect while cleared
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED

    # Starting should make it in-use
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE

    # While running, clear is not possible, and it should still be in-use
    error_code = None
    try:
        pipeline.clear_storage()
    except FelderaAPIError as e:
        error_code = e.error_code
    assert error_code == "StorageStatusImmutableUnlessStopped"
    assert pipeline.storage_status() == StorageStatus.INUSE

    # The same for non-blocking clear
    error_code = None
    try:
        pipeline.clear_storage(wait=False)
    except FelderaAPIError as e:
        error_code = e.error_code
    assert error_code == "StorageStatusImmutableUnlessStopped"
    assert pipeline.storage_status() == StorageStatus.INUSE

    # After stopping, it should still be in-use
    pipeline.stop(force=True)
    assert pipeline.storage_status() == StorageStatus.INUSE

    # Starting again makes it remain in use
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE
    pipeline.stop(force=True)

    # Clearing it should work when stopped
    assert pipeline.storage_status() == StorageStatus.INUSE
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED

    # Non-blocking clear should work as well
    pipeline.start()
    pipeline.stop(force=True)
    pipeline.clear_storage(wait=False)
    assert pipeline.storage_status() in [StorageStatus.CLEARING, StorageStatus.CLEARED]

    # Start just after might yield an error if it is still clearing
    try:
        pipeline.start()
    except FelderaAPIError as e:
        assert e.error_code == "CannotStartWhileClearingStorage"
    pipeline.stop(force=True)
    pipeline.clear_storage()


@gen_pipeline_name
def test_pipeline_clear_while_desired_provisioned(pipeline_name):
    """
    This tests the following scenario:
    - There is a pipeline that is stopped (`resources_status=Stopped`) and has
      state in storage (`storage_status=InUse`).
    - The pipeline is started (`resources_desired_status=Provisioned`) without
      waiting. It does not transition yet its `resources_status`. In order to make
      sure this fact is not based solely on quick timing, the test first started
      recompiling the program which takes a few seconds.
    - Before it transitions to `Provisioning` the user attempts to clear the pipeline.
      This should fail.
    """
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()
    pipeline.start()
    pipeline.stop(force=True)
    TEST_CLIENT.patch_pipeline(name=pipeline_name, sql="CREATE TABLE t1 (c1 INT);")
    pipeline.start(wait=False)
    error_code = None
    try:
        pipeline.clear_storage(wait=False)
    except FelderaAPIError as e:
        error_code = e.error_code
    assert error_code == "StorageStatusImmutableUnlessStopped", (
        f"User was able to clear storage without error or got the wrong error (error={error_code}), which shouldn't happen"
    )


@gen_pipeline_name
def test_start_as_standby_fails(pipeline_name):
    """
    Unable to start as standby if runtime configuration requirements are not met.
    """
    r = post_json(api_url("/pipelines"), {"name": pipeline_name, "program_code": ""})
    assert r.status_code == HTTPStatus.CREATED
    r = post_no_body(
        api_url(f"/pipelines/{pipeline_name}/start"), params={"initial": "standby"}
    )
    assert r.status_code == HTTPStatus.BAD_REQUEST
    assert r.json()["error_code"] == "InitialStandbyNotAllowed"


@gen_pipeline_name
def test_pipeline_bootstrap_policy_is_removed(pipeline_name):
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()
    for expectation in [
        BootstrapPolicy.ALLOW,
        BootstrapPolicy.REJECT,
        BootstrapPolicy.AWAIT_APPROVAL,
    ]:
        assert pipeline.bootstrap_policy() is None
        pipeline.start(bootstrap_policy=expectation)
        assert pipeline.bootstrap_policy() == expectation
        assert pipeline.bootstrap_policy() is not None
        pipeline.stop(force=True)
        assert pipeline.bootstrap_policy() is None


@gen_pipeline_name
def test_pipeline_double_start(pipeline_name):
    """
    Tests what calling the pipeline start multiple times works, as long as the
    bootstrap policy and initial are not changed.

    TODO: testing `initial=standby` requires setting up remote storage, and as
          such is commented out for now. It already tests the underlying mechanism
          using `initial=running` and `initial=paused`, and `initial=standby`
          is not a special case.
    """
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()

    # OK: basic
    pipeline.start()
    pipeline.start()
    pipeline.stop(force=True)

    # OK: same bootstrap policy
    for b in [
        BootstrapPolicy.ALLOW,
        BootstrapPolicy.REJECT,
        BootstrapPolicy.AWAIT_APPROVAL,
    ]:
        pipeline.start(bootstrap_policy=b)
        pipeline.start(bootstrap_policy=b)
        pipeline.stop(force=True)

    # OK: same initial
    pipeline.start()
    pipeline.start()
    pipeline.stop(force=True)
    pipeline.start_paused()
    pipeline.start_paused()
    pipeline.stop(force=True)
    # pipeline.start_standby()
    # pipeline.start_standby()
    # pipeline.stop(force=True)

    # FAIL: different bootstrap policy
    for b1, b2 in [
        (BootstrapPolicy.ALLOW, BootstrapPolicy.REJECT),
        (BootstrapPolicy.ALLOW, BootstrapPolicy.AWAIT_APPROVAL),
        (BootstrapPolicy.REJECT, BootstrapPolicy.ALLOW),
        (BootstrapPolicy.REJECT, BootstrapPolicy.AWAIT_APPROVAL),
        (BootstrapPolicy.AWAIT_APPROVAL, BootstrapPolicy.ALLOW),
        (BootstrapPolicy.AWAIT_APPROVAL, BootstrapPolicy.REJECT),
    ]:
        pipeline.start(bootstrap_policy=b1)
        with pytest.raises(FelderaAPIError) as e:
            pipeline.start(bootstrap_policy=b2)
        assert e.value.error_code == "BootstrapPolicyImmutableUnlessStopped"
        pipeline.stop(force=True)

    # FAIL: different initial
    pipeline.start()
    with pytest.raises(FelderaAPIError) as e:
        pipeline.start_paused()
    assert e.value.error_code == "InitialImmutableUnlessStopped"
    pipeline.stop(force=True)
    pipeline.start_paused()
    with pytest.raises(FelderaAPIError) as e:
        pipeline.start()
    assert e.value.error_code == "InitialImmutableUnlessStopped"
    pipeline.stop(force=True)
    # pipeline.start_paused()
    # pipeline.start_standby()
    # pipeline.stop(force=True)


@gen_pipeline_name
def test_pipeline_storage_details_no_checkpoints(pipeline_name):
    """
    Validate storage_status_details transitions and clear behavior using the Python API
    without checkpoints.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        "",
        runtime_config=RuntimeConfig(
            hosts=FELDERA_TEST_NUM_HOSTS, workers=FELDERA_TEST_NUM_WORKERS
        ),
    ).create_or_replace()

    # Initially no details
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None

    # Clearing again will still yield no details
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None

    # Starting should make it in-use with no checkpoints
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == {"checkpoints": []}

    # After stopping, the details should still be available
    pipeline.stop(force=True)
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == {"checkpoints": []}

    # Starting and stopping should not affect the details
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == {"checkpoints": []}
    pipeline.stop(force=True)
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == {"checkpoints": []}

    # Clearing it should clear away any details
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None


@gen_pipeline_name
@enterprise_only
def test_pipeline_storage_details_checkpoints(pipeline_name):
    """
    Validate storage_status_details transitions and clear behavior using the Python API
    with checkpoints.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        """
    CREATE TABLE t1 (
        val INT
    ) WITH (
        'materialized' = 'true',
        'connectors' = '[{
            "transport": {
                "name": "datagen",
                "config": {
                    "plan": [{
                        "limit": 1000000,
                        "rate": 1,
                        "fields": {
                            "val": { "strategy": "uniform", "range": [0, 1000000] }
                        }
                    }]
                }
            }
        }]'
    );
    """,
        runtime_config=RuntimeConfig(
            hosts=FELDERA_TEST_NUM_HOSTS,
            workers=FELDERA_TEST_NUM_WORKERS,
            # Without an interval, so there are only the checkpoints that the test makes.
            fault_tolerance_model=FaultToleranceModel.AtLeastOnce,
        ),
    ).create_or_replace()

    # Initially no details
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None

    # Clearing again will still yield no details
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None

    # Starting should make it in-use with no checkpoints
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == {"checkpoints": []}

    # Explicitly perform a checkpoint
    pipeline.checkpoint(wait=True)

    def listed_checkpoints() -> list:
        return pipeline.storage_status_details()["checkpoints"]

    # The manager lists the checkpoint once it has polled the pipeline.
    [first] = wait_for_condition("the manager lists a checkpoint", listed_checkpoints)
    assert pipeline.storage_status() == StorageStatus.INUSE

    # Explicitly perform another checkpoint
    pipeline.checkpoint(wait=True)

    # Check another checkpoint was made.  A single host keeps only the newest
    # checkpoint.  A multihost pipeline can also keep the one before it.
    wait_for_condition(
        "the manager lists the second checkpoint",
        lambda: listed_checkpoints()[-1] != first,
    )
    assert pipeline.storage_status() == StorageStatus.INUSE
    details = pipeline.storage_status_details()
    # Show the full list, in order, if an assertion fails.
    listing = f"first={first}\ncheckpoints={details['checkpoints']}"
    print(listing)
    assert 1 <= len(details["checkpoints"]) <= 2, listing

    # After stopping, the details should still be available
    pipeline.stop(force=True)
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == details

    # Starting and stopping should not affect the details
    pipeline.start()
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == details
    pipeline.stop(force=True)
    assert pipeline.storage_status() == StorageStatus.INUSE
    assert pipeline.storage_status_details() == details

    # Clearing it should clear away any details
    pipeline.clear_storage()
    assert pipeline.storage_status() == StorageStatus.CLEARED
    assert pipeline.storage_status_details() is None


@gen_pipeline_name
def test_refresh_version_due_to_status_changes(pipeline_name):
    """
    The `refresh_version` must grow only when something about the pipeline changes, so
    it settles once the pipeline runs, and each step of the lifecycle adds only a few.
    """

    def refresh_version() -> int:
        return TEST_CLIENT.http.get(f"/pipelines/{pipeline_name}?selector=status")[
            "refresh_version"
        ]

    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()
    assert refresh_version() == 1 + compilation_refreshes()
    pipeline.start()

    # The runner polls the pipeline every 2.5 s. If it wrote on each poll, no two
    # versions that are two polls apart would be equal.
    versions = []

    def version_settled() -> bool:
        versions.append(refresh_version())
        return len(versions) > 1 and versions[-1] == versions[-2]

    wait_for_condition(
        "the refresh version settles", version_settled, poll_interval_s=6.0
    )

    pipeline.stop(force=True)
    pipeline.clear_storage()
    assert refresh_version() <= versions[-1] + 10


def helper_test_restricted_runtime_config_edit(
    pipeline_name, pipeline, field, edit, retrieve, new_value
):
    pipeline.start()
    pipeline.stop(force=True)

    # Attempt to patch without cleared storage will fail
    runtime_config: dict = TEST_CLIENT.http.get(
        f"/pipelines/{pipeline_name}?selector=all"
    )["runtime_config"]
    runtime_config.update(edit)
    error = None
    try:
        TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    except FelderaAPIError as e:
        error = e
    assert error is not None, f"assert failed for: {field} -- error was: {error}"
    assert error.error_code == "EditRestrictedToClearedStorage", (
        f"assert failed for: {field} -- error was: {error}"
    )
    assert error.details["not_allowed"] == [field], (
        f"assert failed for: {field} -- error was: {error}"
    )
    assert (
        retrieve(
            TEST_CLIENT.http.get(f"/pipelines/{pipeline_name}?selector=all")[
                "runtime_config"
            ]
        )
        != new_value
    ), f"assert failed for: {field}"

    # Clear storage
    pipeline.clear_storage()

    # After clearing storage, it should work
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    assert (
        retrieve(
            TEST_CLIENT.http.get(f"/pipelines/{pipeline_name}?selector=all")[
                "runtime_config"
            ]
        )
        == new_value
    ), f"assert failed for: {field}"

    # Clear runtime config for the next field to test
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config={})


@gen_pipeline_name
def test_volume_attributes_class_edit_with_storage(pipeline_name):
    """`resources.volume_attributes_class` can change without clearing storage."""
    if not VOLUME_ATTRIBUTES_CLASS:
        pytest.skip("FELDERA_TEST_VOLUME_ATTRIBUTES_CLASS is not set")
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()
    pipeline.start()
    pipeline.stop(force=True)

    runtime_config: dict = TEST_CLIENT.http.get(
        f"/pipelines/{pipeline_name}?selector=all"
    )["runtime_config"]
    runtime_config["resources"]["volume_attributes_class"] = VOLUME_ATTRIBUTES_CLASS
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    assert (
        TEST_CLIENT.http.get(f"/pipelines/{pipeline_name}?selector=all")[
            "runtime_config"
        ]["resources"]["volume_attributes_class"]
        == VOLUME_ATTRIBUTES_CLASS
    )


@gen_pipeline_name
def test_runtime_config_edit_restricted(pipeline_name):
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()

    # runtime_config.workers
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.workers`",
        {"workers": 16},
        lambda r: r["workers"],
        16,
    )

    # runtime_config.resources.storage_max
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.resources.storage_max`",
        {"resources": {"storage_max": "10G"}},
        # An unset size is left out of the stored configuration, not null.
        lambda r: r["resources"].get("storage_max"),
        "10G",
    )

    # runtime_config.resources.storage_min
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.resources.storage_min`",
        {"resources": {"storage_min": "1G"}},
        lambda r: r["resources"].get("storage_min"),
        "1G",
    )

    # runtime_config.resources.namespace
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.resources.namespace`",
        {"resources": {"namespace": "example"}},
        lambda r: r["resources"]["namespace"],
        "example",
    )

    # runtime_config.resources.storage_class
    if STORAGE_CLASS:
        helper_test_restricted_runtime_config_edit(
            pipeline_name,
            pipeline,
            "`runtime_config.resources.storage_class`",
            {"resources": {"storage_class": STORAGE_CLASS}},
            lambda r: r["resources"]["storage_class"],
            STORAGE_CLASS,
        )


@gen_pipeline_name
def test_deployment_resources(pipeline_name):
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()
    runtime_config = TEST_CLIENT.http.get(f"/pipelines/{pipeline_name}?selector=all")[
        "runtime_config"
    ]
    runtime_config["resources"].update(
        {
            "cpu_cores_min": 0.5,
            "cpu_cores_max": 1,
            "memory_min": "1G",
            "memory_max": "1G",
            "storage_max": "4Gi",
        }
    )
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    url = api_url(f"/pipelines/{pipeline_name}")

    def patch(resources):
        return patch_json(url, {"deployment_config": {"resources": resources}})

    def assert_error(response, error_code):
        assert response.status_code == HTTPStatus.BAD_REQUEST, response.text
        assert response.json()["error_code"] == error_code, response.text

    def current():
        response = get_pipeline(pipeline_name, "all")
        assert response.status_code == HTTPStatus.OK, response.text
        return response.json()

    def current_cpu_cores_min():
        return current()["deployment_config"]["resources"]["cpu_cores_min"]

    def current_storage_max():
        return current()["deployment_config"]["resources"]["storage_max"]

    def put(deployment_config):
        pipeline = current()
        body = {
            key: pipeline[key]
            for key in [
                "name",
                "description",
                "runtime_config",
                "program_code",
                "udf_rust",
                "udf_toml",
                "program_config",
            ]
        }
        return put_json(url, {**body, "deployment_config": deployment_config})

    assert current()["deployment_config"] is None
    response = patch({"cpu_cores_min": 0.25})
    resizable = response.status_code != HTTPStatus.METHOD_NOT_ALLOWED
    if resizable:
        assert_error(response, "DeploymentRestrictedToRunning")
    else:
        assert response.json()["error_code"] == "UnsupportedPipelineAction", (
            response.text
        )

    pipeline.start()
    assert current_cpu_cores_min() == 0.5
    if not resizable:
        pipeline.stop(force=True)
        pytest.skip("the runner cannot resize a running pipeline in place")
    assert_error(patch({"cpu_cores_min": 2}), "InvalidDeploymentPatch")
    assert patch({"workers": 1}).status_code == HTTPStatus.BAD_REQUEST
    assert_error(
        patch_json(
            url,
            {
                "deployment_config": {"resources": {"cpu_cores_min": 0.25}},
                "description": "d",
            },
        ),
        "InvalidDeploymentPatch",
    )

    before = current()
    response = patch({"cpu_cores_min": 0.25})
    assert response.status_code == HTTPStatus.OK, response.text
    assert response.json()["deployment_config"]["resources"]["cpu_cores_min"] == 0.25
    after = current()
    assert after["deployment_config"]["resources"]["cpu_cores_min"] == 0.25
    assert after["runtime_config"] == before["runtime_config"]
    assert after["version"] == before["version"]
    # The runner also refreshes the pipeline when it writes the new resources.
    assert after["refresh_version"] > before["refresh_version"]

    # PUT accepts the deployment config only unchanged. While running, a PUT is
    # also refused when the platform version differs, as any PUT then changes it.
    response = put(after["deployment_config"])
    assert response.status_code == HTTPStatus.OK or (
        response.json()["error_code"] == "UpdateRestrictedToStopped"
    ), response.text
    assert_error(put({"resources": {"cpu_cores_min": 0.5}}), "InvalidDeploymentPatch")
    assert current_cpu_cores_min() == 0.25

    # A storage field can only increase, and one that is not set cannot be set.
    assert patch({"storage_max": "5Gi"}).status_code == HTTPStatus.OK
    assert_error(patch({"storage_max": "5000M"}), "InvalidDeploymentPatch")
    assert_error(patch({"storage_min": "5Gi"}), "InvalidDeploymentPatch")
    assert current_storage_max() == "5Gi"
    # A class that exists depends on the cluster, so only an empty one is tried.
    assert_error(patch({"volume_attributes_class": ""}), "InvalidDeploymentPatch")

    # A restart keeps the resize.
    pipeline.stop(force=True)
    pipeline.start()
    assert current_cpu_cores_min() == 0.25
    assert current_storage_max() == "5Gi"

    # Clearing storage resets it.
    pipeline.stop(force=True)
    pipeline.clear_storage()
    pipeline.start()
    assert current_cpu_cores_min() == 0.5
    assert current_storage_max() == "4Gi"

    # A CPU edit while stopped replaces it.
    assert patch({"cpu_cores_min": 0.25}).status_code == HTTPStatus.OK
    pipeline.stop(force=True)
    runtime_config["resources"]["cpu_cores_min"] = 0.75
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    pipeline.start()
    assert current_cpu_cores_min() == 0.75
    # ... and keeps a storage resize.
    assert patch({"storage_max": "6Gi"}).status_code == HTTPStatus.OK
    pipeline.stop(force=True)
    runtime_config["resources"]["cpu_cores_min"] = 0.5
    TEST_CLIENT.patch_pipeline(name=pipeline_name, runtime_config=runtime_config)
    pipeline.start()
    assert current_storage_max() == "6Gi"
    pipeline.stop(force=True)


@gen_pipeline_name
@enterprise_only
def test_runtime_config_edit_restricted_enterprise(pipeline_name):
    pipeline = PipelineBuilder(TEST_CLIENT, pipeline_name, "").create_or_replace()

    # runtime_config.hosts
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.hosts`",
        {"hosts": 2},
        lambda r: r["hosts"],
        2,
    )

    # runtime_config.fault_tolerance
    # The manager stores a duration in its reduced spelling, so "60s" reads
    # back as "1m".  The pipeline now has 2 hosts, which rule out
    # exactly-once.
    helper_test_restricted_runtime_config_edit(
        pipeline_name,
        pipeline,
        "`runtime_config.fault_tolerance`",
        {
            "fault_tolerance": {
                "model": "at_least_once",
                "checkpoint_interval": "60s",
            }
        },
        lambda r: r["fault_tolerance"],
        {"model": "at_least_once", "checkpoint_interval": "1m"},
    )


@gen_pipeline_name
def test_start_failed_compilation(pipeline_name):
    """
    A pipeline that failed to compile should immediately return an error when `/start` is called on it.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT, pipeline_name, "INVALID SQL"
    ).create_or_replace(wait=False)
    try:
        TEST_CLIENT._wait_for_compilation(pipeline_name)
    except RuntimeError:
        pass
    assert pipeline.program_status() == ProgramStatus.SqlError
    error = None
    try:
        pipeline.start()
    except FelderaAPIError as e:
        error = e
    assert error is not None and error.error_code == "CannotStartWithCompilationError"


@gen_pipeline_name
def test_connector_stats_errors_count(pipeline_name):
    """
    Tests that the connector statistics number of errors is set.
    """
    pipeline = PipelineBuilder(
        TEST_CLIENT, pipeline_name, "CREATE TABLE t1 (v1 INT);"
    ).create_or_replace()
    pipeline.start()
    wait_for_pipeline_reachable(pipeline_name)
    _ingest(pipeline_name, "t1", "1\n2\n3\n")
    assert (
        _ingress(pipeline_name, "t1", "a\nb\nc\nd\n").status_code
        == HTTPStatus.BAD_REQUEST
    )
    _ingest(pipeline_name, "t1", "4\n5\n6\n")

    def pipeline_counts_all_errors() -> bool:
        num_errors = sum(
            endpoint.metrics.num_parse_errors for endpoint in pipeline.stats().inputs
        )
        assert num_errors <= 4
        return num_errors == 4

    def manager_counts_all_errors() -> bool:
        # Without `connector_stats` if the last probe of the pipeline timed out.
        details = pipeline.deployment_runtime_status_details() or {}
        num_errors = details.get("connector_stats", {}).get("num_errors", 0)
        assert num_errors <= 4
        return num_errors == 4

    wait_for_condition("/stats counts 4 parse errors", pipeline_counts_all_errors)
    # The manager polls the pipeline, and stores the details at most every 10 s.
    wait_for_condition("the manager counts 4 errors", manager_counts_all_errors)
    assert pipeline.stats().global_metrics.total_completed_records == 6
    assert (
        TEST_CLIENT.http.get(
            f"/pipelines/{pipeline_name}?selector=status_with_connectors"
        )["connectors"]["num_errors"]
        == 4
    )
