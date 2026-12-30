# Python Testing

## Overview

This directory contains the main integration tests for feldera.
Think about where to add new tests when covering any new features or bug fixes.
The tests are organized into these categories:

1. **Runtime Tests**: These tests validate the core functionality of feldera's runtime
   (e.g., adapters, ingress, egress, query execution, checkpointing, object store sync,
   and result correctness).
   There are three types of runtime tests:
     - `runtime` folder: These are tests that use `pytest`, `unittest` to run. See advice
        below on how to reduce redundant compilation cycles.
     - `runtime_aggtest` folder: These tests use a custom testing framework designed for
        batching many SQL programs into a single pipeline.
     - `workloads` These tests are designed to run larger, standardized workloads
        like TPC-H or TPC-DS. They can be used for benchmarking as well.
2. **Platform Tests**: These tests focus on testing the platform-specific features of feldera.
    They ensure that REST APIs, configurations, deployment work as expected and the platform
    is robust w.r.g. to scale etc.
    Sometimes there is obvious overlap with runtime tests, but platform tests are more
    focused on the platform layer and should not need to test any runtime features in
    depth.
    Platform tests are located in the `platform` folder: These are standard unit tests that
    use the `pytest` framework.

## Running `pytest` Tests

To run unit tests (with 8 parallel processes):

```bash
cd python && uv run python -m pytest -n 8 tests/
```

- This will detect and run all test files that match the pattern `test_*.py` or
  `*_test.py`.
- By default, the tests expect a running Feldera instance at `http://localhost:8080`.
  To override the default endpoint, set the `FELDERA_HOST` environment variable.

To run tests from a specific file:

```bash
(cd python && uv run python -m pytest ./tests/runtime/path-to-file.py)
```

To run a specific test:

```bash
uv run python -m pytest tests/platform/test_shared_pipeline.py::TestPipeline::test_adhoc_query_hash -v
```

### RBAC and authentication tests

The RBAC suite starts its own manager and HTTPS identity providers. Run it
serially because the scenarios retain database state across manager restarts:

```bash
cargo build -p pipeline-manager
cd python
uv run python -m pytest -n0 tests/platform_rbac
```

`test_8_boundaries.py` also runs independently. It extends the route matrix with
API keys, OIDC trusts, and encoded URLs, and checks malformed tenant headers,
invalid signed tokens, and access across tenants. Set `FELDERA_TEST_BINARY` to
test a different manager binary, or `FELDERA_TEST_IMAGE` for the container backend.
Run only one native suite at a time: embedded Postgres binds port 8082.

### Reducing Compilation Cycles

To reduce redundant compilation cycles during testing:

* **Inherit from `SharedTestPipeline`** instead of `unittest.TestCase`.
* **Define DDLs** (e.g., `CREATE TABLE`, `CREATE VIEW`) using the **@SQL** annotation for each test method.
  * All DDLs from all test functions in the class are combined into a single program, which compiles once.
  * Each test runs the program in its own pipeline, named after the test.
    Give each test a name that no other test in `tests/` uses, or two tests can use the same pipeline at the same time.
  * If a table or view is already defined in one test, it can be used directly in others without redefinition.
  * Ensure that all table and view names are unique within the class.
* Use `@enterprise_only` on tests that require Enterprise features. Their DDLs will be skipped on OSS builds.
* Use `self.set_runtime_config(...)` to override the default pipeline config.
  * Reset it at the end using `self.reset_runtime_config()`.
* Access the pipeline of the test via `self.pipeline`.

If a test ever need to create a pipeline manually, e.g., by using `PipelineBuilder`
directly, make sure to generate a unique pipeline name to avoid any conflicts in CI.
You can use the `unique_pipeline_name` helper function from `feldera.testutils` for this
purpose.

#### Example

```python
from tests.shared_test_pipeline import SharedTestPipeline, sql

class TestAverage(SharedTestPipeline):
    @sql("""
        CREATE TABLE students(id INT, name STRING);
        CREATE MATERIALIZED VIEW v AS SELECT * FROM students;
    """)
    def test_average(self):
        ...
        self.pipeline.start()
        self.pipeline.input_pandas("students", df)
        self.pipeline.wait_for_completion(True)
        ...
```

### Tests and time

A slow machine must not fail a test. `ruff` bans the clock and `sleep` in `tests/`.

| To wait for | Use |
|---|---|
| Your own input | `input_json` or `execute(wait=True)`, which wait by themselves |
| A listener to receive the changes of an input | `listener.wait_for_token(token)` |
| A connector to send all its rows | its `end_of_input` metric, then a completion token |
| A log line | `wait_for_log_line` in `platform/helper.py` |
| Anything else | `wait_for_condition` in `wait.py` |
| Nothing more to happen | A later event on the same path, then check what came before it |

A wait has no limit of its own: `wait.py` has one for all, and the pytest timeout ends a
test that hangs. A unit test takes the `fake_clock` fixture instead of real time.

## Running `runtime_aggtest` Tests

These tests run with a different testing framework. To execute them, use:

```bash
cd python
PYTHONPATH=`pwd` ./tests/runtime_aggtest/run.sh
```

## Standard pytests

If a test doesn't fit cleanly into the previous models, you can write it
as an ordinary pytest. Make sure the test is self-contained and does not
interfere with other tests.

You can use the `gen_pipeline_name` decorator to generate a unique pipeline name
for each test run. It will also try to shutdown and clean the state of the pipeline
after the test completed.

```python
@gen_pipeline_name
def test_some_property(pipeline_name):
    pass
```

## Cleaning up after a run

Teardown only runs while the test process is alive. A cancelled workflow run, an
evicted runner or a job timeout kills pytest outright, and every pipeline that
was running at that moment keeps consuming compute on the shared CI instance.

`tests/stop_ci_run_pipelines.py` sweeps up what such a run left behind. It
matches the prefix `unique_pipeline_name` stamps on every test pipeline.

```bash
cd python
PYTHONPATH=`pwd` uv run python -m tests.stop_ci_run_pipelines --prefix <sha5>_
```

Whatever cleanup a test does itself should go through
`feldera.testutils.reclaim_pipeline`: it bounds every wait, and it clears
storage even when the stop failed instead of abandoning a running pipeline.
