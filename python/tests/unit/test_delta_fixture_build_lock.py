"""Concurrent builders of one cached Delta fixture must not collide.

``ensure_delta_spark_fixture`` caches at a path shared by every test needing
that fixture, so xdist workers reach it at once. The build is not idempotent
(data file and physical column names are fresh per build), so two builders
placing a tree at once leave a log describing files the tree does not have.

The builder subprocess is stubbed: this covers the locking, not PySpark.
"""

from __future__ import annotations

import json
import multiprocessing
import os
import pathlib
import shutil
import subprocess
import sys
import time
import uuid

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from tests.utils import (  # noqa: E402
    BUILD_POINTER,
    LOCAL_FIXTURE_ROOT,
    DeltaTestLocation,
)

# Any existing file: the builder run is stubbed, only its bytes are hashed.
_STUB_BUILDER = __file__

# Wide enough that an unlocked second builder lands inside the first's window.
_BUILD_SECONDS = 1.0
_BUILDERS = 2


@pytest.fixture(autouse=True)
def _delta_spark_env_prepared(monkeypatch):
    """Skip the real download of delta-spark: the Spark runs here are stubbed."""
    from tests import utils

    monkeypatch.setattr(utils, "_PREPARED_DELTA_SPARK_ENVS", {utils.DELTA_SPARK_SPEC})


def _write_fake_delta_tree(staging: pathlib.Path, seed: int) -> None:
    """Write a minimal Delta tree whose data file name is unique to ``seed``.

    The log names a data file only this build produced, which is what makes a
    concurrent build destructive.
    """
    log_dir = staging / "_delta_log"
    log_dir.mkdir(parents=True, exist_ok=True)
    data_file = f"part-00000-{seed}.parquet"
    (staging / data_file).write_text(str(seed), encoding="utf-8")
    (log_dir / "00000000000000000000.json").write_text(
        json.dumps({"add": {"path": data_file}}), encoding="utf-8"
    )


def _build_fixture(subpath: str, build_log: str, barrier) -> None:
    """Child process: build the fixture once, recording that it did.

    Spawned, so the ``flock`` is crossed by real processes as xdist does it.
    """
    # Drive the local backend; the S3 branch wants MinIO credentials.
    os.environ.pop("CI", None)

    from tests import utils

    def fake_builder_run(cmd, **kwargs):
        staging = pathlib.Path(cmd[-1])
        time.sleep(_BUILD_SECONDS)
        _write_fake_delta_tree(staging, seed=os.getpid())
        with open(build_log, "a", encoding="utf-8") as handle:
            handle.write(f"{os.getpid()}\n")
        return subprocess.CompletedProcess(cmd, 0)

    utils._run_spark_subprocess = fake_builder_run
    utils._PREPARED_DELTA_SPARK_ENVS.add(utils.DELTA_SPARK_SPEC)

    loc = utils.DeltaTestLocation.create("fixture_lock_test", stable_subpath=subpath)
    barrier.wait()
    utils.ensure_delta_spark_fixture(loc, _STUB_BUILDER)


def _build_distinct_fixture(subpath: str, run_log: str, barrier) -> None:
    """Child process: build its own fixture, logging when Spark ran."""
    os.environ.pop("CI", None)

    from tests import utils

    def fake_builder_run(cmd, **kwargs):
        start = time.monotonic()
        time.sleep(_BUILD_SECONDS)
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), seed=os.getpid())
        with open(run_log, "a", encoding="utf-8") as handle:
            handle.write(f"{start} {time.monotonic()}\n")
        return subprocess.CompletedProcess(cmd, 0)

    utils._run_spark_subprocess = fake_builder_run
    utils._PREPARED_DELTA_SPARK_ENVS.add(utils.DELTA_SPARK_SPEC)

    loc = utils.DeltaTestLocation.create("fixture_lock_test", stable_subpath=subpath)
    barrier.wait()
    utils.ensure_delta_spark_fixture(loc, _STUB_BUILDER)


def test_builders_of_different_fixtures_do_not_overlap(tmp_path):
    """Spark runs share the uv and Ivy caches, so they must run one at a time.

    Neither cache tolerates concurrent writers, so the per-fixture lock is not
    enough when two workers build different fixtures.
    """
    if shutil.which("uv") is None:
        pytest.skip("ensure_delta_spark_fixture requires `uv` on PATH")

    subpaths = [f"build_lock_test_{uuid.uuid4().hex}" for _ in range(_BUILDERS)]
    run_log = tmp_path / "runs.txt"
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(_BUILDERS)
    workers = [
        ctx.Process(
            target=_build_distinct_fixture, args=(subpath, str(run_log), barrier)
        )
        for subpath in subpaths
    ]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=120)
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=10)
    finally:
        for subpath in subpaths:
            shutil.rmtree(LOCAL_FIXTURE_ROOT / subpath, ignore_errors=True)

    assert [worker.exitcode for worker in workers] == [0] * _BUILDERS
    runs = sorted(
        tuple(map(float, line.split()))
        for line in run_log.read_text(encoding="utf-8").splitlines()
    )
    assert len(runs) == _BUILDERS
    for (_, prev_end), (next_start, _) in zip(runs, runs[1:]):
        assert next_start >= prev_end, (
            f"Spark runs overlapped ({runs}): concurrent runs corrupt the "
            "shared uv and Ivy caches"
        )


def _fixture_dir(subpath: str) -> pathlib.Path:
    """Local cache directory of the stub builder's fixture at ``subpath``."""
    from tests import utils

    key = utils._fixture_key(_STUB_BUILDER, (), utils.DELTA_SPARK_SPEC)
    return LOCAL_FIXTURE_ROOT / subpath / key


@pytest.fixture(name="fixture_subpath")
def fixture_subpath_fixture():
    """A cache path of this test's own, removed afterwards."""
    subpath = f"build_lock_test_{uuid.uuid4().hex}"
    yield subpath
    shutil.rmtree(LOCAL_FIXTURE_ROOT / subpath, ignore_errors=True)


def test_concurrent_builders_build_once(tmp_path, fixture_subpath):
    """Racing builders produce exactly one build and one coherent tree."""
    if shutil.which("uv") is None:
        pytest.skip("ensure_delta_spark_fixture requires `uv` on PATH")

    build_log = tmp_path / "builds.txt"
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(_BUILDERS)
    workers = [
        ctx.Process(
            target=_build_fixture,
            args=(fixture_subpath, str(build_log), barrier),
        )
        for _ in range(_BUILDERS)
    ]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=120)
        # A wedged builder is the failure under test: reap it, or
        # multiprocessing's atexit join hangs pytest instead of failing it.
        if worker.is_alive():
            worker.terminate()
            worker.join(timeout=10)

    builds = build_log.read_text(encoding="utf-8").split() if build_log.exists() else []
    assert len(builds) == 1, (
        f"exactly one process may build the fixture, but {len(builds)} did "
        f"({builds}); the losers must wait on the lock and then see the "
        "finished fixture instead of rebuilding over it"
    )

    assert [worker.exitcode for worker in workers] == [0] * _BUILDERS, (
        "a non-zero exit means the builders tripped over each other's place-tree"
    )

    fixture_dir = _fixture_dir(fixture_subpath)
    assert (fixture_dir / DeltaTestLocation.READY_MARKER).is_file(), (
        "the completion marker must be present once the tree is placed"
    )

    log_file = fixture_dir / "_delta_log" / "00000000000000000000.json"
    added = json.loads(log_file.read_text(encoding="utf-8"))["add"]["path"]
    assert (fixture_dir / added).is_file(), (
        f"the log names data file '{added}' which is not in the tree: the "
        "fixture is a mix of two builds"
    )


def test_half_placed_fixture_is_rebuilt(monkeypatch, fixture_subpath):
    """A tree left behind by a builder that died mid-place must not be reused.

    It already has a ``_delta_log``, so the log-existence check alone would
    hand the wreckage to every later test.
    """
    if shutil.which("uv") is None:
        pytest.skip("ensure_delta_spark_fixture requires `uv` on PATH")

    monkeypatch.delenv("CI", raising=False)

    from tests import utils

    # Log placed, data file and marker never written.
    fixture_dir = _fixture_dir(fixture_subpath)
    (fixture_dir / "_delta_log").mkdir(parents=True, exist_ok=True)
    (fixture_dir / "_delta_log" / "00000000000000000000.json").write_text(
        json.dumps({"add": {"path": "part-00000-vanished.parquet"}}), encoding="utf-8"
    )
    assert utils.DeltaTestLocation(
        uri="", connector_config={}, root_path="", local_dir=fixture_dir
    ).delta_log_exists(), "precondition: the half-placed tree looks present"

    builds = []

    def fake_builder_run(cmd, **kwargs):
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), seed=len(builds))
        builds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(utils, "_run_spark_subprocess", fake_builder_run)

    loc = utils.DeltaTestLocation.create(
        "fixture_lock_test", stable_subpath=fixture_subpath
    )
    utils.ensure_delta_spark_fixture(loc, _STUB_BUILDER)

    assert len(builds) == 1, (
        "a fixture without the completion marker must be rebuilt, not reused"
    )
    assert (fixture_dir / DeltaTestLocation.READY_MARKER).is_file()
    assert not (fixture_dir / "part-00000-vanished.parquet").exists(), (
        "the rebuild must replace the half-placed tree, not merge with it"
    )


def test_hung_builder_is_timed_out_and_retried(monkeypatch, tmp_path, fixture_subpath):
    """A builder that hangs (e.g. in Ivy resolution) must be killed and retried.

    Without a timeout it would hold the test until pytest-timeout fires.
    """
    if shutil.which("uv") is None:
        pytest.skip("ensure_delta_spark_fixture requires `uv` on PATH")

    monkeypatch.delenv("CI", raising=False)

    from tests import utils

    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    calls = []

    def fake_builder_run(cmd, timeout_s=None, **kwargs):
        calls.append(timeout_s)
        if timeout_s is None:
            pytest.fail("the builder subprocess must be run with a timeout")
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(cmd, timeout_s)
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), seed=len(calls))
        return subprocess.CompletedProcess(cmd, 0, stdout="done")

    monkeypatch.setattr(utils, "_run_spark_subprocess", fake_builder_run)

    loc = utils.DeltaTestLocation.create(
        "fixture_lock_test", stable_subpath=fixture_subpath
    )
    utils.ensure_delta_spark_fixture(loc, _STUB_BUILDER)

    assert len(calls) == 2, "a timed-out build must be retried once"
    assert (_fixture_dir(fixture_subpath) / DeltaTestLocation.READY_MARKER).is_file()

    calls.clear()
    assert utils.run_delta_spark("stub_script.py", [tmp_path]) == "done"
    assert len(calls) == 2, "run_delta_spark must retry a timed-out run"


def test_slow_first_env_resolve_is_not_timed_out(monkeypatch, tmp_path):
    """On a slow network, uv's first download of PySpark alone can exceed the
    per-run timeout. Killing it discards the partial download, so every retry
    starts over and fails the same way.

    A fake ``uv`` on PATH stands in: its first run "downloads" for longer than
    the timeout, after which the environment exists and runs are fast.
    """
    from tests import utils

    env_ready = tmp_path / "env_ready"
    fake_uv = tmp_path / "uv"
    fake_uv.write_text(
        "#!/bin/sh\n"
        f'[ -f "{env_ready}" ] || {{ sleep 3; touch "{env_ready}"; }}\n'
        "echo done\n"
    )
    fake_uv.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    monkeypatch.setattr(utils, "_PREPARED_DELTA_SPARK_ENVS", set())

    output = utils.run_delta_spark("stub_script.py", timeout_s=1)

    assert output == "done\n"


def _process_state(pid: int) -> str:
    """``ps`` state letters of ``pid``, or ``""`` once it is gone."""
    return subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
    ).stdout.strip()


def test_timed_out_run_kills_the_whole_process_group(tmp_path):
    """Killing only ``uv`` would leave the Spark JVM under it running.

    A real subprocess tree stands in for ``uv -> python -> JVM``: the child
    starts a grandchild, records its pid, then hangs.
    """
    from tests import utils

    pid_file = tmp_path / "grandchild.pid"
    script = (
        "import subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
        f"open({str(pid_file)!r}, 'w').write(str(child.pid))\n"
        "time.sleep(60)\n"
    )
    with pytest.raises(subprocess.TimeoutExpired):
        utils._run_spark_subprocess(
            [sys.executable, "-c", script], capture_output=True, timeout_s=3
        )

    assert pid_file.is_file(), "the child never got to start its grandchild"
    grandchild = int(pid_file.read_text())
    # A dead but not yet reaped grandchild still shows up, as a zombie.
    utils.wait_for_condition(
        f"grandchild {grandchild} killed with the group",
        lambda: _process_state(grandchild) in ("", "Z", "Z+"),
        timeout_s=10,
        poll_interval_s=0.1,
    )


@pytest.mark.parametrize(
    ("tag", "expected"), [("multihost", "suite-multihost"), ("", "suite")]
)
def test_stable_path_is_suite_namespaced(monkeypatch, tag, expected):
    """Concurrent CI suites must not share a fixture path in the MinIO bucket."""
    from tests import utils

    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("FELDERA_TEST_TAG_SUFFIX", tag)
    monkeypatch.setenv("CI_K8S_MINIO_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("CI_K8S_MINIO_SECRET_ACCESS_KEY", "secret")

    loc = utils.DeltaTestLocation.create("p", stable_subpath="column_mapping_v3")

    assert loc.root_path.endswith(f"_fixtures/{expected}/column_mapping_v3")


class _FakeBucket:
    """A local directory behaving like an object store: writes need no parent dirs."""

    def __init__(self, root: pathlib.Path):
        import pyarrow.fs as pafs

        self._root = root
        self._fs = pafs.SubTreeFileSystem(str(root), pafs.LocalFileSystem())

    def open_output_stream(self, path: str, *args, **kwargs):
        (self._root / path).parent.mkdir(parents=True, exist_ok=True)
        return self._fs.open_output_stream(path, *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._fs, name)


def _remote_location(monkeypatch, root: pathlib.Path, subpath: str):
    """A CI-shaped (bucket) fixture location, backed by a local directory."""
    from tests import utils

    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("CI_K8S_MINIO_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("CI_K8S_MINIO_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setattr(
        utils.ObjectStore,
        "pyarrow_fs",
        lambda self: _FakeBucket(root),
    )
    return utils.DeltaTestLocation.create("p", stable_subpath=subpath)


@pytest.fixture(name="remote")
def remote_fixture(monkeypatch, tmp_path):
    """Builds the stub fixture in a fake bucket; returns (ensure, builds, root)."""
    if shutil.which("uv") is None:
        pytest.skip("ensure_delta_spark_fixture requires `uv` on PATH")

    from tests import utils

    builds = []

    def fake_builder_run(cmd, **kwargs):
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), seed=len(builds))
        builds.append(cmd)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(utils, "_run_spark_subprocess", fake_builder_run)
    subpath = f"build_lock_test_{uuid.uuid4().hex}"

    def ensure(builder=_STUB_BUILDER, is_present=None):
        loc = _remote_location(monkeypatch, tmp_path, subpath)
        utils.ensure_delta_spark_fixture(loc, builder, is_present=is_present)
        return loc

    return ensure, builds, tmp_path


def _age_pointer(root: pathlib.Path, loc, days: float) -> None:
    """Make the pointer next to ``loc``'s build look ``days`` old."""
    pointer = root / pathlib.Path(loc.root_path).parent / BUILD_POINTER
    content = json.loads(pointer.read_text())
    content["created_s"] -= days * 24 * 3600
    pointer.write_text(json.dumps(content))


def test_remote_fixture_is_reused_while_young(remote):
    """A build under the age limit is shared, not rebuilt."""
    ensure, builds, root = remote
    first = ensure()
    _age_pointer(root, first, 4)
    second = ensure()

    assert len(builds) == 1, "a 4-day-old build must be reused"
    assert second.uri == first.uri


def test_remote_fixture_is_rebuilt_before_the_bucket_expires_it(remote):
    """The CI bucket deletes objects after 7 days, so a 6-day-old build is
    replaced before any of its files can vanish under a test."""
    ensure, builds, root = remote
    first = ensure()
    _age_pointer(root, first, 6)
    second = ensure()

    assert len(builds) == 2, "a build older than FIXTURE_MAX_AGE_S must be rebuilt"
    assert second.uri != first.uri


@pytest.mark.parametrize("content", ["", "not json", "{}", '{"build": "x"}', "[]"])
def test_damaged_pointer_is_rebuilt(remote, content):
    """A damaged pointer must not fail every test until someone deletes it."""
    ensure, builds, root = remote
    first = ensure()
    pointer = root / pathlib.Path(first.root_path).parent / BUILD_POINTER
    pointer.write_text(content)
    second = ensure()

    assert len(builds) == 2, "a damaged pointer must trigger a rebuild"
    assert second.uri != first.uri


def test_rebuild_leaves_the_old_build_untouched(remote):
    """A run still reading the old build must not see its files change."""
    ensure, builds, root = remote
    first = ensure()
    old_dir = root / first.root_path
    before = {p: p.read_bytes() for p in old_dir.rglob("*") if p.is_file()}
    _age_pointer(root, first, 6)
    ensure()

    after = {p: p.read_bytes() for p in old_dir.rglob("*") if p.is_file()}
    assert after == before, "a rebuild must write a new build, not modify the old one"


def test_changed_builder_gets_its_own_fixture(remote, tmp_path):
    """Editing a builder must not keep serving the old builder's tables."""
    ensure, builds, root = remote
    first = ensure()
    changed = tmp_path / "changed_builder.py"
    changed.write_text(pathlib.Path(_STUB_BUILDER).read_text() + "\n# changed\n")
    second = ensure(changed)

    assert len(builds) == 2, "a changed builder must build, not reuse"
    assert second.uri != first.uri


def test_young_build_rejected_by_is_present_is_rebuilt(remote):
    """A build without the content a caller needs (e.g. no DV entries) is not reused."""
    ensure, builds, root = remote
    first = ensure()
    second = ensure(is_present=lambda candidate: candidate.uri != first.uri)

    assert len(builds) == 2, "a build is_present rejects must be rebuilt"
    assert second.uri != first.uri
