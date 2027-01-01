"""Delta Spark fixtures (``tests/delta_spark.py``): one build for all processes that
need it, one Spark run at a time, and a cache that never hands out half a table.

A build is not idempotent (data file and physical column names are fresh per build),
so two builders placing a tree at once leave a log describing files the tree does not
have. No test here runs Spark: a fake writes the tables.
"""

from __future__ import annotations

import fcntl
import json
import multiprocessing
import pathlib
import shutil
import subprocess
import sys
import uuid
from types import ModuleType

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from tests import delta_spark, utils  # noqa: E402
from tests.delta_spark import DeltaSparkFixture  # noqa: E402
from tests.utils import BUILD_POINTER, DeltaTestLocation  # noqa: E402
from tests.wait import wait_for_condition  # noqa: E402

# Any existing file: the builder run is stubbed, only its bytes are hashed.
_STUB_BUILDER = __file__

pytestmark = pytest.mark.skipif(
    shutil.which("uv") is None, reason="the fixtures need `uv` on PATH"
)


@pytest.fixture(name="cache_root", autouse=True)
def cache_root_fixture(monkeypatch, tmp_path) -> pathlib.Path:
    """Gives each test a cache of its own on the local backend. The S3 branch wants
    MinIO credentials."""
    monkeypatch.delenv("CI", raising=False)
    for module in (utils, delta_spark):
        monkeypatch.setattr(module, "LOCAL_FIXTURE_ROOT", tmp_path)
    return tmp_path


def _write_fake_delta_tree(tree: pathlib.Path, build: str) -> None:
    """Write a minimal Delta tree whose log names a data file of this ``build`` only,
    which is what makes a concurrent build destructive."""
    log_dir = tree / "_delta_log"
    log_dir.mkdir(parents=True)
    data_file = f"part-00000-{build}.parquet"
    (tree / data_file).write_text(build, encoding="utf-8")
    (log_dir / "00000000000000000000.json").write_text(
        json.dumps({"add": {"path": data_file}}), encoding="utf-8"
    )


def _fake_run(command, *, timeout_s) -> str:
    """Stands in for ``_run_in_group``: writes the trees of a run of the builders."""
    if "run_builders.py" in command[-2]:
        for _script, tree, *_args in json.loads(command[-1]):
            _write_fake_delta_tree(pathlib.Path(tree), uuid.uuid4().hex)
    return ""


def _is_build(command) -> bool:
    return "run_builders.py" in command[-2]


def _build_with_a_rival(root, subpath, barrier, rival_arrived, num_running, builds):
    """Child process: build a fixture while another process builds one.

    Spawned, so the ``flock`` is crossed by real processes as xdist does it. The fake
    Spark holds its run open until the rival either blocks on a lock or is running, too.
    """
    real_flock = fcntl.flock

    def flock(handle, operation):
        if operation == fcntl.LOCK_EX:
            try:
                return real_flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                rival_arrived.set()
        return real_flock(handle, operation)

    def fake_run(command, *, timeout_s):
        if not _is_build(command):
            return ""
        with num_running.get_lock():
            num_running.value += 1
            is_overlapping = num_running.value > 1
        if is_overlapping:
            rival_arrived.set()
        rival_arrived.wait()
        output = _fake_run(command, timeout_s=timeout_s)
        builds.put(is_overlapping)
        with num_running.get_lock():
            num_running.value -= 1
        return output

    utils.LOCAL_FIXTURE_ROOT = delta_spark.LOCAL_FIXTURE_ROOT = root
    delta_spark.fcntl.flock = flock
    delta_spark._run_in_group = fake_run
    barrier.wait()
    DeltaSparkFixture(subpath, _STUB_BUILDER).location("snapshot")


def _run_rivals(root: pathlib.Path, subpaths: list[str]) -> list[bool]:
    """Build the fixtures at ``subpaths`` in one process each. Returns, for each build
    that ran, whether it overlapped with another one."""
    ctx = multiprocessing.get_context("spawn")
    builds = ctx.SimpleQueue()
    shared = (ctx.Barrier(len(subpaths)), ctx.Event(), ctx.Value("i", 0), builds)
    # Daemons, so that a wedged builder cannot outlive the test run.
    rivals = [
        ctx.Process(
            target=_build_with_a_rival, args=(root, subpath, *shared), daemon=True
        )
        for subpath in subpaths
    ]
    for rival in rivals:
        rival.start()
    for rival in rivals:
        rival.join()
    assert [rival.exitcode for rival in rivals] == [0] * len(rivals)
    overlaps = []
    while not builds.empty():
        overlaps.append(builds.get())
    return overlaps


def test_builders_of_different_fixtures_do_not_overlap(cache_root):
    """Spark runs share the uv and Ivy caches, which tolerate no concurrent writers,
    so they must run one at a time."""
    assert _run_rivals(cache_root, ["a", "b"]) == [False, False]


def test_concurrent_builders_build_once(monkeypatch, cache_root):
    """Racing builders produce exactly one build and one coherent tree."""
    assert _run_rivals(cache_root, ["a", "a"]) == [False], (
        "the loser must wait on the lock and then see the finished fixture"
    )

    monkeypatch.setattr(delta_spark, "_run_in_group", None)  # no further build
    table = DeltaSparkFixture("a", _STUB_BUILDER).location("snapshot").local_dir
    log_file = table / "_delta_log" / "00000000000000000000.json"
    added = json.loads(log_file.read_text(encoding="utf-8"))["add"]["path"]
    assert (table / added).is_file(), (
        f"the log names data file '{added}' which is not in the tree: the "
        "fixture is a mix of two builds"
    )


def test_missing_fixtures_share_one_run(monkeypatch):
    """The fixtures of all collected modules are built in one run, so that no test
    waits for the builds of others."""
    runs = []

    def fake_run(command, *, timeout_s):
        runs.append(command)
        return _fake_run(command, timeout_s=timeout_s)

    monkeypatch.setattr(delta_spark, "_run_in_group", fake_run)
    modules = [ModuleType("a"), ModuleType("b")]
    for module in modules:
        module.FIXTURE = DeltaSparkFixture(module.__name__, _STUB_BUILDER)

    delta_spark.prepare_delta_spark(modules)
    assert [len(json.loads(run[-1])) for run in runs if _is_build(run)] == [2]

    runs.clear()
    delta_spark.prepare_delta_spark(modules)
    for module in modules:
        assert module.FIXTURE.location("snapshot").delta_log_exists()
    assert runs == []


def test_only_one_process_of_a_run_prepares(monkeypatch):
    """After a failed preparation, the other processes of the run do not repeat it."""
    runs = []

    def failing_run(command, *, timeout_s):
        runs.append(command)
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr(delta_spark, "_run_in_group", failing_run)
    module = ModuleType("a")
    module.FIXTURE = DeltaSparkFixture("a", _STUB_BUILDER)

    delta_spark.prepare_delta_spark([module])
    assert len(runs) == delta_spark._DOWNLOAD_TRIES
    delta_spark.prepare_delta_spark([module])
    assert len(runs) == delta_spark._DOWNLOAD_TRIES, "expected no further run"

    with pytest.raises(subprocess.CalledProcessError):
        module.FIXTURE.location("snapshot")


def test_half_placed_fixture_is_rebuilt(monkeypatch):
    """A tree left behind by a builder that died mid-place must not be reused."""
    monkeypatch.setattr(delta_spark, "_run_in_group", _fake_run)
    fixture = DeltaSparkFixture("a", _STUB_BUILDER)
    table = fixture.location("snapshot").local_dir
    (table / DeltaTestLocation.READY_MARKER).unlink()
    (table / "part-00000-stale.parquet").touch()

    assert fixture.location("snapshot").local_dir == table
    assert (table / DeltaTestLocation.READY_MARKER).is_file()
    assert not (table / "part-00000-stale.parquet").exists(), (
        "the rebuild must replace the half-placed tree, not merge with it"
    )


def test_hung_download_is_timed_out_and_retried(monkeypatch):
    """A download that hangs (e.g. in Ivy resolution) must be killed and retried, and
    done only once per test run."""
    limits = []

    def fake_run(command, *, timeout_s):
        limits.append(timeout_s)
        if len(limits) == 1:
            raise subprocess.TimeoutExpired(command, timeout_s)
        return "done"

    monkeypatch.setattr(delta_spark, "_run_in_group", fake_run)

    assert delta_spark.run_delta_spark("stub_script.py") == "done"
    limit_s = delta_spark._DOWNLOAD_LIMIT_S
    assert limits == [limit_s, limit_s, None], "expected two downloads, then the script"

    limits[1:] = []
    delta_spark.run_delta_spark("stub_script.py")
    assert limits == [limit_s, None], "expected no further download"


def _process_state(pid: int) -> str:
    """``ps`` state letters of ``pid``, or ``""`` once it is gone."""
    return subprocess.run(
        ["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True
    ).stdout.strip()


def test_timed_out_run_kills_the_whole_process_group(monkeypatch, tmp_path):
    """Killing only ``uv`` would leave the Spark JVM under it running.

    A real subprocess tree stands in for ``uv -> python -> JVM``: the child
    starts a grandchild, records its pid, then hangs.
    """
    pid_file = tmp_path / "grandchild.pid"
    # Renamed into place, so that the file is never seen without the pid.
    script = (
        "import os, subprocess, sys\n"
        "hang = [sys.executable, '-c', 'import signal; signal.pause()']\n"
        "child = subprocess.Popen(hang)\n"
        f"open({str(pid_file)!r} + '.new', 'w').write(str(child.pid))\n"
        f"os.rename({str(pid_file)!r} + '.new', {str(pid_file)!r})\n"
        "child.wait()\n"
    )

    def time_out_once_hung(proc, timeout=None):
        wait_for_condition("the grandchild runs", pid_file.is_file)
        raise subprocess.TimeoutExpired(proc.args, timeout)

    monkeypatch.setattr(subprocess.Popen, "communicate", time_out_once_hung)
    with pytest.raises(subprocess.TimeoutExpired):
        delta_spark._run_in_group([sys.executable, "-c", script], timeout_s=1)
    monkeypatch.undo()

    grandchild = int(pid_file.read_text())
    # A dead but not yet reaped grandchild still shows up, as a zombie.
    wait_for_condition(
        f"grandchild {grandchild} killed with the group",
        lambda: _process_state(grandchild) in ("", "Z", "Z+"),
    )


@pytest.mark.parametrize(
    ("tag", "expected"), [("multihost", "suite-multihost"), ("", "suite")]
)
def test_stable_path_is_suite_namespaced(monkeypatch, tag, expected):
    """Concurrent CI suites must not share a fixture path in the MinIO bucket."""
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


@pytest.fixture(name="remote")
def remote_fixture(monkeypatch, tmp_path):
    """Builds the stub fixture in a fake bucket; returns (ensure, builds, root)."""
    root = tmp_path / "bucket"
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("CI_K8S_MINIO_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("CI_K8S_MINIO_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setattr(utils.ObjectStore, "pyarrow_fs", lambda self: _FakeBucket(root))
    builds = []

    def fake_run(command, *, timeout_s):
        if _is_build(command):
            builds.append(command)
        return _fake_run(command, timeout_s=timeout_s)

    monkeypatch.setattr(delta_spark, "_run_in_group", fake_run)

    def ensure(builder=_STUB_BUILDER, **options):
        return DeltaSparkFixture("a", builder, **options).location("snapshot")

    return ensure, builds, root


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
