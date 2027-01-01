"""Delta tables that only Delta Spark can write, and runs of Delta Spark itself.

Some Delta features (deletion vectors, column-mapping schema evolution) can only be
written by Delta Spark, not by delta-rs or the ``deltalake`` wheel. A test module
declares each such table as a :class:`DeltaSparkFixture`, whose builder is a
standalone script. Builds are cached, across runs too.

Spark downloads its packages, and a build takes tens of seconds, so neither belongs
into a test that has a time limit: :func:`prepare_delta_spark` runs after the
collection, before the first test, and builds all missing fixtures in one JVM.
"""

import contextlib
import fcntl
import hashlib
import json
import logging
import os
import pathlib
import re
import shutil
import signal
import subprocess
import tempfile
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from types import ModuleType

from tests.utils import LOCAL_FIXTURE_ROOT, DeltaTestLocation

DELTA_SPARK_SPEC = "delta-spark>=4.2,<5"
_SCRIPTS = pathlib.Path(__file__).parent / "platform" / "fixtures"

# Downloads can hang, so each of the tries gets this long.
_DOWNLOAD_LIMIT_S = 300.0
_DOWNLOAD_TRIES = 3

_SUBMIT_ARGS = [
    "--repositories https://repo1.maven.org/maven2/",
    # A few hundred rows: Spark's cluster-sized task counts would turn each command into
    # thousands of empty tasks. Every shuffle splits by the first, Delta rebuilds the
    # table state by the second, and VACUUM splits its file listing by the third.
    "--conf spark.sql.shuffle.partitions=1",
    "--conf spark.databricks.delta.snapshotPartitions=1",
    "--conf spark.sql.sources.parallelPartitionDiscovery.parallelism=1",
    "pyspark-shell",
]
_SPARK_ENV = {
    # Maven Central can refuse CI with a 4xx, which Spark reports as "not found":
    # resolve from Google's mirror of Central first, then from Central.
    "DEFAULT_ARTIFACT_REPOSITORY": "https://maven-central.storage-download.googleapis.com/maven2/",
    "PYSPARK_SUBMIT_ARGS": " ".join(_SUBMIT_ARGS),
}


@dataclass(frozen=True)
class DeltaSparkFixture:
    """A cached Delta table and the script that builds it.

    :param subpath: Where the builds are cached; see ``stable_subpath`` of
        :meth:`DeltaTestLocation.create`.
    :param script: Name of the builder in ``platform/fixtures``. It writes a Delta
        table to the directory given as its first argument.
    :param args: Arguments after the directory, each passed as ``str()``.
    :param is_present: Whether a table has the content that the tests want.
    :param packages: What ``uv run --with`` installs for the builder.
    """

    subpath: str
    script: str | os.PathLike[str]
    args: tuple[object, ...] = ()
    is_present: Callable[[DeltaTestLocation], bool] = DeltaTestLocation.delta_log_exists
    packages: str = DELTA_SPARK_SPEC

    def location(self, mode: str) -> DeltaTestLocation:
        """The table, for an input connector in ``mode``. Builds it if it is missing."""
        build = self._find_build(mode)
        if build is None:
            build_missing([self])
            build = self._find_build(mode)
        assert build is not None, f"no build of {self.subpath} after building it"
        return build

    def _root(self, mode: str = "snapshot") -> DeltaTestLocation:
        """Where the builds of this version of the builder go. The path has a hash of
        the builder and its arguments, so a changed builder never reads a stale build."""
        inputs = [
            (_SCRIPTS / self.script).read_text(encoding="utf-8"),
            [str(arg) for arg in self.args],
            self.packages,
        ]
        key = hashlib.sha256(json.dumps(inputs).encode()).hexdigest()[:16]
        root = DeltaTestLocation.create(
            self.subpath, mode=mode, stable_subpath=self.subpath
        )
        return root.subdir(key)

    def _find_build(self, mode: str = "snapshot") -> DeltaTestLocation | None:
        """The current usable build, if there is one: complete, young enough that the
        CI bucket does not delete it under a test, and accepted by ``is_present``."""
        build = self._root(mode).current_build()
        return build if build is not None and self.is_present(build) else None


def prepare_delta_spark(modules: Iterable[ModuleType]) -> None:
    """Do the slow work that the tests of ``modules`` need Delta Spark for: build the
    fixtures that they declare, and download the packages for :func:`run_delta_spark`.

    Every process of a test run calls this, and the first one does the work. A failure is
    only logged: the tests that need the result try again, and report it.
    """
    modules = list(modules)
    fixtures = {
        value
        for module in modules
        for value in vars(module).values()
        if isinstance(value, DeltaSparkFixture)
    }
    with _lock("prepare"):
        done = _run_marker("prepared")
        if done.exists():
            return
        try:
            build_missing(sorted(fixtures, key=lambda fixture: fixture.subpath))
            if any(vars(m).get("run_delta_spark") is run_delta_spark for m in modules):
                _download_packages(DELTA_SPARK_SPEC)
        except (subprocess.SubprocessError, OSError, RuntimeError):
            logging.exception("could not prepare Delta Spark before the tests")
        finally:
            done.touch()


def build_missing(fixtures: Sequence[DeltaSparkFixture]) -> None:
    """Build those of ``fixtures`` that have no current build.

    :raises subprocess.SubprocessError: If a download or a builder fails.
    """
    if all(fixture._find_build() for fixture in fixtures):
        return
    with _lock("delta-spark-fixtures"):
        # Whoever held the lock before us may have built some already.
        missing = [f for f in fixtures if f._find_build() is None]
        for packages in sorted({fixture.packages for fixture in missing}):
            _build([f for f in missing if f.packages == packages], packages)


def _build(fixtures: Sequence[DeltaSparkFixture], packages: str) -> None:
    """Build ``fixtures`` in one process, so that they share the start of the JVM."""
    # Staged, so that a build that fails half way never reaches the cache.
    with tempfile.TemporaryDirectory(prefix="feldera_delta_fixture_") as staging:
        jobs = [
            [str(_SCRIPTS / fixture.script), f"{staging}/{i}", *map(str, fixture.args)]
            for i, fixture in enumerate(fixtures)
        ]
        run_delta_spark(
            _SCRIPTS / "run_builders.py", [json.dumps(jobs)], packages=packages
        )
        for fixture, (_, tree, *_) in zip(fixtures, jobs):
            fixture._root().place_build(pathlib.Path(tree))
            if fixture._find_build() is None:
                raise RuntimeError(
                    f"{fixture.script} ran, but its table at {fixture.subpath} is absent"
                )


def run_delta_spark(
    script: str | os.PathLike[str],
    args: Sequence[object] = (),
    *,
    packages: str = DELTA_SPARK_SPEC,
) -> str:
    """Run a standalone Delta Spark script and return its stdout.

    :param args: Arguments after the script path, each passed as ``str()``.
    :raises subprocess.SubprocessError: If a download or the script fails.
    """
    _download_packages(packages)
    # Every run uses uv's package cache and Spark's Ivy cache, and neither tolerates
    # concurrent writers: uv times out on its lock and Ivy leaves truncated jars.
    command = _uv_run("--offline", packages, script, *args)
    with _lock("delta-spark"):
        return _run_in_group(command, timeout_s=None)


def _download_packages(packages: str) -> None:
    """Fill the package caches of uv and Ivy, once per test run and host.

    This is the only step that uses the network, so the only one that can hang: with
    full caches, neither uv nor Ivy asks a server. A try that fails or exceeds its limit
    is followed by another one.
    """
    done = _run_marker(f"downloaded {packages}")
    command = _uv_run("--no-offline", packages, _SCRIPTS / "download_jars.py")
    with _lock("delta-spark"):
        for attempt in range(1, _DOWNLOAD_TRIES + 1):
            if done.exists():
                return
            try:
                _run_in_group(command, timeout_s=_DOWNLOAD_LIMIT_S)
                done.touch()
            except subprocess.SubprocessError as e:
                logging.warning(
                    "download of %s failed (attempt %d/%d)\n%s\n%s",
                    packages,
                    attempt,
                    _DOWNLOAD_TRIES,
                    e,
                    e.stderr,
                )
                if attempt == _DOWNLOAD_TRIES:
                    raise


def _run_marker(what: str) -> pathlib.Path:
    """The file whose presence tells all processes of this test run that ``what`` is
    done."""
    run_id = os.environ.get("PYTEST_XDIST_TESTRUNUID", os.getpid())
    key = hashlib.sha256(f"{what} {run_id}".encode()).hexdigest()[:16]
    marker = LOCAL_FIXTURE_ROOT / ".runs" / key
    marker.parent.mkdir(parents=True, exist_ok=True)
    return marker


def _uv_run(network: str, packages: str, *script_and_args: object) -> list[str]:
    """``--no-project``: a script depends on ``packages`` only, never on this project."""
    if shutil.which("uv") is None:
        raise RuntimeError(f"`uv` is required on PATH to run {script_and_args[0]}")
    uv_run = ["uv", "run", network, "--no-project", "--with", packages, "python"]
    return [*uv_run, *map(str, script_and_args)]


def _run_in_group(command: Sequence[str], *, timeout_s: float | None) -> str:
    """Run ``command`` in its own process group and return its stdout; the whole
    group dies with it.

    ``uv run`` starts ``python`` which starts the JVM. A plain
    ``subprocess.run(timeout=...)`` SIGKILLs only ``uv``, which cannot forward
    the signal, so a hung Spark would survive and overlap the next run.

    :raises subprocess.CalledProcessError: On a non-zero exit, like ``check=True``.
    :raises subprocess.TimeoutExpired: After ``timeout_s`` seconds.
    """
    proc = subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
        env={**os.environ, **_SPARK_ENV},
    )
    try:
        stdout, stderr = proc.communicate(timeout=timeout_s)
    finally:
        # Also after a clean exit: a leftover child is never wanted. Only
        # ``proc`` itself is reaped; orphans in the group fall to init.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()
    if proc.returncode != 0:
        logging.error("%s failed:\n%s", command, stderr)
        raise subprocess.CalledProcessError(proc.returncode, command, stdout, stderr)
    return stdout


@contextlib.contextmanager
def _lock(key: str) -> Iterator[None]:
    """Hold the lock ``key``, which all test processes on this host share.

    Builders on other hosts are safe without it: each remote build gets its own
    directory. The kernel drops the lock if its holder dies.
    """
    lock_dir = LOCAL_FIXTURE_ROOT / ".locks"
    lock_dir.mkdir(parents=True, exist_ok=True)
    lock_path = lock_dir / f"{re.sub(r'[^A-Za-z0-9._-]', '_', key)}.lock"
    with open(lock_path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
