import contextlib
import dataclasses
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
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from feldera.testutils import suite_tag

if TYPE_CHECKING:
    from feldera.output_handler import OutputHandler


# Environment variables naming the object stores tests use; see ObjectStore.
OBJECT_STORE_URI_ENV = "CI_OBJECT_STORE_URI"
INPUTS_STORE_URI_ENV = "CI_OBJECT_STORE_INPUTS_URI"

# Settings of the s3:// shape of ObjectStore: a per-run MinIO, or any
# S3-compatible store with static keys. Unused when OBJECT_STORE_URI_ENV names
# a gs:// bucket.
MINIO_ENDPOINT_ENV = "CI_MINIO_ENDPOINT"
MINIO_BUCKET = os.environ.get("CI_MINIO_BUCKET", "ci-tests")
MINIO_ENDPOINT = os.environ.get(
    MINIO_ENDPOINT_ENV, "http://minio.minio.svc.cluster.local:9000"
)
MINIO_REGION = os.environ.get("CI_MINIO_REGION", "us-east-1")
# rclone S3 provider name for checkpoint sync against the s3:// shape.
MINIO_PROVIDER = os.environ.get("CI_MINIO_PROVIDER", "Minio")
KAFKA_BOOTSTRAP = os.environ.get(
    "KAFKA_BOOTSTRAP_SERVERS", "ci-kafka-bootstrap.kafka:9092"
)
LOCAL_FIXTURE_ROOT = pathlib.Path("/tmp/feldera_fixtures")
# The CI bucket deletes objects 7 days after creation; rebuild fixtures well before.
FIXTURE_MAX_AGE_S = 5 * 24 * 3600
DELTA_SPARK_SPEC = "delta-spark>=4.2,<5"
# File under a cache root that names its current build; written last.
BUILD_POINTER = "CURRENT"


def read_build_pointer(fs, root: str) -> str | None:
    """Name of the build ``<root>/BUILD_POINTER`` names, or None when the
    pointer is missing, damaged, or older than ``FIXTURE_MAX_AGE_S``.

    :param fs: pyarrow filesystem holding ``root``.
    """
    try:
        with fs.open_input_file(f"{root}/{BUILD_POINTER}") as handle:
            pointer = json.loads(handle.readall())
        build = pointer["build"]
        age_s = time.time() - pointer["created_s"]
    except FileNotFoundError:
        return None
    except (json.JSONDecodeError, KeyError, TypeError):
        # E.g. an old pointer format: rebuild instead of failing every test.
        logging.warning("damaged fixture pointer at %s; rebuilding", root)
        return None
    return build if age_s <= FIXTURE_MAX_AGE_S else None


def write_build_pointer(fs, root: str, build: str) -> None:
    """Point readers of ``root`` at ``build``. Call only once the build is
    complete: a reader trusts every build the pointer names."""
    pointer = {"build": build, "created_s": time.time()}
    with fs.open_output_stream(f"{root}/{BUILD_POINTER}") as out:
        out.write(json.dumps(pointer).encode())


def fixture_suite_dir() -> str:
    """Bucket subdirectory holding one test suite's cached fixtures.

    CI runs `python` and `python-multihost` concurrently against one MinIO
    bucket. A fixture build is not byte-reproducible (fresh `col-<uuid>`
    physical names, fresh Parquet file names), so two suites building at one
    path overwrite each other's identically-named `_delta_log/*.json` and the
    surviving log describes columns its data files do not have. In CI that
    gives `suite-m` for `python-multihost` and `suite` for `python`.
    """
    tag = suite_tag()
    return f"suite-{tag}" if tag else "suite"


def env_truthy(name: str) -> bool:
    """Return True when an environment variable is set to a truthy value."""
    value = os.environ.get(name)
    return value is not None and value.lower() not in {"", "0", "false", "no"}


def required_env(name: str) -> str:
    """Return a required environment variable or raise a descriptive error."""
    value = os.environ.get(name)
    if value:
        return value
    raise RuntimeError(f"required environment variable '{name}' is not set")


def runs_in_ci() -> bool:
    """Return True when the test suite is running under CI."""
    return env_truthy("CI")


def runs_on_gen2() -> bool:
    """Return True when ``FELDERA_RUNTIME_VERSION`` pins the test pipelines to the
    Gen-2 engine, which runs Rust UDFs written against the ``feldera-udf`` SDK."""
    return os.environ.get("FELDERA_RUNTIME_VERSION") == "gen2"


@dataclass(frozen=True)
class ObjectStore:
    """Object store the tests keep Delta and Iceberg tables in, and how the
    pipeline pod and this test process authenticate to it.

    Two stores are named through the environment: ``OBJECT_STORE_URI_ENV``
    holds per-run test data (:meth:`from_env`) and ``INPUTS_STORE_URI_ENV``
    holds long-lived datasets that tests only read (:func:`inputs_store`).
    The URI scheme selects the shape:

    * ``gs://<bucket>``: Google Cloud Storage reached with the Kubernetes
      service account's Workload Identity on both sides. No credentials exist
      in the environment or in any connector config.
    * ``s3://<bucket>``: an S3-compatible store addressed by the ``MINIO_*``
      settings above, whose static keys do end up in connector configs.
    """

    scheme: str
    bucket: str
    # S3 only; None for GCS.
    endpoint: str | None = None
    region: str = "us-east-1"
    access_key: str | None = None
    secret_key: str | None = None

    @classmethod
    def from_env(cls) -> "ObjectStore":
        """The per-run test-data store: the URI in ``OBJECT_STORE_URI_ENV``,
        or ``s3://`` plus ``MINIO_BUCKET`` when that variable is unset."""
        return cls.from_uri(
            os.environ.get(OBJECT_STORE_URI_ENV) or f"s3://{MINIO_BUCKET}"
        )

    @classmethod
    def from_uri(cls, uri: str) -> "ObjectStore":
        """Parse ``<scheme>://<bucket>[/<prefix>]``; a prefix stays part of
        ``bucket`` so every path this store hands out lives under it."""
        parsed = urlparse(uri)
        if parsed.scheme not in {"gs", "s3"} or not parsed.netloc:
            raise ValueError(
                "an object store URI must look like 'gs://my-bucket' or "
                f"'s3://my-bucket/prefix', got {uri!r}"
            )
        bucket = f"{parsed.netloc}{parsed.path}".rstrip("/")
        if parsed.scheme == "gs":
            return cls(scheme="gs", bucket=bucket)

        endpoint = MINIO_ENDPOINT.rstrip("/")
        parsed_endpoint = urlparse(endpoint)
        if (
            parsed_endpoint.scheme not in {"http", "https"}
            or not parsed_endpoint.netloc
        ):
            raise ValueError(
                f"{MINIO_ENDPOINT_ENV} must be a full URL, e.g. "
                f"'http://minio.minio.svc.cluster.local:9000', got {endpoint!r}"
            )
        return cls(
            scheme="s3",
            bucket=bucket,
            endpoint=endpoint,
            region=MINIO_REGION,
            access_key=required_env("CI_K8S_MINIO_ACCESS_KEY_ID"),
            secret_key=required_env("CI_K8S_MINIO_SECRET_ACCESS_KEY"),
        )

    def uri(self, path: str) -> str:
        return f"{self.scheme}://{self.bucket}/{path}"

    def delta_storage_options(self) -> dict[str, str]:
        """``object_store`` options shared by the Delta connector config and the
        ``deltalake`` package. Empty for GCS: both sides use Workload Identity."""
        if self.scheme == "gs":
            return {}
        assert self.endpoint and self.access_key and self.secret_key
        return {
            "aws_access_key_id": self.access_key,
            "aws_secret_access_key": self.secret_key,
            "aws_region": self.region,
            "aws_endpoint": self.endpoint,
            "aws_allow_http": str(urlparse(self.endpoint).scheme == "http").lower(),
        }

    def iceberg_fileio_config(self) -> dict[str, str]:
        """``pyiceberg`` FileIO properties, also passed to the Iceberg connector.
        Empty for GCS for the same reason as :meth:`delta_storage_options`."""
        if self.scheme == "gs":
            return {}
        assert self.endpoint and self.access_key and self.secret_key
        return {
            "s3.endpoint": self.endpoint,
            "s3.access-key-id": self.access_key,
            "s3.secret-access-key": self.secret_key,
            "s3.region": self.region,
            "s3.path-style-access": "true",
        }

    def sync_bucket(self, bucket_path: str) -> str:
        """``bucket`` value of a checkpoint-sync config for ``<bucket>/<prefix>``.

        Checkpoint sync selects rclone's backend by the scheme: ``gs://`` is
        Google Cloud Storage over its own API, anything else is S3.
        """
        return f"gs://{bucket_path}" if self.scheme == "gs" else bucket_path

    def checkpoint_sync_connection(
        self,
        bucket_path: str,
        *,
        auth_err: bool = False,
        endpoint: str | None = None,
    ) -> dict:
        """Connection half of a pipeline's checkpoint-sync ``sync`` config.

        ``auth_err`` breaks authentication on purpose: anonymous requests for
        GCS (denied on a private bucket), a corrupted secret key for S3.
        """
        sync: dict = {"bucket": self.sync_bucket(bucket_path)}
        if self.scheme == "gs":
            if endpoint is not None:
                sync["endpoint"] = endpoint
            if auth_err:
                # rclone honors `anonymous` ahead of `env_auth`.
                sync["flags"] = ["--gcs-anonymous"]
            return sync
        assert self.endpoint and self.access_key and self.secret_key
        sync.update(
            {
                "access_key": self.access_key,
                "secret_key": self.secret_key + ("extra" if auth_err else ""),
                "provider": MINIO_PROVIDER,
                "endpoint": endpoint or self.endpoint,
                "region": self.region,
            }
        )
        return sync

    @property
    def auth_error_pattern(self) -> str:
        """Regex matching the error a pipeline reports for ``auth_err`` syncs."""
        if self.scheme == "gs":
            # Anchored: bare digits would also match UUIDs, ports and sizes.
            return r"Anonymous caller|Forbidden|\bError 40[13]\b"
        return "SignatureDoesNotMatch|Forbidden"

    def pyarrow_fs(self):
        """pyarrow filesystem for this store; paths are ``<bucket>/<key>``.

        Imported lazily to keep test collection cheap on hosts that never
        touch object storage.
        """
        import pyarrow.fs as pafs

        if self.scheme == "gs":
            from datetime import timedelta

            # Credentials come from the GKE metadata server (Workload Identity).
            # Without one the client retries indefinitely; bounding it lets
            # callers fall back instead of hanging the run.
            return pafs.GcsFileSystem(retry_time_limit=timedelta(seconds=30))
        assert self.endpoint
        parsed_endpoint = urlparse(self.endpoint)
        return pafs.S3FileSystem(
            access_key=self.access_key,
            secret_key=self.secret_key,
            region=self.region,
            scheme=parsed_endpoint.scheme,
            endpoint_override=parsed_endpoint.netloc,
        )


def inputs_store() -> ObjectStore | None:
    """Store holding long-lived datasets the tests only read, or None where the
    CI environment has none (the fresh-install CI runs a per-run MinIO only)."""
    uri = os.environ.get(INPUTS_STORE_URI_ENV)
    return ObjectStore.from_uri(uri) if uri else None


@dataclass
class DeltaTestLocation:
    """Describe where the Delta sink writes test data and how to read it back."""

    uri: str
    connector_config: dict[str, object]
    root_path: str
    local_dir: pathlib.Path | None = None
    # True when ``stable_subpath`` was used at construction time. ``cleanup()``
    # honors this by leaving the directory in place so the next run reuses the
    # cached fixture instead of paying to rebuild it.
    stable: bool = False
    # The remote store behind ``uri``; None for a local directory.
    store: ObjectStore | None = None

    # Local fixtures only. Written last by ``_place_tree``: a builder killed
    # mid-copy leaves a tree that already satisfies ``delta_log_exists``.
    READY_MARKER = "_fixture_ready"

    @classmethod
    def create(
        cls,
        pipeline_name: str,
        *,
        mode: str = "truncate",
        stable_subpath: str | None = None,
    ) -> "DeltaTestLocation":
        """Use the local filesystem for local runs and :class:`ObjectStore` in CI.

        :param mode: Value of the connector's ``mode`` field. Output
            connectors use ``"truncate"`` (the default); input connectors
            should pass ``"snapshot"``.
        :param stable_subpath: When set, locates the table under a fixed path
            (``_fixtures/<suite>/<stable_subpath>``) that is *not* namespaced
            by the pipeline name or commit SHA, so every test needing that
            fixture shares one build of it. When unset, a fresh random subpath
            under ``pipeline_name`` is used (the original behavior). Use a
            stable path only for fixtures whose contents are deterministic
            across runs.

            The cache spans runs, also in CI, where the bucket deletes objects
            7 days after creation. :func:`ensure_delta_spark_fixture` rebuilds
            before that and moves the location to the build it returns; a
            caller that skips it gets no such protection.
        """

        if runs_in_ci():
            store = ObjectStore.from_env()
            if stable_subpath is not None:
                prefix = f"_fixtures/{fixture_suite_dir()}/{stable_subpath}"
            else:
                prefix = f"{pipeline_name}/{uuid.uuid4().hex}"
            return cls(
                uri=store.uri(prefix),
                connector_config={
                    "uri": store.uri(prefix),
                    "mode": mode,
                    **store.delta_storage_options(),
                },
                root_path=f"{store.bucket}/{prefix}",
                stable=stable_subpath is not None,
                store=store,
            )

        if stable_subpath is not None:
            # No suite split: one suite per developer machine.
            local_dir = LOCAL_FIXTURE_ROOT / stable_subpath
            local_dir.mkdir(parents=True, exist_ok=True)
        else:
            local_dir = pathlib.Path(
                tempfile.mkdtemp(prefix=f"{pipeline_name}_delta_", dir="/tmp")
            )
        return cls(
            uri=f"file://{local_dir}",
            connector_config={
                "uri": f"file://{local_dir}",
                "mode": mode,
            },
            root_path=str(local_dir),
            local_dir=local_dir,
            stable=stable_subpath is not None,
        )

    @classmethod
    def dataset(
        cls, relative_path: str, *, mode: str = "snapshot"
    ) -> "DeltaTestLocation":
        """A read-only Delta dataset, addressed relative to the inputs store.

        In CI the dataset lives in the store named by ``INPUTS_STORE_URI_ENV``;
        a run without that store cannot serve it, so callers should skip on
        the ``RuntimeError``. Locally, datasets are read from
        ``LOCAL_FIXTURE_ROOT/datasets/<relative_path>``.
        """
        if runs_in_ci():
            store = inputs_store()
            if store is None:
                raise RuntimeError(
                    f"{INPUTS_STORE_URI_ENV} is not set: this environment has "
                    f"no read-only datasets (wanted {relative_path!r})"
                )
            return cls(
                uri=store.uri(relative_path),
                connector_config={
                    "uri": store.uri(relative_path),
                    "mode": mode,
                    **store.delta_storage_options(),
                },
                root_path=f"{store.bucket}/{relative_path}",
                stable=True,
                store=store,
            )

        local_dir = LOCAL_FIXTURE_ROOT / "datasets" / relative_path
        return cls(
            uri=f"file://{local_dir}",
            connector_config={"uri": f"file://{local_dir}", "mode": mode},
            root_path=str(local_dir),
            local_dir=local_dir,
            stable=True,
        )

    def delta_storage_options(self) -> dict[str, str]:
        """Return `deltalake` storage_options derived from the connector config."""
        return {
            k: str(v)
            for k, v in self.connector_config.items()
            if k not in ("uri", "mode")
        }

    def writer_storage_options(self) -> dict[str, str] | None:
        """`storage_options` for `deltalake.write_deltalake`, or None for local.

        S3 writes need the unsafe-rename opt-in: deltalake's default lock
        provider is DynamoDB, which the test environment does not run.
        """
        opts = self.delta_storage_options()
        if not opts:
            return None
        if self.uri.startswith("s3://"):
            opts.setdefault("aws_s3_allow_unsafe_rename", "true")
        return opts

    def _filesystem(self):
        """pyarrow filesystem of the remote store behind this location."""
        assert self.store is not None, "no remote store behind a local location"
        return self.store.pyarrow_fs()

    def log_json_paths(self) -> list[str]:
        """List Delta transaction log JSON files in version order."""
        if self.local_dir is not None:
            return [
                str(path)
                for path in sorted((self.local_dir / "_delta_log").glob("*.json"))
            ]

        import pyarrow.fs as pafs

        fs = self._filesystem()
        infos = fs.get_file_info(
            pafs.FileSelector(f"{self.root_path}/_delta_log", recursive=False)
        )
        return sorted(
            info.path
            for info in infos
            if info.type == pafs.FileType.File and info.path.endswith(".json")
        )

    def _read_text(self, path: str) -> str:
        """Read a text file from the configured backend."""
        if self.local_dir is not None:
            return pathlib.Path(path).read_text(encoding="utf-8")

        with self._filesystem().open_input_file(path) as handle:
            return handle.readall().decode("utf-8")

    def _read_parquet(self, relative_path: str):
        """Read a Delta data file (relative to ``root_path``) as a pyarrow.Table."""
        import pyarrow.parquet as pq

        if self.local_dir is not None:
            return pq.read_table(self.local_dir / relative_path)

        return pq.read_table(
            f"{self.root_path}/{relative_path}", filesystem=self._filesystem()
        )

    def read_rows(self) -> list[dict]:
        """Read the active rows of the Delta table by replaying its log.

        Walks ``_delta_log/*.json``, follows ``add``/``remove`` actions to
        derive the current set of parquet files, reads them with pyarrow
        and drops Feldera-internal ``__feldera_*`` columns. Works against
        both local-filesystem and S3-backed (MinIO) tables; avoids the
        ``deltalake`` Python package, whose wheel aborts on aarch64 hosts.
        """
        import pyarrow as pa

        active: dict[str, None] = {}
        for log_path in self.log_json_paths():
            for line in self._read_text(log_path).splitlines():
                action = json.loads(line)
                if (add := action.get("add")) is not None:
                    active[add["path"]] = None
                if (remove := action.get("remove")) is not None:
                    active.pop(remove["path"], None)

        if not active:
            return []

        tables = [self._read_parquet(rel) for rel in sorted(active)]
        return [
            {
                key: value
                for key, value in row.items()
                if not key.startswith("__feldera_")
            }
            for row in pa.concat_tables(tables).to_pylist()
        ]

    def live_row_count(self) -> int:
        """Rows a reader sees, counting deletion vectors.

        Replays ``_delta_log/*.json`` to find the current ``add`` per path, then
        sums each file's ``numRecords`` less the cardinality of its deletion
        vector. That is the arithmetic the Delta protocol defines for a live row
        count, and it is what :meth:`row_count` gets wrong on a table written by
        the merge-mode output connector, which supersedes rows with vectors
        rather than by rewriting files.

        Reads the log rather than the data because no Python Delta reader
        available here applies deletion vectors: the pinned ``deltalake`` wheel
        refuses a table that advertises the ``deletionVectors`` reader feature
        outright. Row-level cross-engine checks live in the Rust tests, which
        drive Delta Spark.
        """
        # Keyed by path: within one commit the connector emits the `remove` and
        # then the `add` for a file whose vector changed, so last write wins and
        # leaves the current `add`.
        active: dict[str, dict] = {}
        for log_path in self.log_json_paths():
            for line in self._read_text(log_path).splitlines():
                action = json.loads(line)
                if (add := action.get("add")) is not None:
                    active[add["path"]] = add
                elif (remove := action.get("remove")) is not None:
                    active.pop(remove["path"], None)

        total = 0
        for add in active.values():
            stats = add.get("stats")
            if stats is None:
                raise AssertionError(
                    f"data file {add['path']!r} has no statistics, so its rows "
                    "cannot be counted from the log"
                )
            rows = json.loads(stats)["numRecords"]
            vector = add.get("deletionVector")
            total += rows - (vector["cardinality"] if vector else 0)
        return total

    def row_count(self, missing_ok: bool = False) -> int:
        """Return the row count of the current Delta snapshot.

        Uses the per-file `numRecords` stats recorded in the delta log, so
        we never need to scan parquet (and never need pyarrow). The
        `deltalake` import is deferred to keep module-level test collection
        cheap on hosts that don't read delta tables.

        :param missing_ok: When True, return ``-1`` if the table does not
            exist instead of raising. Useful when probing a cache.
        """
        from deltalake import DeltaTable
        from deltalake.exceptions import TableNotFoundError

        try:
            dt = DeltaTable(self.uri, storage_options=self.delta_storage_options())
        except TableNotFoundError:
            if missing_ok:
                return -1
            raise
        return dt.count()

    def delta_log_exists(self) -> bool:
        """Return True when a Delta log is present at this location.

        Used to decide whether a cached fixture (see ``stable_subpath``) can
        be reused instead of rebuilt.
        """
        try:
            return len(self.log_json_paths()) > 0
        except FileNotFoundError:
            return False

    def _subdir(self, rel: str) -> "DeltaTestLocation":
        """This location moved down to its subdirectory ``rel``."""
        uri = f"{self.uri}/{rel}"
        return dataclasses.replace(
            self,
            uri=uri,
            connector_config={**self.connector_config, "uri": uri},
            root_path=f"{self.root_path}/{rel}",
            local_dir=None if self.local_dir is None else self.local_dir / rel,
        )

    def _retarget(self, other: "DeltaTestLocation") -> None:
        """Point this location at ``other``'s table, in place for callers."""
        self.uri = other.uri
        self.connector_config = other.connector_config
        self.root_path = other.root_path
        self.local_dir = other.local_dir

    def fixture_is_complete(self) -> bool:
        """Return True when a fully placed local fixture tree is present here.

        A half-placed tree lacks the ``READY_MARKER`` and so reads as absent.
        """
        assert self.local_dir is not None, "remote fixtures use _current_build"
        return (self.local_dir / self.READY_MARKER).is_file()

    def _place_tree(self, staging: pathlib.Path) -> None:
        """Replace the local fixture tree with the one built in ``staging``.

        The ``READY_MARKER`` is written last, so a reader that finds it knows
        the whole tree landed.
        """
        assert self.local_dir is not None, "remote fixtures use _place_build"
        if self.local_dir.exists():
            shutil.rmtree(self.local_dir)
        # `dirs_exist_ok`: an unlocked `create()` elsewhere may have
        # recreated the directory between the rmtree and here.
        shutil.copytree(staging, self.local_dir, dirs_exist_ok=True)
        (self.local_dir / self.READY_MARKER).write_text("", encoding="utf-8")

    def _current_build(self) -> str | None:
        """Name of the remote build ``BUILD_POINTER`` names, or None when the
        pointer is missing, damaged, or older than ``FIXTURE_MAX_AGE_S``."""
        return read_build_pointer(self._filesystem(), self.root_path)

    def _place_build(self, staging: pathlib.Path) -> str:
        """Upload ``staging`` as a new remote build and point readers at it.

        Each build gets its own directory and is never modified, so a run still
        reading an older build is unaffected. The pointer is written last, so
        it only ever names a complete build. Returns the build's name.
        """
        fs = self._filesystem()
        build = uuid.uuid4().hex
        for path in staging.rglob("*"):
            if path.is_file():
                rel = path.relative_to(staging).as_posix()
                with fs.open_output_stream(f"{self.root_path}/{build}/{rel}") as out:
                    out.write(path.read_bytes())
        write_build_pointer(fs, self.root_path, build)
        return build

    def fetch_tree(self, dest: pathlib.Path) -> pathlib.Path:
        """Copy this location's Delta table to a local directory and return it.

        The inverse of placing a fixture, for a tool that speaks only the
        local filesystem. Spark reading S3 would need an S3A stack on top of the
        Delta JARs, and the bytes are the same either way.
        """
        dest.mkdir(parents=True, exist_ok=True)
        if self.local_dir is not None:
            shutil.copytree(self.local_dir, dest, dirs_exist_ok=True)
            return dest

        import pyarrow.fs as pafs

        fs = self._filesystem()
        infos = fs.get_file_info(pafs.FileSelector(self.root_path, recursive=True))
        for info in infos:
            if info.type != pafs.FileType.File:
                continue
            target = dest / pathlib.PurePosixPath(info.path).relative_to(self.root_path)
            target.parent.mkdir(parents=True, exist_ok=True)
            with fs.open_input_file(info.path) as handle:
                target.write_bytes(handle.readall())
        return dest

    def cleanup(self) -> None:
        """Remove the local temp directory, if any.

        No-op when ``stable_subpath`` was used at construction time:
        the whole point of a stable path is to cache contents across
        runs, so deleting it would defeat the cache. Also a no-op on
        the CI/MinIO path: there is no local directory to remove, so any
        objects this run wrote to the bucket are simply left in place.
        The shared MinIO bucket is long-lived and these tests never delete
        from it, so those objects accumulate; non-stable runs each use a
        unique uuid prefix so they never collide, and the leftover volume
        for this internal CI bucket is accepted rather than swept here.
        """
        if self.local_dir is not None and not self.stable:
            shutil.rmtree(self.local_dir, ignore_errors=True)
            self.local_dir = None


@dataclass
class IcebergTestLocation:
    """Where an Iceberg test table lives and how to read/write it.

    A test writes rows with ``pyiceberg`` (the ``iceberg-rust`` connector
    cannot write yet) and then points the connector at the table via
    ``metadata_location`` — the catalog-free access path. Both sides reach
    the same storage:

    * Local runs put the warehouse under ``/tmp`` and use bare filesystem
      paths (no ``file://`` scheme), matching the Rust FS harness and the
      fork's local ``FileIO`` resolver.
    * CI runs put the warehouse in the in-cluster MinIO bucket over S3, so
      the pipeline pod and the test runner reach the table through the same
      object store, exactly like :class:`DeltaTestLocation`.

    The ``pyiceberg`` SQL catalog metadata (a SQLite file) always lives on
    local disk; it is used only by the writer (the test runner), never by
    the connector.
    """

    warehouse: str
    table_location: str
    catalog_db: str
    namespace: str
    table_name: str
    fileio_config: dict[str, str]
    # Local directory removed on teardown. In local runs it is the whole
    # warehouse (data + SQLite catalog); in CI it is only the catalog dir (the
    # warehouse lives in S3/MinIO). `None` leaves nothing to remove.
    cleanup_dir: pathlib.Path | None = None

    NAMESPACE = "iceberg_test"
    TABLE = "test_table"

    @classmethod
    def create(cls, pipeline_name: str) -> "IcebergTestLocation":
        """Local filesystem for local runs, :class:`ObjectStore` in CI."""
        if runs_in_ci():
            store = ObjectStore.from_env()
            prefix = f"{pipeline_name}/{uuid.uuid4().hex}"
            fileio_config = store.iceberg_fileio_config()
            # The SQLite catalog is only touched by the writer, so it stays
            # on local disk even when the warehouse is remote.
            catalog_dir = pathlib.Path(
                tempfile.mkdtemp(prefix=f"{pipeline_name}_iceberg_cat_", dir="/tmp")
            )
            return cls(
                warehouse=store.uri(prefix),
                table_location=store.uri(f"{prefix}/{cls.TABLE}"),
                catalog_db=str(catalog_dir / "catalog.db"),
                namespace=cls.NAMESPACE,
                table_name=cls.TABLE,
                fileio_config=fileio_config,
                cleanup_dir=catalog_dir,
            )

        local_dir = pathlib.Path(
            tempfile.mkdtemp(prefix=f"{pipeline_name}_iceberg_", dir="/tmp")
        )
        # Bare (scheme-less) table path: the Rust FS harness reads tables
        # written this way, and the connector's local resolver expects it.
        return cls(
            warehouse=f"file://{local_dir}",
            table_location=f"{local_dir}/{cls.TABLE}",
            catalog_db=str(local_dir / "catalog.db"),
            namespace=cls.NAMESPACE,
            table_name=cls.TABLE,
            fileio_config={},
            cleanup_dir=local_dir,
        )

    @property
    def qualified_name(self) -> str:
        return f"{self.namespace}.{self.table_name}"

    def _catalog(self):
        """Build the ``pyiceberg`` SQL catalog. Deferred import keeps module
        collection cheap on hosts that never touch Iceberg."""
        from pyiceberg.catalog.sql import SqlCatalog

        return SqlCatalog(
            "test",
            **{
                "uri": f"sqlite:///{self.catalog_db}",
                "warehouse": self.warehouse,
                **self.fileio_config,
            },
        )

    def create_table(self, schema, partition_spec=None):
        """Create (replacing any prior) the test table and return it."""
        catalog = self._catalog()
        try:
            catalog.create_namespace(self.namespace)
        except Exception:
            pass  # Already exists.
        try:
            catalog.drop_table(self.qualified_name)
        except Exception:
            pass  # Nothing to drop.

        from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC

        return catalog.create_table(
            self.qualified_name,
            schema,
            location=self.table_location,
            partition_spec=partition_spec or UNPARTITIONED_PARTITION_SPEC,
        )

    def append(self, arrow_table) -> None:
        """Append one Arrow batch as a new Iceberg snapshot."""
        table = self._catalog().load_table(self.qualified_name)
        table.append(arrow_table)

    def metadata_location(self) -> str:
        """Return the current table metadata file location.

        This is the value handed to the connector's ``metadata_location``
        option, so a reload picks up the latest snapshot after appends.
        """
        return self._catalog().load_table(self.qualified_name).metadata_location

    def connector_config(self, **extra) -> dict[str, object]:
        """Transport config pointing the connector at this table.

        Merges ``metadata_location`` and any storage (``s3.*``) options with
        caller-supplied ``extra`` fields (e.g. ``mode``, ``timestamp_column``).
        """
        config: dict[str, object] = {"metadata_location": self.metadata_location()}
        config.update(self.fileio_config)
        config.update(extra)
        return config

    def row_count(self) -> int:
        table = self._catalog().load_table(self.qualified_name)
        return table.scan().to_arrow().num_rows

    def remove_if_local(self) -> None:
        """Remove the local temp directory, if any.

        A no-op on the S3 data itself (as with :class:`DeltaTestLocation`):
        objects this run wrote to the shared MinIO bucket use a unique
        prefix and are left in place. In CI only the local SQLite catalog dir
        is removed; in local runs the whole warehouse dir is removed.
        """
        if self.cleanup_dir is not None:
            shutil.rmtree(self.cleanup_dir, ignore_errors=True)
            self.cleanup_dir = None


@contextlib.contextmanager
def _fixture_build_lock(key: str) -> Iterator[None]:
    """Serialize the check-then-build of the fixture at ``key`` across processes.

    Only xdist workers on this host share the lock. Builders on other hosts
    are safe without it: each remote build gets its own directory. The kernel
    drops the lock if a builder dies.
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


# Maven Central can refuse CI with a 4xx, which Spark reports as "not found":
# resolve from Google's mirror of Central first, then from Central.
SPARK_ENV = {
    "DEFAULT_ARTIFACT_REPOSITORY": "https://maven-central.storage-download.googleapis.com/maven2/",
    "PYSPARK_SUBMIT_ARGS": "--repositories https://repo1.maven.org/maven2/ pyspark-shell",
}


def _run_spark_subprocess(
    command: Sequence[str], *, capture_output: bool, timeout_s: float
) -> subprocess.CompletedProcess:
    """Run ``command`` in its own process group; the whole group dies with it.

    ``uv run`` starts ``python`` which starts the JVM. A plain
    ``subprocess.run(timeout=...)`` SIGKILLs only ``uv``, which cannot forward
    the signal, so a hung Spark would survive and overlap the retry.

    :raises subprocess.CalledProcessError: On a non-zero exit, like ``check=True``.
    :raises subprocess.TimeoutExpired: After ``timeout_s`` seconds.
    """
    pipe = subprocess.PIPE if capture_output else None
    proc = subprocess.Popen(
        command,
        stdout=pipe,
        stderr=pipe,
        text=True,
        start_new_session=True,
        env={**os.environ, **SPARK_ENV},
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
        raise subprocess.CalledProcessError(proc.returncode, command, stdout, stderr)
    return subprocess.CompletedProcess(command, 0, stdout, stderr)


# ``delta_spark_spec`` values whose uv environment this process has prepared.
_PREPARED_DELTA_SPARK_ENVS: set[str] = set()


def _prepare_delta_spark_env(delta_spark_spec: str) -> None:
    """Have uv download and install ``delta_spark_spec``, with no time limit.

    On a slow network the first download of PySpark alone can take longer
    than a Spark run's timeout, and killing it discards the partial download,
    so every retry would start over. uv applies its own network timeouts, and
    no JVM starts here, so this cannot hang the way Ivy resolution can.
    """
    if delta_spark_spec in _PREPARED_DELTA_SPARK_ENVS:
        return
    subprocess.run(
        [
            "uv",
            "run",
            "--no-project",
            "--with",
            delta_spark_spec,
            "python",
            "-c",
            "import delta",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    _PREPARED_DELTA_SPARK_ENVS.add(delta_spark_spec)


def run_delta_spark(
    script: str | os.PathLike[str],
    args: Sequence[object] = (),
    *,
    delta_spark_spec: str = DELTA_SPARK_SPEC,
    max_attempts: int = 3,
    capture_output: bool = True,
    timeout_s: float = 300,
) -> str:
    """Run a standalone Delta Spark script and return its stdout.

    Runs under ``uv run --no-project --with <delta_spark_spec>``, so the PySpark
    and JVM stack is pulled only when a test needs it. Retries because Spark
    resolves delta-spark from Maven Central here, which fails transiently or
    hangs; a run exceeding ``timeout_s`` is killed and retried like a failure.
    ``timeout_s`` does not cover uv's first download of ``delta_spark_spec``.

    :param args: Positional arguments after the script path, each stringified.
    :param capture_output: ``False`` lets output through to the test log.
    """
    if shutil.which("uv") is None:
        raise RuntimeError(
            "`uv` is required on PATH to run a Delta Spark script "
            f"(runs via `uv run --with {delta_spark_spec}`)."
        )

    command = [
        "uv",
        "run",
        "--no-project",
        "--with",
        delta_spark_spec,
        "python",
        str(script),
        *(str(arg) for arg in args),
    ]
    for attempt in range(1, max_attempts + 1):
        try:
            # Every run shares uv's package cache and Spark's Ivy cache, and
            # neither tolerates concurrent writers: uv times out on its lock
            # and Ivy leaves truncated jars. Runs are rare, so serialize them.
            with _fixture_build_lock("delta-spark"):
                _prepare_delta_spark_env(delta_spark_spec)
                completed = _run_spark_subprocess(
                    command, capture_output=capture_output, timeout_s=timeout_s
                )
            return completed.stdout if capture_output else ""
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
            if attempt == max_attempts:
                raise
            # TimeoutExpired carries the partial output as bytes even in text mode.
            stderr = e.stderr
            if isinstance(stderr, bytes):
                stderr = stderr.decode(errors="replace")
            logging.warning(
                "Delta Spark script %s failed (attempt %d/%d); retrying. "
                "Usually a transient Maven/Ivy download failure.\n%s\n%s",
                script,
                attempt,
                max_attempts,
                e,
                stderr,
            )
            time.sleep(5 * attempt)
    raise AssertionError("unreachable")


def ensure_delta_spark_fixture(
    loc: DeltaTestLocation,
    builder_script: str | os.PathLike[str],
    builder_args: Sequence[object] = (),
    *,
    delta_spark_spec: str = DELTA_SPARK_SPEC,
    is_present: Callable[[DeltaTestLocation], bool] | None = None,
    max_attempts: int = 3,
) -> None:
    """Ensure a PySpark-authored Delta fixture exists at ``loc`` (cached).

    Some Delta features (deletion vectors, column-mapping schema evolution)
    can only be written by Delta Spark, not by delta-rs or the ``deltalake``
    wheel. This builds such a fixture once and reuses it:

    * If a usable build is present, do nothing, so every test needing it
      shares one build. Usable means ``is_present`` (default
      :meth:`DeltaTestLocation.delta_log_exists`) agrees and the build is
      complete: locally the ``READY_MARKER`` is there; remotely the
      ``BUILD_POINTER`` names it and is under ``FIXTURE_MAX_AGE_S`` old.
    * Otherwise run ``builder_script`` in an isolated environment
      (``uv run --no-project --with <delta_spark_spec> python <builder_script>
      <staging> *builder_args``), staging into a temp dir so a half-finished
      build can never leak into the upload, then place the tree onto ``loc``'s
      backend. ``--no-project`` keeps the builder hermetic: it depends only on
      ``delta_spark_spec``, never on building the enclosing project.

    The cache path includes a hash of the builder, its arguments and
    ``delta_spark_spec``, so a changed builder never reads a stale build.
    On return ``loc`` points at the build to read.

    The heavy PySpark + JVM stack is pulled only on this rare rebuild path.

    :param builder_script: Path to a standalone script that writes a Delta
        table to the directory given as its first argument.
    :param builder_args: Extra positional arguments passed after the staging
        directory. Each is stringified verbatim with ``str()`` — pass
        primitives; ``None`` would become the literal string ``"None"``.
    :param is_present: Predicate deciding whether the fixture already holds the
        content this caller wants; also re-checked after upload.
    :param max_attempts: How many times to run the builder before giving up.
        Spark resolves the delta-spark dependency tree from Maven Central on
        this path; that download is prone to transient failures (0-byte
        artifacts, half-written Ivy cache files, gateway timeouts) that clear on
        a fresh attempt, so retry rather than fail the test on infra flakiness.
    """
    matches = (
        is_present if is_present is not None else DeltaTestLocation.delta_log_exists
    )
    loc._retarget(
        loc._subdir(_fixture_key(builder_script, builder_args, delta_spark_spec))
    )

    def find_build() -> DeltaTestLocation | None:
        if loc.store is None:
            complete = loc.fixture_is_complete() and matches(loc)
            return loc if complete else None
        build = loc._current_build()
        if build is None:
            return None
        candidate = loc._subdir(build)
        return candidate if matches(candidate) else None

    found = find_build()
    if found is None:
        if shutil.which("uv") is None:
            raise RuntimeError(
                "`uv` is required on PATH to build the PySpark Delta fixture "
                f"(builder runs via `uv run --with {delta_spark_spec}`)."
            )
        with _fixture_build_lock(loc.root_path):
            # Whoever held the lock before us may have built it already.
            found = find_build() or _build_delta_spark_fixture(
                loc,
                builder_script,
                builder_args,
                delta_spark_spec=delta_spark_spec,
                matches=matches,
                max_attempts=max_attempts,
            )
    loc._retarget(found)


def _fixture_key(
    builder_script: str | os.PathLike[str],
    builder_args: Sequence[object],
    delta_spark_spec: str,
) -> str:
    """Cache subdirectory for one builder version, its arguments and Spark."""
    inputs = [
        pathlib.Path(builder_script).read_text(encoding="utf-8"),
        [str(arg) for arg in builder_args],
        delta_spark_spec,
    ]
    return hashlib.sha256(json.dumps(inputs).encode()).hexdigest()[:16]


def _build_delta_spark_fixture(
    loc: DeltaTestLocation,
    builder_script: str | os.PathLike[str],
    builder_args: Sequence[object],
    *,
    delta_spark_spec: str,
    matches: Callable[[DeltaTestLocation], bool],
    max_attempts: int,
) -> DeltaTestLocation:
    """Build the fixture under ``loc`` and return where it landed. Call under
    the build lock."""
    for attempt in range(1, max_attempts + 1):
        # Fresh staging each attempt: a builder that died mid-write must not
        # leak a partial tree into the next attempt or the upload.
        staging = pathlib.Path(tempfile.mkdtemp(prefix="feldera_delta_fixture_"))
        try:
            run_delta_spark(
                builder_script,
                [staging, *builder_args],
                delta_spark_spec=delta_spark_spec,
                max_attempts=1,
                capture_output=False,
            )
            if loc.store is None:
                loc._place_tree(staging)
                built = loc
            else:
                built = loc._subdir(loc._place_build(staging))
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as e:
            if attempt == max_attempts:
                raise
            logging.warning(
                "PySpark Delta fixture build failed (attempt %d/%d); retrying. "
                "Usually a transient Maven/Ivy download failure.\n%s",
                attempt,
                max_attempts,
                e,
            )
            time.sleep(5 * attempt)
        finally:
            shutil.rmtree(staging, ignore_errors=True)

    if not matches(built):
        raise RuntimeError(
            f"Delta fixture at {built.uri} is still absent after the builder "
            "ran and the tree was uploaded."
        )
    return built


def wait_for_condition(
    description: str,
    predicate_func,
    timeout_s: float | None,
    poll_interval_s: float,
) -> None:
    """Poll ``predicate_func`` until it returns truthy or the timeout elapses.

    :param description: Human-readable description used in timeout/errors.
    :param predicate_func: Callable returning ``True`` when condition is met.
    :param timeout_s: Maximum wait time in seconds. ``None`` means wait forever.
    :param poll_interval_s: Poll interval in seconds.

    :raises TimeoutError: If the condition is not met within ``timeout_s``.
    """
    if timeout_s is not None and poll_interval_s > timeout_s:
        raise ValueError(
            f"poll interval ({poll_interval_s}s) cannot be larger than"
            f" timeout ({timeout_s}s)"
        )

    timestamp_start_s = time.monotonic()
    timestamp_deadline_s = (
        timestamp_start_s + timeout_s if timeout_s is not None else float("inf")
    )
    attempt = 0
    while True:
        if time.monotonic() > timestamp_deadline_s:
            raise TimeoutError(
                f"timeout ({timeout_s:.1f}s) waiting for condition '{description}'"
            )
        attempt += 1
        if predicate_func():
            logging.debug(
                f"condition '{description}' met after"
                f" {time.monotonic() - timestamp_start_s:.1f}s"
            )
            return
        time.sleep(poll_interval_s)


def wait_for_records(
    handler: "OutputHandler",
    count: int,
    timeout_s: float | None = 60.0,
    poll_interval_s: float = 0.1,
) -> None:
    """Poll a listener until it has buffered at least ``count`` records.

    A listener receives its records over an HTTP stream that a background
    thread reads, so nothing the pipeline reports implies those records have
    reached this process. A completion token promises only that the chunk was
    handed to the output connector, and pipeline-side idleness says nothing at
    all about the client. Reading the handler does not wait either, so call
    this first.

    :param handler: The :class:`feldera.output_handler.OutputHandler` returned
        by ``Pipeline.listen``.
    :param count: Number of records to wait for. Must be positive; waiting for
        zero records would return without observing anything.
    :param timeout_s: Maximum wait time in seconds. ``None`` means wait forever.
    :param poll_interval_s: Poll interval in seconds.

    :raises TimeoutError: If fewer than ``count`` records arrive in time.
    """
    if count < 1:
        raise ValueError(f"record count must be positive, got {count}")

    wait_for_condition(
        f"{count} record(s) on the '{handler.view_name}' listener",
        lambda: len(handler.to_pandas(clear_buffer=False)) >= count,
        timeout_s,
        poll_interval_s,
    )


def advance_clock_and_wait_for_view(
    pipeline,
    delta_ms: int | None,
    view_name: str,
    time_column: str,
    timeout_s: float = 10.0,
    poll_interval_s: float = 0.05,
) -> dict:
    """Advance the pipeline clock and wait until the materialized view reflects the new tick.

    The HTTP clock advance endpoint updates the pipeline clock state immediately,
    but the materialized view updates asynchronously as DBSP processes the clock tick.
    To avoid race conditions, this helper polls the materialized view until its timestamp
    reflects the clock value returned by the advance API.

    Timestamp normalization:
    The API returns an RFC 3339 string (e.g., '2030-01-01T00:00:00Z' or with a timezone
    offset such as '2030-01-01T05:30:00+05:30'), while the SQL materialized view returns a
    wall-clock TIMESTAMP without timezone. We parse both values into typed `datetime` objects
    and normalize them to second precision (ignoring timezone envelope and microseconds) for a
    comparison.

    :param pipeline: The Feldera pipeline instance.
    :param delta_ms: Milliseconds to advance the clock, 0 for read-only, or None for one resolution tick.
    :param view_name: Name of the materialized view containing the clock value.
    :param time_column: Name of the timestamp column in the view.
    :param timeout_s: Maximum wait timeout in seconds (default 10.0).
    :param poll_interval_s: Interval between poll attempts in seconds (default 0.05).
    :returns: The dictionary response from `pipeline.advance_clock`.
    """
    resp = pipeline.advance_clock(delta_ms)
    expected_dt = datetime.fromisoformat(
        str(resp["now"]).replace("Z", "+00:00")
    ).replace(tzinfo=None, microsecond=0)

    def _parse_timestamp(val) -> datetime:
        if isinstance(val, datetime):
            return val
        s = str(val).strip()
        if " " in s and "T" not in s:
            s = s.replace(" ", "T", 1)
        return datetime.fromisoformat(s.replace("Z", "+00:00"))

    def view_caught_up() -> bool:
        rows = list(pipeline.query(f"SELECT {time_column} FROM {view_name};"))
        if not rows or rows[0].get(time_column) is None:
            return False
        try:
            view_dt = _parse_timestamp(rows[0][time_column]).replace(
                tzinfo=None, microsecond=0
            )
            return view_dt >= expected_dt
        except (ValueError, TypeError):
            return False

    wait_for_condition(
        f"materialized view '{view_name}' reflects advanced NOW() ({resp.get('now')})",
        view_caught_up,
        timeout_s=timeout_s,
        poll_interval_s=poll_interval_s,
    )
    return resp
