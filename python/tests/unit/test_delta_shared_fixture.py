"""A Spark-built Delta fixture in a bucket that several CI hosts share.

``ensure_delta_spark_fixture`` keeps each remote build in its own directory and
publishes it through a ``CURRENT`` pointer that only one host can create. These
tests use obstore's in-memory store in place of GCS or S3, and stub the Spark
builder. Each "host" is a thread with no shared lock, as two CI runners have.
"""

from __future__ import annotations

import contextlib
import json
import pathlib
import subprocess
import sys
import threading
from urllib.parse import quote

import obstore
import pytest
from obstore.store import MemoryStore

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from tests import utils  # noqa: E402

SUBPATH = "shared_fixture_test"
KEY = f"_fixtures/suite/{SUBPATH}"
# Delta protocol example: a deletion vector file under the random prefix "ab".
DV_ENCODED = "ab^-aqEH.-t@S}K{vb[*k^"
DV_FILE = "ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin"


def _data_file(seed: object) -> str:
    # A random prefix directory and a character the log must URL-encode, as
    # Spark writes under column mapping.
    return f"Pt/part-00000-{seed} x.parquet"


def _write_fake_delta_tree(staging: pathlib.Path, seed: object) -> None:
    """A minimal Delta tree: one data file with a deletion vector."""
    for rel in (_data_file(seed), DV_FILE):
        (staging / rel).parent.mkdir(parents=True, exist_ok=True)
        (staging / rel).write_text(str(seed), encoding="utf-8")
    add = {
        "path": quote(_data_file(seed)),
        "deletionVector": {"storageType": "u", "pathOrInlineDv": DV_ENCODED},
    }
    (staging / "_delta_log").mkdir()
    (staging / "_delta_log" / "00000000000000000000.json").write_text(
        json.dumps({"add": add}), encoding="utf-8"
    )


@pytest.fixture(name="store")
def store_fixture(monkeypatch):
    """One in-memory bucket behind every remote location of the test."""
    store = MemoryStore()
    monkeypatch.setenv("CI", "1")
    monkeypatch.setenv("CI_OBJECT_STORE_URI", "gs://test-bucket")
    monkeypatch.setenv("FELDERA_TEST_TAG_SUFFIX", "")
    monkeypatch.setattr(utils.ObjectStore, "obstore", lambda self: store)
    monkeypatch.setattr(utils.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(utils.time, "sleep", lambda _: None)
    return store


def _install_builder(monkeypatch, on_build=None) -> list[str]:
    """Stub the Spark run; return the list each build appends its seed to."""
    builds: list[str] = []
    lock = threading.Lock()

    def fake_builder_run(cmd, **kwargs):
        with lock:
            seed = f"{threading.get_ident()}-{len(builds)}"
            builds.append(seed)
        if on_build is not None:
            on_build()
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), seed)
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(utils, "_run_spark_subprocess", fake_builder_run)
    return builds


def _ensure() -> utils.DeltaTestLocation:
    loc = utils.DeltaTestLocation.create("p", mode="snapshot", stable_subpath=SUBPATH)
    utils.ensure_delta_spark_fixture(loc, "stub_builder.py")
    return loc


def _current(store) -> str:
    return bytes(obstore.get(store, f"{KEY}/CURRENT").bytes()).decode()


def _build_ids(store) -> set[str]:
    prefix = f"{KEY}/builds/"
    return {
        meta["path"][len(prefix) :].split("/")[0]
        for batch in obstore.list(store, f"{KEY}/builds")
        for meta in batch
    }


def _build_uri(build_id: str) -> str:
    return f"gs://test-bucket/{KEY}/builds/{build_id}"


def test_racing_hosts_publish_one_build(monkeypatch, store):
    """Hosts that build at once all upload, but only one build is published
    and every host reads that one."""
    hosts = 2
    barrier = threading.Barrier(hosts)
    # Separate hosts share no flock.
    monkeypatch.setattr(
        utils, "_fixture_build_lock", lambda key: contextlib.nullcontext()
    )
    builds = _install_builder(monkeypatch, on_build=lambda: barrier.wait(timeout=30))

    locs: list[utils.DeltaTestLocation] = []
    errors: list[BaseException] = []

    def host():
        try:
            locs.append(_ensure())
        except BaseException as e:  # noqa: BLE001 - reported below
            errors.append(e)

    threads = [threading.Thread(target=host) for _ in range(hosts)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert not errors, errors
    assert len(builds) == hosts, "precondition: every host built"
    winner = _current(store)
    assert [loc.uri for loc in locs] == [_build_uri(winner)] * hosts, (
        "every host must read the one published build"
    )
    assert locs[0].connector_config["uri"] == _build_uri(winner)
    assert _build_ids(store) == {winner}, "the losing hosts must delete their builds"


def test_whole_build_is_reused(monkeypatch, store):
    builds = _install_builder(monkeypatch)
    first = _ensure()
    second = _ensure()

    assert len(builds) == 1, "a whole published build must be reused"
    assert second.uri == first.uri == _build_uri(_current(store))


@pytest.mark.parametrize("lost", ["data", "deletion_vector"])
def test_build_missing_a_file_is_replaced(monkeypatch, store, lost):
    """A build that lost a file its log names (for example to a bucket
    lifecycle rule) must be rebuilt, not read with rows missing."""
    builds = _install_builder(monkeypatch)
    old = _ensure()
    old_id = _current(store)
    rel = _data_file(builds[0]) if lost == "data" else DV_FILE
    obstore.delete(store, f"{KEY}/builds/{old_id}/{rel}")

    new = _ensure()

    assert len(builds) == 2, "the damaged build must be replaced"
    new_id = _current(store)
    assert new_id != old_id
    assert new.uri == _build_uri(new_id) != old.uri
    assert old_id in _build_ids(store), (
        "the replaced build must stay: an earlier run may still be reading it"
    )


def test_replacement_lost_to_another_host(monkeypatch, store):
    """Two hosts find the build damaged and both rebuild; the one that swaps
    ``CURRENT`` second must use the first one's build, not overwrite it."""
    builds = _install_builder(monkeypatch)
    _ensure()
    damaged = _current(store)
    obstore.delete(store, f"{KEY}/builds/{damaged}/{_data_file(builds[0])}")

    shared = utils._SharedFixture(store, KEY)
    other = "otherhost"

    def other_host_publishes():
        # Runs while this host builds, after it read the damaged pointer.
        staging = pathlib.Path(utils.tempfile.mkdtemp())
        _write_fake_delta_tree(staging, other)
        shared.upload(staging, other)
        utils.shutil.rmtree(staging)
        assert shared.publish(other, shared.read_pointer())

    builds = _install_builder(monkeypatch, on_build=other_host_publishes)
    loc = _ensure()

    assert len(builds) == 1, "precondition: this host built a replacement"
    assert _current(store) == other, "the first swap must not be overwritten"
    assert loc.uri == _build_uri(other)
    assert _build_ids(store) == {damaged, other}, (
        "this host must delete the build it could not publish"
    )
