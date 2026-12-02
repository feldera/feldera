"""A cached Delta fixture that lost a file its log names must be rebuilt.

In CI a bucket lifecycle rule can delete objects of a cached fixture while its
completion marker stays. Follow and CDC reads then skip the lost files, and
snapshot reads fail with 404. The builder subprocess is stubbed.
"""

from __future__ import annotations

import json
import pathlib
import shutil
import subprocess
import sys
import uuid
from urllib.parse import quote

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2]))

from tests import utils  # noqa: E402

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


@pytest.fixture(name="subpath")
def subpath_fixture(monkeypatch):
    """A local cache path of this test's own, removed afterwards."""
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setattr(utils.shutil, "which", lambda name: f"/usr/bin/{name}")
    subpath = f"lost_files_test_{uuid.uuid4().hex}"
    yield subpath
    shutil.rmtree(utils.LOCAL_FIXTURE_ROOT / subpath, ignore_errors=True)


@pytest.mark.parametrize("lost", ["data", "deletion_vector"])
def test_fixture_missing_a_file_is_rebuilt(monkeypatch, subpath, lost):
    builds: list[int] = []

    def fake_builder_run(cmd, **kwargs):
        builds.append(len(builds))
        _write_fake_delta_tree(pathlib.Path(cmd[-1]), builds[-1])
        return subprocess.CompletedProcess(cmd, 0)

    monkeypatch.setattr(utils, "_run_spark_subprocess", fake_builder_run)

    def ensure() -> utils.DeltaTestLocation:
        loc = utils.DeltaTestLocation.create("p", stable_subpath=subpath)
        utils.ensure_delta_spark_fixture(loc, "stub_builder.py")
        return loc

    loc = ensure()
    ensure()
    assert len(builds) == 1, "precondition: a whole fixture is reused"
    assert loc.missing_files() == set()

    (loc.local_dir / (_data_file(0) if lost == "data" else DV_FILE)).unlink()
    assert loc.missing_files()

    ensure()
    assert len(builds) == 2, "a fixture that lost a file must be rebuilt"
    assert loc.missing_files() == set()


def test_deletion_vector_file_name():
    """The worked example of the Delta protocol's deletion vector section."""
    assert utils._deletion_vector_file(DV_ENCODED) == DV_FILE
