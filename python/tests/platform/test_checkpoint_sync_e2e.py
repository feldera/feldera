"""End-to-end tests of checkpoint sync: push, garbage collection, restore,
standby and failures.

Every test is a scenario on real pipelines. The harness in
``checkpoint_sync_harness.py`` checks each step: the state of the pipeline
against a model of its input, and the contents of the bucket against the
invariants of the sync protocol. A test therefore asserts little itself; it
states the steps and what is special about the scenario.

Faults are injected in two ways, neither of which needs anything but the
pipeline's configuration and access to the object store:

* through `SyncConfig.flags`, with rclone flags that make one kind of
  operation fail (see ``FLAGS_ONE_DELETE`` and ``FLAGS_NO_TRANSFER``);
* by editing the bucket between two steps.
"""

from __future__ import annotations

import sys
from collections import namedtuple
from uuid import uuid4

import pytest

from feldera.testutils import enterprise_only, single_host_only
from tests.utils import ObjectStore
from tests.wait import wait_for_wall_clock

from .checkpoint_sync_harness import (
    DEPENDENCIES_DIR,
    FLAGS_NO_TRANSFER,
    FLAGS_ONE_DELETE,
    CATALOG_FILE,
    MULTIHOST,
    NO_AUTOMATIC_CHECKPOINTS,
    OWNER_FILE,
    Checkpoint,
    DownloadLimits,
    HostLimits,
    Scenario,
    covering_checkpoint,
    download_limit_problems,
    golden_bucket,
    hosts_without_download,
    logged_downloads,
    surely_older_at,
)


@pytest.fixture
def scenario(request):
    """The pipelines and bucket paths of the test. After a test that did not
    pass it prints what the harness knows; after every test it cleans up."""
    made = Scenario(request.node.name)
    yield made
    report = getattr(request.node, "report_call", None)
    passed = report is not None and report.passed
    if not passed:
        print(made.diagnostics(), file=sys.stderr)
    # A test that did not pass leaves its pipelines in an unknown state, so
    # no later test gets them.
    for failure in made.cleanup(reuse=passed):
        print(f"cleanup: {failure}", file=sys.stderr)


@enterprise_only
def test_push_gc_restore(scenario):
    """Pushes checkpoints until the remote GC removes one, then restores the
    newest checkpoint and an older one into empty local storage."""
    p = scenario.pipeline()
    # An empty bucket path holds no checkpoint: the pipeline starts from
    # nothing instead of failing.
    p.start(start_from="latest", retention_min_count=2)
    p.load()
    made = []
    for _ in range(3):
        p.round()
        p.checkpoint()
        made.append(p.push())
    c1, c2, c3 = made

    # The scenario must exercise what it claims to: checkpoints that share
    # batch files, and a collected checkpoint with files of its own.
    assert c2.batches & c3.batches, "consecutive checkpoints share no batch file"
    # In a multihost pipeline, each host collects its part of `c1`.
    audit = p.bucket.audit()
    assert not (c1.uuids | {c1.uuid}) & audit.uuids(), (
        "the GC kept the oldest checkpoint"
    )
    own = c1.batches - c2.batches - c3.batches
    assert len(own) >= 2, "the collected checkpoint had no batch files of its own"
    assert not own & audit.batch_files, "the GC left files of the collected checkpoint"
    assert c1.batches & c2.batches <= audit.batch_files, (
        "the GC removed files that a retained checkpoint shares"
    )

    # Restore the newest checkpoint; the restored pipeline keeps pushing.
    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=2)
    p.restored(c3)
    p.checkpoint()
    c4 = p.push()

    if MULTIHOST:
        # Each host has its own checkpoint UUIDs, so a multihost pipeline
        # cannot name one checkpoint to start from.
        return

    # Restore by UUID: first the newest checkpoint, then the older one that
    # the bucket still holds.
    p.wipe()
    p.start(start_from=c4.uuid, strict=True, retention_min_count=2)
    p.restored(c4)
    p.wipe()
    p.start(start_from=c3.uuid, strict=True, retention_min_count=2)
    p.restored(c3)


@enterprise_only
@single_host_only
def test_gc_failure_and_recovery(scenario):
    """A remote GC that fails partway must leave no file that a later GC
    cannot find, and the next GC must finish the work.

    The GC finds checkpoints by their zips, so it must remove the batch
    files of a checkpoint before the zip. ``--max-delete 1`` lets every
    `rclone delete` remove one file and then fail, which stops the GC after
    its first deletion.
    """
    p = scenario.pipeline()
    p.start(retention_min_count=1)
    p.load()
    p.round()
    p.checkpoint()
    c1 = p.push()

    # The next push would collect `c1`; its GC stops after one deletion.
    p.stop()
    p.start(retention_min_count=1, flags=FLAGS_ONE_DELETE)
    p.round()
    p.checkpoint()
    before = p.bucket.audit()
    c2 = p.push(audit=False)
    after = p.bucket.audit()

    doomed = c1.batches - c2.batches
    assert len(doomed) >= 2, "the GC had fewer than two files to remove"
    removed = set(before.objects) - set(after.objects)
    assert len(removed) == 1 and removed <= doomed, (
        f"the failed GC removed {sorted(removed)}; expected one batch file of {c1.uuid}"
    )
    # The checkpoint is damaged but still listed, so a later GC finds it:
    # nothing is orphaned.
    assert c1.uuid in after.uuids(), (
        "the failed GC removed the zip before the batch files"
    )
    assert after.problems(allow_incomplete=[c1.uuid]) == []
    assert c2.uuid in after.restorable()

    # A pull of the half-collected checkpoint fails. It must not start the
    # pipeline from nothing, as it would for a checkpoint that is not there.
    reader = scenario.pipeline("reader", bucket=p.bucket)
    reader.expect_start_error(
        rf"checkpoint '{c1.uuid}' is incomplete in the bucket", start_from=c1.uuid
    )

    # Without the flag, the next push finishes the collection of `c1` and
    # collects `c2`. The audit of the push requires exactly that.
    p.stop()
    p.start(retention_min_count=1)
    p.round()
    p.checkpoint()
    c3 = p.push()
    assert p.bucket.audit().uuids() == {c3.uuid}

    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=1)
    p.restored(c3)


@enterprise_only
@single_host_only
def test_gc_keeps_checkpoint_with_unreadable_dependencies(scenario):
    """The remote GC keeps the zip of a checkpoint whose batch files it
    cannot name, and collects the other checkpoints.

    Without the zip, nothing could find the batch files of that checkpoint
    again.
    """
    p = scenario.pipeline()
    p.start(retention_min_count=3)
    p.load()
    made = []
    for _ in range(3):
        p.round()
        p.checkpoint()
        made.append(p.push())
    c1, c2, c3 = made

    # Damage `c1`: its list of batch files is in the zip and in the
    # dependencies file, and now in neither.
    p.bucket.write(f"{c1.uuid}.zip", b"not a zip")
    p.bucket.delete(f"{DEPENDENCIES_DIR}/{c1.uuid}.json")

    # Local storage has a copy of the list, so start from the bucket instead.
    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=1)
    p.restored(c3)
    p.checkpoint()
    c4 = p.push(audit=False)

    audit = p.bucket.audit()
    assert audit.uuids() == {c1.uuid, c4.uuid}, (
        f"expected the damaged checkpoint and the newest one, found {sorted(audit.uuids())}"
    )
    assert audit.unreadable() == {c1.uuid}
    # The files that only `c1` needs stay; the audit cannot attribute them,
    # because it cannot read `c1` either.
    assert (
        audit.problems(allow_unreadable=[c1.uuid], allow_orphan_batches=c1.batches)
        == []
    )
    assert c4.uuid in audit.restorable()

    # The damaged checkpoint does not stop later pushes.
    p.round()
    p.checkpoint()
    c5 = p.push(audit=False)
    assert p.bucket.audit().uuids() == {c1.uuid, c5.uuid}


@enterprise_only
@single_host_only
def test_gc_reads_dependencies_from_the_zip(scenario):
    """A checkpoint without a `dependencies/<uuid>.json` file, as older
    versions wrote them, is collected like any other: the remote GC reads
    the list of its batch files from the zip."""
    p = scenario.pipeline()
    p.start(retention_min_count=3)
    p.load()
    made = []
    for _ in range(3):
        p.round()
        p.checkpoint()
        made.append(p.push())
    for old in made[:2]:
        p.bucket.delete(f"{DEPENDENCIES_DIR}/{old.uuid}.json")

    # Local storage has copies of the lists, so start from the bucket.
    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=1)
    p.restored(made[2])
    p.checkpoint()
    # The audit of the push requires the three old checkpoints to be gone
    # and no file of theirs to be left.
    newest = p.push()
    assert p.bucket.audit().uuids() == {newest.uuid}


@enterprise_only
@single_host_only
def test_gc_after_rollback(scenario):
    """A pipeline that goes back to an older checkpoint and carries on must
    not lose the checkpoints it pushes afterwards.

    After the rollback the bucket holds two branches of history. The newest
    checkpoint shares files with the checkpoint it came from, and not with
    the checkpoints of the abandoned branch in between.
    """
    p = scenario.pipeline()
    p.start(retention_min_count=3)
    p.load()
    made = []
    for _ in range(3):
        p.round()
        p.checkpoint()
        made.append(p.push())
    c1 = made[0]

    # Go back to the first checkpoint. Before new input arrives, the next
    # checkpoint consists of the files of `c1`, most of which the abandoned
    # branch no longer has. Its push collects `c1`; the audit of the push
    # requires the new checkpoint to be whole.
    p.wipe()
    p.start(start_from=c1.uuid, strict=True, retention_min_count=3)
    p.restored(c1, feed=False)
    p.checkpoint()
    c4 = p.push()
    assert c1.uuid not in p.bucket.audit().uuids(), "the push collected nothing"

    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=3)
    p.restored(c4)


@enterprise_only
@single_host_only
def test_gc_in_bounded_passes(scenario):
    """A remote GC with small limits removes the expired checkpoints a pass
    at a time, oldest first. Every checkpoint that it leaves can still be
    restored, also after a return to one of them. A pass also takes newer
    expired checkpoints while their batch files exceed those of its oldest
    one by at most `gc_pass_new_files`. With time to spare, one GC runs
    passes until no expired checkpoint is left.

    The audit of each push checks what the GC removed. With a
    `gc_time_budget` of 0s, a GC runs one pass, which the audit models.
    """
    p = scenario.pipeline()
    # The GC keeps all four checkpoints: there are no more than
    # `retention_min_count` of them.
    p.start(retention_min_count=4)
    p.load()
    made = []
    for _ in range(4):
        p.round()
        p.checkpoint()
        made.append(p.push())

    # One pass per GC, which takes only its oldest checkpoint, and rclone
    # runs of two files.
    one_pass = dict(
        retention_min_count=1,
        gc_pass_new_files=0,
        gc_files_per_delete=2,
        gc_time_budget="0s",
    )
    p.stop()
    p.start(**one_pass)
    for _ in range(2):
        p.round()
        p.checkpoint()
        made.append(p.push())
    left = p.bucket.audit().uuids()
    assert made[0].uuid not in left and made[1].uuid not in left, (
        "the GCs removed no checkpoint"
    )
    assert made[2].uuid in left, "the GCs left no expired checkpoint"

    # Go back to an expired checkpoint that the GCs left, and carry on. The
    # push of the next checkpoint collects the oldest expired checkpoint,
    # which shares files with the new one and with the expired checkpoints
    # that the GC leaves; the audit requires every checkpoint to be whole.
    p.wipe()
    p.start(start_from=made[2].uuid, strict=True, **one_pass)
    p.restored(made[2])
    p.checkpoint()
    made.append(p.push())

    # A limit of the files that the second-oldest expired checkpoint adds to
    # the oldest one's makes a pass take exactly those two, and leaves the
    # rest for the GC below.
    assert p.bucket.audit().uuids() == {c.uuid for c in made[3:]}, (
        "the bucket does not hold the four checkpoints that this stage expects"
    )
    oldest, second = made[3], made[4]
    p.stop()
    p.start(
        retention_min_count=1,
        gc_pass_new_files=len(second.batches - oldest.batches),
        gc_time_budget="0s",
    )
    p.round()
    p.checkpoint()
    made.append(p.push())
    left = p.bucket.audit().uuids()
    assert oldest.uuid not in left and second.uuid not in left, (
        "the pass took only its oldest checkpoint"
    )
    assert made[5].uuid in left, "the pass took more than two checkpoints"

    # With the default time budget, one GC runs a pass for each expired
    # checkpoint.
    p.stop()
    p.start(retention_min_count=1, gc_pass_new_files=0)
    p.round()
    p.checkpoint()
    newest = p.push()
    assert p.bucket.audit().uuids() == {newest.uuid}


# ---------------------------------------------------------------------------
# Restores from a bucket that is built once
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def golden(run_shared_dir):
    """A bucket path with three checkpoints that tests restore from but never
    change. The whole test run shares one, whichever process needs it first
    builds it; see `golden_bucket`."""
    return golden_bucket(run_shared_dir, "golden", rounds_per_checkpoint=1)


@pytest.fixture(scope="session")
def other_golden(run_shared_dir):
    """A second bucket path with three checkpoints, whose data differs from
    `golden`, for tests that must tell which bucket a restore read."""
    return golden_bucket(run_shared_dir, "golden2", rounds_per_checkpoint=2)


def _uuid_cases(*cases):
    """Marks the cases that start from a UUID as single-host only: each host
    of a multihost pipeline has its own checkpoint UUIDs."""
    return [
        pytest.param(
            *case,
            marks=pytest.mark.skipif(
                MULTIHOST and case[0] == "uuid", reason="UUID restores are single-host"
            ),
        )
        for case in cases
    ]


def _selector(start_from: str, checkpoint: Checkpoint) -> str:
    return checkpoint.uuid if start_from == "uuid" else "latest"


@enterprise_only
@pytest.mark.parametrize(
    "start_from,standby,source",
    _uuid_cases(
        ("latest", True, "bucket"),
        ("uuid", True, "bucket"),
        ("latest", False, "read_bucket"),
        ("uuid", False, "read_bucket"),
        ("latest", True, "read_bucket"),
        ("uuid", True, "read_bucket"),
        ("latest", False, "bucket_over_read_bucket"),
        ("uuid", False, "bucket_over_read_bucket"),
    ),
)
def test_restore_from_remote(
    scenario, golden, other_golden, start_from, standby, source
):
    """Restores into a pipeline with empty local storage, from each remote
    source, by `latest` and by UUID, directly and through standby.

    * `bucket`: the checkpoint is in `bucket`.
    * `read_bucket`: `bucket` is empty, so the pipeline falls back to
      `read_bucket`.
    * `bucket_over_read_bucket`: both hold checkpoints, with different data;
      `bucket` wins.
    """
    # By UUID the test asks for the middle checkpoint, so that "the newest"
    # is not the answer by accident.
    wanted = golden.checkpoints[1] if start_from == "uuid" else golden.latest
    options = {"start_from": _selector(start_from, wanted), "strict": True}
    if source == "bucket":
        reader = scenario.pipeline("reader", bucket=golden.bucket)
    elif source == "read_bucket":
        reader = scenario.pipeline("reader", bucket=scenario.bucket("empty"))
        options["read_bucket"] = golden.bucket
    else:
        reader = scenario.pipeline("reader", bucket=golden.bucket)
        options["read_bucket"] = other_golden.bucket

    before = golden.bucket.objects()
    if standby:
        reader.start_standby(**options)
        reader.activate()
    else:
        reader.start(**options)
    reader.restored(wanted)
    reader.stop()
    assert golden.bucket.objects() == before, "a restore changed the bucket it read"


# What each kind of damage does to a restore. Every one must fail the start,
# also with `fail_if_no_checkpoint` off: the checkpoint is there, and starting
# from nothing instead would silently drop the pipeline's state.
RESTORE_FAILURES = {
    "bad_credentials": None,  # the pattern depends on the object store
    "missing_bucket": r"does not exist|directory not found|NoSuchBucket",
    "failed_download": r"max transfer limit reached",
    "incomplete_checkpoint": r"is incomplete in the bucket",
    "corrupt_zip": r"failed to unzip checkpoint",
    # The catalog names the latest checkpoint; a start from a UUID does not
    # read it.
    "corrupt_catalog": r"failed to parse catalog file",
    "empty_catalog": r"no checkpoints found",
    # The catalog names the latest checkpoint, so its zip must be there. A
    # start from a UUID gets "not found" instead, as for a checkpoint that
    # never existed.
    "missing_zip": r"its zip file is not in the bucket",
}


@enterprise_only
@pytest.mark.parametrize(
    "start_from,damage",
    _uuid_cases(
        *[
            (s, d)
            for d in RESTORE_FAILURES
            for s in ("latest", "uuid")
            if not (s == "uuid" and (d.endswith("_catalog") or d == "missing_zip"))
        ]
    ),
)
def test_restore_failure_does_not_start_fresh(scenario, golden, start_from, damage):
    """A restore that fails for any reason but "there is no such checkpoint"
    fails the start, with `fail_if_no_checkpoint` off.

    In a multihost pipeline, the damage is to host 0. An empty catalog of a
    host is damage, not a host that has not pushed yet: a push always writes
    at least one entry.
    """
    wanted = golden.latest
    options: dict = {"start_from": _selector(start_from, wanted)}
    pattern = RESTORE_FAILURES[damage]
    bucket = golden.bucket
    if damage == "bad_credentials":
        options["auth_err"] = True
        pattern = ObjectStore.from_env().auth_error_pattern
    elif damage == "missing_bucket":
        store = ObjectStore.from_env()
        options["bucket_override"] = store.sync_bucket(
            f"no-such-bucket-{uuid4().hex[:12]}/checkpoints"
        )
    elif damage == "failed_download":
        options["flags"] = FLAGS_NO_TRANSFER
    else:
        # Damage a copy, not the bucket that other tests read.
        bucket = scenario.bucket("damaged")
        golden.bucket.clone_to(bucket)
        host = "host0/" if MULTIHOST else ""
        if damage == "incomplete_checkpoint":
            bucket.delete(sorted(wanted.batches)[0])
        elif damage == "corrupt_zip":
            zips = [
                r for r in bucket.objects() if r.startswith(host) and r.endswith(".zip")
            ]
            for rel in zips:
                bucket.write(rel, b"not a zip")
        elif damage == "missing_zip":
            # Host 0's part of the checkpoint; a solo pipeline has one part.
            objects = bucket.objects()
            zips = [f"{host}{u}.zip" for u in wanted.uuids | {wanted.uuid}]
            bucket.delete(*[rel for rel in zips if rel in objects])
        elif damage == "corrupt_catalog":
            bucket.write(f"{host}{CATALOG_FILE}", b"not a catalog")
        else:
            bucket.write(f"{host}{CATALOG_FILE}", b"[]")

    if MULTIHOST and damage == "empty_catalog":
        pattern = r"the checkpoint catalog of host0 names no checkpoints"
    reader = scenario.pipeline("reader", bucket=bucket)
    reader.expect_start_error(pattern, **options)


@enterprise_only
@pytest.mark.parametrize(
    "start_from,strict",
    _uuid_cases(("latest", False), ("latest", True), ("uuid", False), ("uuid", True)),
)
def test_restore_without_a_checkpoint(scenario, golden, start_from, strict):
    """With no such checkpoint in the bucket, `fail_if_no_checkpoint` decides:
    the start fails, or the pipeline starts from nothing."""
    options: dict = {}
    if start_from == "uuid":
        # An existing bucket that lacks this checkpoint.
        reader = scenario.pipeline("reader", bucket=golden.bucket)
        selector = str(uuid4())
    else:
        # A bucket path with nothing in it, and a `read_bucket` to fall back
        # to that has nothing either.
        reader = scenario.pipeline("reader")
        selector = "latest"
        options["read_bucket"] = scenario.bucket("read")

    if strict:
        reader.expect_start_error(
            r"not found", start_from=selector, strict=True, **options
        )
        return
    reader.start(start_from=selector, **options)
    assert reader.query_count() == 0
    # A pipeline that started from nothing works: it takes input.
    reader.load()
    reader.round()


# ---------------------------------------------------------------------------
# Resources of a download
# ---------------------------------------------------------------------------

# The limits of each host in `test_download_fits_the_limits_of_the_host`. A
# node that runs pipelines has many times this memory, so a download that is
# sized from the node breaks the memory limit. The CPU limit is far below the
# number of transfers that this memory allows: a download that counts its
# transfers in CPUs runs too few.
HOST_CPU_CORES = 2
HOST_MEMORY = "2G"


def test_download_limit_problems():
    """The check of a download's limits accepts what a host with limits
    gets, and names each way in which a download can break the limits."""

    def problems(transfers, checkers, buffer_mib, cpu_cores=2.0, memory_mb=2000):
        return download_limit_problems(
            DownloadLimits(0, transfers, checkers, buffer_mib),
            HostLimits(cpu_cores, memory_mb),
        )

    # A limit of 2 GB is 1,907 MiB. The buffers get half of the memory that
    # is free, and at most half of the limit: 953 MiB. Each 32 MiB of the
    # buffers run one transfer.
    assert problems(28, 28, 900) == []
    assert problems(29, 29, 953) == []
    # A host or a node with little memory free gets a small limit, down to
    # the smallest value that the sync uses.
    assert problems(14, 14, 476) == []
    assert problems(4, 4, 64) == []

    # A download sized from a node with 64 GB of memory. Its transfers are
    # those of that much memory, or of the 96 CPUs of the node.
    (memory,) = problems(64, 64, 57_600)
    assert "more than half" in memory
    assert len(problems(96, 96, 57_600)) == 2

    # Just above half of the limit.
    assert "more than half" in problems(29, 29, 955)[0]

    # Transfers that do not follow the buffer limit: the number that a
    # download ran before it counted its transfers in memory, one for each
    # CPU, a number rounded up, one below the smallest, and one above the
    # largest.
    assert "20 transfers, expected 28" in problems(20, 20, 900)[0]
    assert "2 transfers, expected 28" in problems(2, 2, 900)[0]
    assert "29 transfers, expected 28" in problems(29, 29, 900)[0]
    assert "3 transfers, expected 4" in problems(3, 3, 100, memory_mb=250)[0]
    assert problems(4, 4, 100, memory_mb=250) == []
    assert "118 transfers, expected 64" in problems(118, 118, 3800, memory_mb=8000)[0]
    assert problems(64, 64, 3800, memory_mb=8000) == []

    assert "checkers differ" in problems(28, 8, 900)[0]

    # The CPU limit of the host does not change the number of transfers.
    assert problems(28, 28, 900, cpu_cores=0.5) == []
    assert problems(28, 28, 900, cpu_cores=64.0) == []
    assert problems(28, 28, 900, cpu_cores=None) == []

    # Without a memory limit, there is nothing to hold the buffer limit to,
    # but the transfers still follow it.
    assert problems(64, 64, 57_600, memory_mb=None) == []
    assert "expected 64" in problems(96, 96, 57_600, memory_mb=None)[0]


def test_logged_downloads():
    """The downloads of a log come with the host that logged each, and a
    host that logged none is missed however many the others logged."""

    def line(label, transfers, buffer_mib):
        # A pipeline colors the fields of a line and, on a terminal, the
        # label.
        return (
            f"{label} \x1b[2m2026-12-12T01:35:20.631568Z\x1b[0m \x1b[32m INFO\x1b[0m"
            " \x1b[1mpull_checkpoint\x1b[0m\x1b[1m{\x1b[0m standby=false\x1b[1m}\x1b[0m"
            "\x1b[2m:\x1b[0m \x1b[2msync_checkpoint::rclone\x1b[0m\x1b[2m:\x1b[0m "
            f" downloading checkpoint with transfers={transfers},"
            f" checkers={transfers}, max_buffer_memory={buffer_mib}M"
        )

    def download(host, transfers, buffer_mib):
        return DownloadLimits(host, transfers, transfers, buffer_mib)

    # A pipeline with one host names no host.
    solo = logged_downloads(
        [
            "[sync_gw8_0] 2026-12-12T01:35:20.1Z  INFO dbsp_connectors::server: "
            " Pipeline initialization complete",
            line("[sync_gw8_0]", 30, 962),
            line("\x1b[36m[sync_gw8_0]\x1b[0m", 30, 961),
        ]
    )
    assert solo == [download(0, 30, 962), download(0, 30, 961)]
    assert hosts_without_download(solo, 1) == []

    # The hosts of a multihost pipeline share a log, with the manager and
    # with the other lines of the hosts.
    multihost = logged_downloads(
        [
            line("[sync_gw9_0 host=1]", 29, 956),
            "[manager] 2026-12-12T01:33:23.5Z  INFO pipeline_manager::runner: "
            " Runtime transition: initializing -> running",
            "[sync_gw9_0 host=0] 2026-12-12T01:33:21.2Z  INFO"
            " dbsp_connectors::server:  coordination checkpoint pull: done",
            line("\x1b[36m[sync_gw9_0 host=0]\x1b[0m", 30, 963),
            line("[sync_gw9_0 host=12]", 4, 64),
        ]
    )
    assert multihost == [
        download(1, 29, 956),
        download(0, 30, 963),
        download(12, 4, 64),
    ]
    assert hosts_without_download(multihost, 2) == []
    assert hosts_without_download(multihost, 3) == [2]

    # A host that retries a pull logs two downloads; the host that has yet
    # to log one is still missing.
    retried = logged_downloads(
        [line("[sync_gw9_0 host=1]", 29, 956), line("[sync_gw9_0 host=1]", 29, 950)]
    )
    assert [d.host for d in retried] == [1, 1]
    assert hosts_without_download(retried, 2) == [0]
    assert hosts_without_download(retried, 3) == [0, 2]

    assert logged_downloads([]) == []
    assert hosts_without_download([], 2) == [0, 1]


@enterprise_only
def test_download_fits_the_limits_of_the_host(scenario, golden):
    """A restore sizes its download from the memory limit of the pipeline's
    hosts, not from the machines that the hosts run on.

    `optimize_download_resources`, which is on by default, gives a download
    the memory that is free, and as many transfers as that memory has room
    for. On Kubernetes a host is a pod with limits of its own, on a node with
    many times its memory. A download that takes the memory of the node for
    its own lets the buffers of rclone grow past the limit of the pod, and
    the kernel can then kill the pipeline in the middle of the restore.

    Only the platform knows the limits that it enforces
    (`SyncPipeline.host_limits`). A platform that starts pipelines as local
    processes enforces none; there the test checks the restore and is then
    skipped.
    """
    reader = scenario.pipeline("reader", bucket=golden.bucket)
    reader.start(
        start_from="latest",
        strict=True,
        cpu_cores_max=HOST_CPU_CORES,
        memory_max=HOST_MEMORY,
    )
    reader.restored(golden.latest)
    downloads = reader.downloads()

    limits = reader.host_limits()
    if limits is None:
        pytest.skip("the platform does not report the limits of a pipeline's hosts")
    # The platform may raise a limit to a minimum of its own, but it sets both.
    assert limits.cpu_cores is not None and limits.memory_mb is not None, limits
    problems = [
        f"host {download.host}: {problem}"
        for download in downloads
        for problem in download_limit_problems(download, limits)
    ]
    assert not problems, f"with {limits}: " + "; ".join(problems)


# ---------------------------------------------------------------------------
# Local checkpoints
# ---------------------------------------------------------------------------


@enterprise_only
def test_local_checkpoint_wins(scenario, other_golden):
    """A checkpoint in local storage is used before any remote one: before
    `read_bucket` when `bucket` is empty, and before an older checkpoint in
    `bucket`. With a wrong order the pipeline would come up with another
    pipeline's data, or with older data than it has.

    The pipeline gets no input between a checkpoint and the stop after it, so
    that its local storage holds the same state on every platform when it
    starts again; see `SyncPipeline._expect_known_state`.
    """
    p = scenario.pipeline()
    p.start()
    p.load()
    p.round()
    local_1 = p.checkpoint()

    # `bucket` is empty and `read_bucket` holds other data: local wins.
    p.stop()
    p.start(start_from="latest", read_bucket=other_golden.bucket)
    p.restored(local_1, feed=False)
    if not MULTIHOST:
        # By UUID, too. No bucket has the checkpoint that the UUID names; the
        # pipeline keeps what its local storage holds.
        p.stop()
        p.start(start_from=local_1.uuid, read_bucket=other_golden.bucket)
        p.restored(local_1, feed=False)

    # Push a checkpoint, then make a newer one that stays local: the newer,
    # local one wins over the one in `bucket`.
    p.round()
    p.checkpoint()
    p.push()
    p.round()
    local_2 = p.checkpoint()
    p.stop()
    p.start(start_from="latest")
    p.restored(local_2, feed=False)
    if not MULTIHOST:
        p.stop()
        p.start(start_from=local_2.uuid)
        p.restored(local_2)


# ---------------------------------------------------------------------------
# Standby
# ---------------------------------------------------------------------------


@enterprise_only
@pytest.mark.parametrize("start_from", _uuid_cases(("latest",), ("uuid",)))
def test_standby_failover(scenario, start_from):
    """A standby pipeline follows the pushes of a primary and replaces it.

    With `latest`, the standby comes up with the last checkpoint the primary
    pushed, although the primary's GC removed older ones meanwhile. With a
    UUID it comes up with that checkpoint, whatever was pushed later. Either
    way it takes the bucket over, and the old primary can no longer push.
    """
    primary = scenario.pipeline("primary")
    # By UUID, the checkpoint the standby asks for must survive the GC.
    retention = 2 if start_from == "latest" else 10
    primary.start(retention_min_count=retention)
    primary.load()
    primary.round()
    primary.checkpoint()
    first = primary.push()

    standby = scenario.pipeline("standby", bucket=primary.bucket)
    standby.start_standby(
        start_from=_selector(start_from, first),
        pull_interval="1s",
        take_bucket_ownership=True,
        retention_min_count=retention,
    )
    for _ in range(3):
        primary.round()
        primary.checkpoint()
        last = primary.push()
    primary.stop()

    standby.activate()
    standby.restored(last if start_from == "latest" else first)

    # The standby is the primary now: it owns the bucket and pushes to it.
    standby.checkpoint()
    standby.push(audit=False)
    audit = standby.bucket.audit()
    assert audit.problems() == []
    assert audit.owner["pipeline_name"] == f"pipeline-{standby.pipeline.id()}"

    # A restart does not go back to standby. With `latest` it resumes from
    # the pipeline's own newest checkpoint; a UUID names the checkpoint to
    # start from on every start, so the pipeline returns to it.
    resumed = standby.checkpoints[-1]
    standby.stop()
    standby.start(
        start_from=_selector(start_from, first), retention_min_count=retention
    )
    standby.restored(resumed if start_from == "latest" else first)

    # The old primary lost the bucket while it was down.
    primary.start(retention_min_count=retention)
    primary.round()
    primary.checkpoint()
    primary.expect_push_error(
        r"already owned by[\s\S]*Refusing to write checkpoint data"
    )


@enterprise_only
def test_standby_moves_from_read_bucket_to_bucket(scenario, golden):
    """A standby whose `bucket` is still empty starts from `read_bucket`,
    and follows `bucket` once the primary pushes to it."""
    primary = scenario.pipeline("primary")
    primary.start()
    primary.load()

    standby = scenario.pipeline("standby", bucket=primary.bucket)
    # The first pull can only come from `read_bucket`.
    standby.start_standby(
        start_from="latest", pull_interval="1s", read_bucket=golden.bucket
    )

    for _ in range(2):
        primary.round()
        primary.checkpoint()
        last = primary.push()
    primary.stop()

    standby.activate()
    standby.restored(last)


# ---------------------------------------------------------------------------
# Bucket ownership
# ---------------------------------------------------------------------------

REFUSED = r"already owned by[\s\S]*Refusing to write checkpoint data"
TAKEN_OVER = (
    r"was taken over by[\s\S]*while this pipeline[\s\S]*was running"
    r"[\s\S]*Refusing to write checkpoint data"
)


@enterprise_only
def test_bucket_ownership(scenario):
    """The first pipeline to push owns the bucket path. Another pipeline's
    push is refused before it writes anything, and so is every push while
    `owner.json` is unreadable."""
    owner = scenario.pipeline("owner")
    owner.start()
    owner.load()
    owner.round()
    owner.checkpoint()
    owner.push()

    intruder = scenario.pipeline("intruder", bucket=owner.bucket)
    intruder.start()
    intruder.load()
    intruder.round()
    intruder.checkpoint()
    intruder.expect_push_error(REFUSED)
    intruder.stop()

    # The refused push did not disturb the owner.
    owner.round()
    owner.checkpoint()
    owner.push()

    # An ownership file that cannot be read is no license to take the bucket.
    saved = owner.bucket.read(OWNER_FILE)
    owner.round()
    owner.checkpoint()
    for garbled in (b"", b"{not json"):
        owner.bucket.write(OWNER_FILE, garbled)
        owner.expect_push_error(r"owner\.json[\s\S]*malformed")
    owner.bucket.write(OWNER_FILE, saved)
    owner.push()

    # Without an ownership file the bucket is free; the next push claims it.
    owner.bucket.delete(OWNER_FILE)
    owner.round()
    owner.checkpoint()
    owner.push()

    # A rename changes the name users see, not the identity that owns the
    # bucket: the renamed pipeline restores from the bucket and pushes to it.
    newest = owner.checkpoints[-1]
    owner.wipe()
    owner.rename(scenario.name("renamed"))
    owner.start(start_from="latest", strict=True)
    owner.restored(newest)
    owner.checkpoint()
    owner.push()


@enterprise_only
def test_bucket_takeover_at_startup_only(scenario):
    """`take_bucket_ownership` takes the bucket of another pipeline, but only
    as the pipeline starts. A running pipeline that loses the bucket fails
    its next push, even if it set the flag itself."""
    first = scenario.pipeline("first")
    second = scenario.pipeline("second", bucket=first.bucket)
    # The two pipelines push unrelated checkpoints to one bucket in turn.
    # Keep them all: what the remote GC does with such a bucket is the
    # subject of `test_gc_after_rollback`.
    keep_all = {"retention_min_count": 100}

    def owner() -> str:
        return first.bucket.audit().owner["pipeline_name"]

    def push(pipeline) -> None:
        pipeline.round()
        pipeline.checkpoint()
        # Two pipelines push to this bucket in turn, so the audit of a push,
        # which expects one pipeline's checkpoints, does not apply.
        pipeline.push(audit=False)
        assert first.bucket.audit().problems() == []

    # The bucket has no owner yet; `first` takes it as it starts, not only
    # with its first push.
    first.start(take_bucket_ownership=True, **keep_all)
    assert owner() == f"pipeline-{first.pipeline.id()}"
    first.load()
    push(first)

    # `second` takes the bucket as it starts, before it pushes anything.
    second.start(take_bucket_ownership=True, **keep_all)
    assert owner() == f"pipeline-{second.pipeline.id()}"
    second.load()
    push(second)

    # `first` lost the bucket while it was running. It set the flag when it
    # started, so the error says what happened and what to do.
    first.round()
    first.checkpoint()
    first.expect_push_error(TAKEN_OVER)

    # Restarted with the flag, `first` takes the bucket back...
    first.stop()
    first.start(take_bucket_ownership=True, **keep_all)
    assert owner() == f"pipeline-{first.pipeline.id()}"
    push(first)

    # ...and `second`, which set the flag when it started, does not take it
    # back by pushing.
    second.round()
    second.checkpoint()
    second.expect_push_error(TAKEN_OVER)

    # An ownership file that cannot be read stops a push, but not a
    # takeover: that is what the flag is for.
    first.bucket.write(OWNER_FILE, b"{not json")
    second.stop()
    second.start(take_bucket_ownership=True, **keep_all)
    assert owner() == f"pipeline-{second.pipeline.id()}"


# ---------------------------------------------------------------------------
# Automatic checkpoints and pushes, retention by age
# ---------------------------------------------------------------------------


def test_covering_checkpoint():
    """Repeated checkpoints at one step do not add up to more input."""
    C = namedtuple("C", "uuid steps processed_records")
    # An idle pipeline checkpointed twice before the input, then twice after.
    listed = [C("a", 2, 5000), C("b", 2, 5000), C("c", 3, 7500), C("d", 3, 7500)]
    assert covering_checkpoint(listed, 7500).uuid == "d"
    assert covering_checkpoint(listed[:2], 7500) is None
    assert covering_checkpoint(listed, 5000).uuid == "b"
    # A checkpoint without a record count does not cover the input.
    assert covering_checkpoint([C("e", 4, None)], 7500) is None


@enterprise_only
@pytest.mark.parametrize(
    "checkpoint_interval,push_interval",
    [
        ("2s", None),
        # The push timer is longer than the time to the first checkpoint,
        # so the pipeline is idle when the timer expires and must wake up
        # for the push by itself.
        (NO_AUTOMATIC_CHECKPOINTS, "20s"),
        ("2s", "2s"),
    ],
    ids=["automatic_checkpoint", "automatic_push", "both_automatic"],
)
def test_automatic_checkpoint_and_push(scenario, checkpoint_interval, push_interval):
    """Checkpoints and pushes that the pipeline makes by itself restore like
    the ones a user asks for, in every combination of the two."""
    p = scenario.pipeline()
    p.start(checkpoint_interval=checkpoint_interval, push_interval=push_interval)
    p.load()
    p.round()
    if checkpoint_interval == NO_AUTOMATIC_CHECKPOINTS:
        made = p.checkpoint()
    else:
        made = p.wait_for_automatic_checkpoint()
    if push_interval is None:
        p.push(audit=False)
    else:
        p.wait_for_automatic_push(made)

    # An audit needs a bucket at rest, and with both timers on the pipeline
    # never stops pushing. So stop it first. The stop can cut a remote GC
    # short, which leaves a checkpoint without some of its files, but never
    # the checkpoint that the catalog names. With both timers on, it can also
    # cut a push short after the push uploaded batch files and before it
    # uploaded the zip. Merges in the background make new batch files without
    # new input, so a checkpoint made after `made` can need files that the
    # bucket lacks, and a push cut short leaves them without a checkpoint.
    p.stop()
    audit = p.bucket.audit()
    assert audit.latest() and audit.latest() <= audit.restorable(), audit.summary()
    pushing_on = (
        checkpoint_interval != NO_AUTOMATIC_CHECKPOINTS and push_interval is not None
    )
    assert (
        audit.problems(
            allow_incomplete=audit.uuids() - audit.latest(),
            allow_orphan_dependencies=audit.orphan_dependencies,
            allow_orphan_batches=(
                audit.batches_of_unfinished_push() if pushing_on else ()
            ),
        )
        == []
    )

    # No input arrived after `made`, so whichever checkpoint is the newest in
    # the bucket by now, it holds the state of `made`.
    p.wipe()
    p.start(start_from="latest", strict=True)
    p.restored(made)


@enterprise_only
@single_host_only
def test_retention_by_age(scenario):
    """`min_retention` protects a young checkpoint from the remote GC, also
    beyond `retention_min_count`, and no longer once the checkpoint is old
    enough.

    The test does not race a checkpoint against the limit, which a slow
    machine would lose: first the limit is far longer than the test, then it
    is shorter than the age that the checkpoints have by then.
    """
    p = scenario.pipeline()
    # By count alone, each push removes the checkpoint before it. The audit
    # of each push requires every checkpoint that is surely too young to stay.
    p.start(retention_min_count=1, min_retention="3600s")
    p.load()
    young = []
    for _ in range(3):
        p.round()
        p.checkpoint()
        young.append(p.push())
    assert p.bucket.audit().uuids() == {c.uuid for c in young}

    # The limit is a setting, so a restart changes it. Once the three
    # checkpoints are surely older than the new limit, the next push must
    # remove them; the audit of the push requires that, too.
    min_retention_s = 5
    p.stop()
    p.start(retention_min_count=1, min_retention=f"{min_retention_s}s")
    p.restored(young[-1])
    wait_for_wall_clock(surely_older_at(young[-1].created, min_retention_s))
    p.checkpoint()
    newest = p.push()
    assert p.bucket.audit().uuids() == {newest.uuid}


# ---------------------------------------------------------------------------
# Failed pushes, user flags
# ---------------------------------------------------------------------------


@enterprise_only
@pytest.mark.parametrize("damage", ["bad_credentials", "missing_bucket"])
def test_push_failure(scenario, damage):
    """A push that cannot reach its bucket fails, reports why, and leaves
    the pipeline able to push once the configuration is right."""
    p = scenario.pipeline()
    if damage == "bad_credentials":
        options: dict = {"auth_err": True}
        pattern = ObjectStore.from_env().auth_error_pattern
    else:
        missing = f"no-such-bucket-{uuid4().hex[:12]}"
        options = {
            "bucket_override": ObjectStore.from_env().sync_bucket(
                f"{missing}/checkpoints"
            )
        }
        pattern = rf"{missing}[\s\S]*does not exist"
    p.start(**options)
    p.load()
    p.round()
    made = p.checkpoint()
    p.expect_push_error(pattern)
    status = p.sync_status()
    assert (status.get("failure") or {}).get("uuid") == made.uuid, status
    assert status.get("success") is None and status.get("periodic") is None, status

    p.stop()
    p.start()
    p.restored(made)
    p.checkpoint()
    p.push()


@enterprise_only
@pytest.mark.parametrize("case", ["no_head_object", "credentials_in_flags"])
def test_user_flags(scenario, case):
    """The rclone flags of `SyncConfig.flags` reach every rclone command.

    * `no_head_object`: a flag users set to save requests. It must not
      break the lookups that tell a missing object from a present one.
    * `credentials_in_flags`: the configured secret key is wrong and the
      right one is a flag, so each rclone command works only if it got
      the flags.
    """
    store = ObjectStore.from_env()
    if store.scheme != "s3":
        pytest.skip("the flags of this test are S3 flags")
    if case == "no_head_object":
        options: dict = {"flags": ["--s3-no-head-object"]}
    else:
        options = {
            "auth_err": True,
            "flags": ["--s3-secret-access-key", store.secret_key],
        }

    p = scenario.pipeline()
    p.start(retention_min_count=1, **options)
    p.load()
    for _ in range(2):
        p.round()
        p.checkpoint()
        newest = p.push()

    # The ownership check reads `owner.json` with the flags, too.
    intruder = scenario.pipeline("intruder", bucket=p.bucket)
    intruder.start(**options)
    intruder.load()
    intruder.round()
    intruder.checkpoint()
    intruder.expect_push_error(REFUSED)
    intruder.stop()

    p.wipe()
    p.start(start_from="latest", strict=True, retention_min_count=1, **options)
    p.restored(newest)
    if not MULTIHOST:
        p.wipe()
        p.start(start_from=newest.uuid, strict=True, retention_min_count=1, **options)
        p.restored(newest)
