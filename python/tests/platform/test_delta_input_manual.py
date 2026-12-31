"""Delta input: the ``manual`` transaction mode.

A client names a table version with the ``set_target_version`` connector
command, and the connector ingests the table up to that version in one
transaction.  The command returns when the connector is in the transaction, so
the client can set the target versions of several connectors and commit at
once.  `Pipeline.set_delta_target_version` sends the command, and
`Pipeline.advance_delta_tables` does all of this for several tables.

The scenario runs with connectors that have one host each, and with
distributed connectors, whose hosts all read the first target version, a
snapshot.  (The distributed case passes with single-host also, where the one
host reads everything.)
"""

from __future__ import annotations

import json
from http import HTTPStatus

import pyarrow as pa
import pytest

from feldera import Pipeline, PipelineBuilder
from feldera.rest.errors import FelderaAPIError
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_HOSTS, FELDERA_TEST_NUM_WORKERS
from tests import TEST_CLIENT
from tests.utils import DeltaTestLocation, wait_for_condition

CONNECTOR = "delta_in"

# The table versions are 0 through `N_VERSIONS - 1`.  Each version adds one
# data file, so the snapshot at a target version has a file for every host.
N_VERSIONS = 2 * FELDERA_TEST_NUM_HOSTS + 4
ROWS_PER_VERSION = 20

_SCHEMA = pa.schema([pa.field("id", pa.int64())])


def _seed(loc: DeltaTestLocation) -> None:
    """Writes versions 0 through `N_VERSIONS - 1` of a table.

    Version `v` adds the ids from `v * ROWS_PER_VERSION`, so the largest id
    of a table tells the version that a reader has read up to.
    """
    from deltalake import write_deltalake

    storage_options = loc.writer_storage_options()
    for version in range(N_VERSIONS):
        first = version * ROWS_PER_VERSION
        write_deltalake(
            loc.uri,
            pa.Table.from_pylist(
                [{"id": i} for i in range(first, first + ROWS_PER_VERSION)],
                schema=_SCHEMA,
            ),
            mode="overwrite" if version == 0 else "append",
            storage_options=storage_options,
        )


def _table_sql(table: str, loc: DeltaTestLocation, distributed: bool) -> str:
    config = dict(loc.connector_config)
    config["transaction_mode"] = "manual"
    connectors = json.dumps(
        [
            {
                "name": CONNECTOR,
                "distributed": distributed,
                "transport": {"name": "delta_table_input", "config": config},
            }
        ]
    ).replace("'", "''")
    return (
        f"CREATE TABLE {table} (id BIGINT NOT NULL)"
        f" WITH ('materialized' = 'true', 'connectors' = '{connectors}');"
    )


def _set_target(pipeline: Pipeline, table: str, version: int) -> bool:
    return pipeline.set_delta_target_version(table, CONNECTOR, version)


def _refusal(pipeline: Pipeline, table: str, version: int) -> FelderaAPIError:
    """Returns the error of a target version that the connector must refuse."""
    with pytest.raises(FelderaAPIError) as refusal:
        _set_target(pipeline, table, version)
    assert refusal.value.error_code == "InputCommandError", refusal.value
    return refusal.value


def _advance(pipeline: Pipeline, orders: int, customers: int) -> None:
    """Ingests the two tables up to the given versions in one transaction."""
    pipeline.advance_delta_tables(
        {("orders", CONNECTOR): orders, ("customers", CONNECTOR): customers},
        timeout_s=600,
    )


def _contents(pipeline: Pipeline, table: str) -> dict:
    [contents] = list(
        pipeline.query(
            f"SELECT COUNT(*) AS n, COUNT(DISTINCT id) AS n_distinct, MAX(id) AS last"
            f" FROM {table}"
        )
    )
    return contents


def _contents_at(version: int) -> dict:
    """What `_contents` returns for a table that holds versions 0 through
    `version`, each row once."""
    n_rows = (version + 1) * ROWS_PER_VERSION
    return {"n": n_rows, "n_distinct": n_rows, "last": n_rows - 1}


def _run(pipeline_name: str, distributed: bool) -> None:
    orders = DeltaTestLocation.create(pipeline_name, mode="snapshot_and_follow")
    customers = DeltaTestLocation.create(pipeline_name, mode="snapshot_and_follow")
    try:
        _seed(orders)
        _seed(customers)
        pipeline = PipelineBuilder(
            TEST_CLIENT,
            pipeline_name,
            sql="\n".join(
                [
                    _table_sql("orders", orders, distributed),
                    _table_sql("customers", customers, distributed),
                ]
            ),
            runtime_config=RuntimeConfig(
                workers=FELDERA_TEST_NUM_WORKERS,
                hosts=FELDERA_TEST_NUM_HOSTS,
            ),
        ).create_or_replace()
        pipeline.start()

        # The first target version of each table selects its snapshot.  Both
        # snapshots are in the pipeline when the transaction has committed.
        transaction = pipeline.start_transaction()
        assert _set_target(pipeline, "orders", 3)
        assert _set_target(pipeline, "customers", 1)
        # A connector takes one target version in a transaction.
        assert _refusal(pipeline, "orders", 4).status_code == HTTPStatus.CONFLICT
        pipeline.commit_transaction(transaction, timeout_s=600)
        assert _contents(pipeline, "orders") == _contents_at(3)
        assert _contents(pipeline, "customers") == _contents_at(1)

        # Target versions that change nothing.
        assert not _set_target(pipeline, "orders", 3)
        assert pipeline.input_connector_command(
            "orders", CONNECTOR, {"set_target_version": 3}
        ) == {"target_version": 3, "status": "unchanged"}
        for version in [2, N_VERSIONS]:
            refusal = _refusal(pipeline, "orders", version)
            assert refusal.status_code == HTTPStatus.BAD_REQUEST, refusal

        # One call ingests both tables in one transaction and returns after
        # the commit.  The same call again changes nothing.
        for _ in range(2):
            _advance(pipeline, orders=4, customers=2)
            assert _contents(pipeline, "orders") == _contents_at(4)
            assert _contents(pipeline, "customers") == _contents_at(2)

        # When a connector refuses its target version, the call commits the
        # target versions that the connectors before it accepted.
        with pytest.raises(FelderaAPIError) as refusal:
            _advance(pipeline, orders=5, customers=N_VERSIONS)
        assert refusal.value.status_code == HTTPStatus.BAD_REQUEST, refusal.value
        assert _contents(pipeline, "orders") == _contents_at(5)
        assert _contents(pipeline, "customers") == _contents_at(2)

        # Without a transaction from the client, the connector starts one.
        last = N_VERSIONS - 1
        assert _set_target(pipeline, "customers", last)
        wait_for_condition(
            f"table customers at version {last}",
            lambda: _contents(pipeline, "customers") == _contents_at(last),
            timeout_s=600,
            poll_interval_s=0.5,
        )
        assert _contents(pipeline, "orders") == _contents_at(5)

        pipeline.stop(force=True)
    finally:
        orders.cleanup()
        customers.cleanup()


def test_delta_input_manual(pipeline_name):
    """Target versions of two tables commit in one transaction of the client,
    and a target version without one commits in a transaction of the
    connector."""
    _run(pipeline_name, distributed=False)


def test_delta_input_manual_distributed(pipeline_name):
    """The same, when every host reads a share of each snapshot."""
    _run(pipeline_name, distributed=True)
