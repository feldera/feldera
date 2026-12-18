"""Read a table from a Delta Sharing server and check each row.

The pipeline reads the table ``feldera_cdf_test.keyed_merge`` of the share
``feldera_sharing_test`` from the Delta Sharing server of the Databricks test
workspace. ``fixtures/unity_change_feed.py`` builds the table, which holds one
row in each partition ``a<nn>``.

The server offers the share to an OIDC federation recipient, which accepts the
access token of the CI service principal as its bearer token.

=====================================  =======================================
``DELTA_TABLE_TEST_SHARING_ENDPOINT``  The endpoint of the recipient.
``DELTA_TABLE_TEST_SHARING_TOKEN``     A bearer token that the server accepts,
                                       for a run by hand. Without it, the test
                                       gets the token for the workspace
                                       ``DELTA_TABLE_TEST_UNITY_HOST`` as the
                                       Unity Catalog tests do.
=====================================  =======================================
"""

from __future__ import annotations

import json
import os

import pytest

from feldera import PipelineBuilder
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_HOSTS, FELDERA_TEST_NUM_WORKERS

from tests import TEST_CLIENT
from tests.platform.fixtures import unity_api, unity_change_feed as fixture

REQUIRED_ENV = ["DELTA_TABLE_TEST_SHARING_ENDPOINT"]
if not os.environ.get("DELTA_TABLE_TEST_SHARING_TOKEN"):
    REQUIRED_ENV.append("DELTA_TABLE_TEST_UNITY_HOST")
MISSING_ENV = [name for name in REQUIRED_ENV if not os.environ.get(name)]

# IN_CI is set on each CI run. A skip there hides a missing repository
# variable, so the test fails instead.
if MISSING_ENV and os.environ.get("IN_CI"):
    pytest.fail(
        f"CI must have {', '.join(MISSING_ENV)} set to run the Delta Sharing test",
        pytrace=False,
    )

pytestmark = pytest.mark.skipif(
    bool(MISSING_ENV), reason=f"unset: {', '.join(MISSING_ENV)}"
)

SHARED_TABLE = f"delta-sharing://feldera_sharing_test.{fixture.SCHEMA}.{fixture.TABLE}"
TABLE = "shared_rows"

# The pipeline uses the token when it starts, which is after its compilation.
TOKEN_MIN_LIFETIME_S = 900


def _bearer_token() -> str:
    """Return a bearer token that the sharing server accepts."""
    direct = os.environ.get("DELTA_TABLE_TEST_SHARING_TOKEN")
    if direct:
        return direct
    host = os.environ["DELTA_TABLE_TEST_UNITY_HOST"].rstrip("/")
    return unity_api.token_from_env(host, min_lifetime_s=TOKEN_MIN_LIFETIME_S)


def test_delta_sharing_input(pipeline_name):
    """The pipeline reads each row of the shared table one time."""
    connectors = json.dumps(
        [
            {
                "name": "shared_in",
                "transport": {
                    "name": "delta_table_input",
                    "config": {
                        "uri": SHARED_TABLE,
                        "mode": "snapshot",
                        "delta_sharing_endpoint": os.environ[
                            "DELTA_TABLE_TEST_SHARING_ENDPOINT"
                        ],
                        "delta_sharing_bearer_token": _bearer_token(),
                        "aws_region": os.environ.get(
                            "DELTA_TABLE_TEST_UNITY_REGION", "us-west-1"
                        ),
                    },
                },
            }
        ]
    ).replace("'", "''")
    sql = (
        f"CREATE TABLE {TABLE} (id INT, b BOOLEAN, i BIGINT, s VARCHAR)"
        f" WITH ('materialized' = 'true', 'connectors' = '{connectors}');"
    )

    pipeline = PipelineBuilder(
        TEST_CLIENT,
        pipeline_name,
        sql=sql,
        runtime_config=RuntimeConfig(
            workers=FELDERA_TEST_NUM_WORKERS,
            hosts=FELDERA_TEST_NUM_HOSTS,
        ),
    ).create_or_replace()
    pipeline.start()
    try:
        pipeline.wait_for_completion(force_stop=False, timeout_s=600)
        rows = list(pipeline.query(f"SELECT id, b, i, s FROM {TABLE}"))
    finally:
        pipeline.stop(force=True)

    expected = [
        {"id": id, "b": False, "i": None, "s": f"a{id:02}"}
        for id in range(fixture.ROWS)
    ]
    assert sorted(rows, key=lambda row: row["id"]) == expected
