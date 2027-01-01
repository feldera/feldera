import unittest

from pandas import Timestamp
from feldera import PipelineBuilder
from tests import TEST_CLIENT
from tests.platform.helper import PipelineTestCase
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import FELDERA_TEST_NUM_WORKERS, FELDERA_TEST_NUM_HOSTS


class TestIssue_4457(PipelineTestCase):
    def test_local(self):
        sql = """
        CREATE TABLE test_events (
            id VARCHAR NOT NULL PRIMARY KEY,
            a VARCHAR,
            t TIMESTAMP NOT NULL LATENESS INTERVAL 1 MINUTE
        );
        CREATE VIEW V AS SELECT * FROM test_events;
        """

        # Make sure the pipelines are unique if we have concurrent runs
        pipeline = PipelineBuilder(
            TEST_CLIENT,
            name=self.register_for_cleanup("test_issue4457"),
            sql=sql,
            runtime_config=RuntimeConfig(
                workers=FELDERA_TEST_NUM_WORKERS,
                hosts=FELDERA_TEST_NUM_HOSTS,
            ),
        ).create_or_replace()

        pipeline.start_paused()
        # TODO: use .query() instead
        out = pipeline.listen("v")

        pipeline.resume()

        token = pipeline.input_json(
            "test_events",
            [{"id": "a", "a": "test4", "t": "2025-05-20 21:00:17.920"}],
        )

        out.wait_for_token(token)
        output = out.to_dict()
        assert output == [
            {
                "id": "a",
                "a": "test4",
                "t": Timestamp("2025-05-20 21:00:17.920"),
                "insert_delete": 1,
            }
        ]

        token = pipeline.input_json(
            "test_events",
            [{"id": "a", "a": "test5", "t": "2025-03-20 21:00:17.920"}],
        )
        # The late record is dropped, so the listener gets the step without a row.
        out.wait_for_token(token)
        output = out.to_dict()
        assert output == []

        pipeline.stop(force=True)


if __name__ == "__main__":
    unittest.main()
