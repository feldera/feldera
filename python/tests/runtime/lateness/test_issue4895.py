import unittest

from feldera.pipeline_builder import PipelineBuilder
from feldera.testutils import (
    FELDERA_TEST_NUM_WORKERS,
    FELDERA_TEST_NUM_HOSTS,
)
from tests import TEST_CLIENT
from tests.platform.helper import PipelineTestCase
from tests.utils import settled_status
from feldera.enums import PipelineStatus
from feldera.runtime_config import RuntimeConfig


class TestIssue4895(PipelineTestCase):
    def test_issue4895(self):
        """
        LATENESS is applied correctly to materialized tables
        """

        pipeline_name = self.register_for_cleanup("test_issue4895")

        sql = """
        create table t (x int lateness 0) with
        ('materialized' = 'true');
        """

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
        assert settled_status(pipeline) == PipelineStatus.RUNNING
        pipeline.input_json("t", {"x": 1})
        pipeline.input_json("t", {"x": 2})
        pipeline.input_json("t", {"x": 3})

        result = list(pipeline.query("SELECT * FROM t;"))
        assert len(result) == 3

        # Late row should have no effect
        pipeline.input_json("t", {"x": 0})
        result = list(pipeline.query("SELECT * FROM t;"))
        assert len(result) == 3

        pipeline.stop(force=True)


if __name__ == "__main__":
    unittest.main()
