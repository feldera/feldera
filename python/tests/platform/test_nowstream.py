import unittest

from feldera.pipeline_builder import PipelineBuilder
from feldera.runtime_config import RuntimeConfig
from feldera.testutils import (
    FELDERA_TEST_NUM_WORKERS,
    FELDERA_TEST_NUM_HOSTS,
)
from tests import TEST_CLIENT
from tests.platform.helper import PipelineTestCase
from tests.utils import wait_for_condition
from feldera.enums import PipelineStatus

# How long the test waits for each new value of the view.
WAIT_TIMEOUT_S = 60.0


def get_result(pipeline) -> str | None:
    """Returns the value in view `v`, or `None` while the view is empty."""
    result = list(pipeline.query("SELECT * FROM v;"))
    if not result:
        return None
    assert len(result) == 1, f"result length was not 1; result: {result}"
    assert "x" in result[0], (
        f"first entry of result did not contain column 'x'; result: {result}"
    )
    return result[0]["x"]


def wait_for_value(pipeline, later_than: str | None = None) -> str:
    """
    Waits until view `v` holds a value, later than `later_than` if given, and
    returns that value.

    The view changes once for each step of the pipeline, and a step can take
    longer than the clock resolution, for example on slow storage, so the test
    waits for each change rather than for a fixed time.
    """
    found = []

    def has_value() -> bool:
        value = get_result(pipeline)
        # Later times are greater strings too, due to the standard format, which
        # looks like `2025-10-20T20:55:16.350`.
        if value is None or (later_than is not None and value <= later_than):
            return False
        found.append(value)
        return True

    description = "v has a value"
    if later_than is not None:
        description += f" later than {later_than}"
    wait_for_condition(
        description, has_value, timeout_s=WAIT_TIMEOUT_S, poll_interval_s=0.1
    )
    return found[-1]


class TestNowStream(PipelineTestCase):
    def test_nowstream(self):
        """
        Test the now() function:
        pipeline should produce outputs even if no new inputs are supplied.
        """

        pipeline_name = self.register_for_cleanup("test_now")

        sql = """
        CREATE MATERIALIZED VIEW v AS SELECT NOW() as X;
        """

        pipeline = PipelineBuilder(
            TEST_CLIENT,
            pipeline_name,
            sql=sql,
            runtime_config=RuntimeConfig(
                workers=FELDERA_TEST_NUM_WORKERS,
                hosts=FELDERA_TEST_NUM_HOSTS,
                # 10 times per second
                clock_resolution="100ms",
            ),
        ).create_or_replace()

        pipeline.start()
        assert pipeline.status() == PipelineStatus.RUNNING
        time0 = wait_for_value(pipeline)
        time1 = wait_for_value(pipeline, later_than=time0)
        # Time has increased, with no input to the pipeline.
        assert time1 > time0
        pipeline.stop(force=True)


if __name__ == "__main__":
    unittest.main()
