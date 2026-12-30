"""The one wait loop of the integration tests."""

import time
from collections.abc import Callable

# When a wait counts as hung. One limit for all waits, far above what a loaded machine
# needs: a shorter one turns a slow run into a failure.
WAIT_LIMIT_S = 600


def wait_for_condition(description: str, predicate: Callable[[], bool], poll_interval_s: float = 1.0) -> None:
    """
    Poll ``predicate`` until it returns true.

    :param description: What the test waits for; part of the error.
    :raises TimeoutError: After ``WAIT_LIMIT_S`` without success.
    """
    deadline_s = time.monotonic() + WAIT_LIMIT_S
    while True:
        # Read before the check: a stalled machine still gets one check after it.
        is_over_limit = time.monotonic() > deadline_s
        if predicate():
            return
        if is_over_limit:
            raise TimeoutError(f"Waited {WAIT_LIMIT_S}s for: {description}")
        time.sleep(poll_interval_s)
