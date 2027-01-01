# ruff: noqa: TID251  (this module is the one place where the tests read the clock)
"""How the tests wait.

No test may depend on the speed of the machine, so `ruff.toml` bans the clock and
`sleep` in every other module under `tests`. Wait for an event if there is one,
such as a completion token; otherwise wait for a condition with the helper here.
"""

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TypeVar

from feldera.testutils import log

T = TypeVar("T")

# When a wait counts as hung. One limit for all waits, far above what a loaded CI
# machine or a shared service needs: a shorter one turns a slow run into a failure.
WAIT_LIMIT_S = 600.0


def wait_for_condition(
    description: str,
    predicate: Callable[[], T],
    *,
    progress: Callable[[], object] | None = None,
    poll_interval_s: float = 0.5,
) -> T:
    """Poll `predicate` until it returns a true value, and return that value.

    :param description: What the test waits for; part of the error.
    :param progress: Returns how far the work has come. Each change restarts the
        limit, so a wait for a lot of work fails only if the work stands still.
    :raises TimeoutError: After `WAIT_LIMIT_S` without success or progress.
    """
    started_s = moved_s = time.monotonic()
    last_progress = None
    while True:
        # Read before the check: a stalled machine still gets one check after it.
        is_over_limit = time.monotonic() - moved_s > WAIT_LIMIT_S
        if outcome := predicate():
            waited_s = time.monotonic() - started_s
            logging.debug("condition '%s' met after %.1fs", description, waited_s)
            return outcome
        if progress is not None and (current := progress()) != last_progress:
            last_progress, moved_s = current, time.monotonic()
        elif is_over_limit:
            detail = f"; stuck at {last_progress}" if progress is not None else ""
            raise TimeoutError(
                f"timeout ({WAIT_LIMIT_S:.0f}s) waiting for condition"
                f" '{description}'{detail}"
            )
        time.sleep(poll_interval_s)


def wait_for_wall_clock(epoch_s: float) -> None:
    """Block until the wall clock has passed `epoch_s`. For a product that compares
    ages by the wall clock; a late return is harmless."""
    while (remaining_s := epoch_s - time.time()) > 0:
        time.sleep(remaining_s)


@contextmanager
def log_duration(what: str) -> Iterator[None]:
    """Log how long the block took. For the reader of the log only: no test may
    assert on it."""
    started_s = time.monotonic()
    yield
    log(f"{what} took {time.monotonic() - started_s:.1f} seconds")
