"""Tests for the wait helper that all tests share."""

import pytest

from tests import wait
from tests.wait import WAIT_LIMIT_S, wait_for_condition


@pytest.fixture(name="clock", autouse=True)
def clock_fixture(monkeypatch, fake_clock):
    monkeypatch.setattr(wait, "time", fake_clock)
    return fake_clock


def test_returns_the_value_of_the_condition():
    outcomes = iter([None, [], "ready"])
    assert wait_for_condition("ready", lambda: next(outcomes)) == "ready"


def test_a_stall_does_not_fail_a_condition_that_holds(clock):
    outcomes = iter([False, True])

    def stalls_beyond_the_limit():
        clock.sleep(2 * WAIT_LIMIT_S)
        return next(outcomes)

    wait_for_condition("true", stalls_beyond_the_limit)


def test_fails_after_the_limit(clock):
    with pytest.raises(TimeoutError, match="waiting for condition 'never'"):
        wait_for_condition("never", lambda: False, poll_interval_s=1)
    assert WAIT_LIMIT_S < clock.now_s <= WAIT_LIMIT_S + 2


def test_progress_restarts_the_limit(clock):
    """Work that moves never fails; work that stands still does, with where it stands."""
    done_at_s = 5 * WAIT_LIMIT_S
    is_done = lambda: clock.now_s >= done_at_s  # noqa: E731
    wait_for_condition("done", is_done, progress=lambda: int(clock.now_s) // 100)

    with pytest.raises(TimeoutError, match="stuck at 7 of 9 rows"):
        wait_for_condition("9 rows", lambda: False, progress=lambda: "7 of 9 rows")
