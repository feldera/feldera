"""Fixtures of the unit tests."""

import pytest


class FakeClock:
    """Stands in for the `time` module of a module under test: only `sleep` makes
    time pass, and it returns at once."""

    def __init__(self):
        self.now_s = 0.0

    def monotonic(self) -> float:
        return self.now_s

    def sleep(self, seconds: float) -> None:
        self.now_s += seconds


@pytest.fixture
def fake_clock() -> FakeClock:
    return FakeClock()
