"""Tests for the `fatal` flag of a connector error in the connector status."""

import pytest

from feldera.stats import ConnectorError

BASE = {"timestamp": "2026-03-08T05:26:42Z", "index": 1, "message": "boom"}


def test_fatal_absent_reads_false():
    assert ConnectorError.from_dict(BASE).fatal is False


@pytest.mark.parametrize("value", [True, False])
def test_fatal_round_trips(value):
    assert ConnectorError.from_dict({**BASE, "fatal": value}).fatal is value


def test_fatal_not_bool_raises():
    with pytest.raises(ValueError):
        ConnectorError.from_dict({**BASE, "fatal": "yes"})
