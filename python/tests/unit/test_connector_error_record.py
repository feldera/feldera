"""Tests for the `record` field of a connector error in the connector status."""

import pytest

from feldera.stats import ConnectorError

BASE = {"timestamp": "2026-03-08T05:26:42Z", "index": 1, "message": "bad 'x'"}


def test_record_absent_reads_none():
    assert ConnectorError.from_dict(BASE).record is None


def test_record_null_reads_none():
    assert ConnectorError.from_dict({**BASE, "record": None}).record is None


def test_record_is_read():
    assert ConnectorError.from_dict({**BASE, "record": "x"}).record == "x"


def test_record_not_str_raises():
    with pytest.raises(ValueError):
        ConnectorError.from_dict({**BASE, "record": 1})
