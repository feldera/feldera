"""Tests for FelderaClient.wait_for_staged_program's check of the staged program."""

from __future__ import annotations

from unittest import mock

import pytest

from feldera.rest.feldera_client import FelderaClient


def _staged(version: int, code: str, status: str = "Success") -> dict:
    return {
        "program_version": version,
        "program_status": status,
        "program_code": code,
        "udf_rust": "",
        "udf_toml": "",
        "program_config": {},
    }


def _client_returning(*staged: dict) -> FelderaClient:
    # Skip the server-version handshake performed in __init__.
    with mock.patch.object(
        FelderaClient, "get_config", return_value=mock.Mock(version="x")
    ):
        client = FelderaClient(url="http://example.test")
    client.get_pipeline = mock.Mock(
        side_effect=[mock.Mock(staged_program=s) for s in staged]
    )
    return client


def test_same_version_is_returned():
    client = _client_returning(_staged(3, "a"))
    staged = client.wait_for_staged_program("p", expected=_staged(3, "a", "Pending"))
    assert staged["program_version"] == 3


def test_different_program_raises():
    # Another client staged program "b" during the wait.
    client = _client_returning(_staged(4, "b"), _staged(4, "b"))
    with pytest.raises(RuntimeError, match="A different program replaced version 3"):
        client.wait_for_staged_program("p", expected=_staged(3, "a", "Pending"))


def test_same_program_at_new_version_is_followed():
    # The manager staged the same program again at a new platform version.
    client = _client_returning(_staged(4, "a"), _staged(4, "a"), _staged(4, "a"))
    staged = client.wait_for_staged_program("p", expected=_staged(3, "a", "Pending"))
    assert staged["program_version"] == 4
