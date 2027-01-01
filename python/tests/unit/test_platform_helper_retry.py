"""Tests for the 503 retry in the platform test helper `http_request`.

These mock `requests.request`, without a running pipeline.
"""

from __future__ import annotations

import itertools
import json
from unittest import mock

import pytest
import requests

from tests.platform import helper


def _response(status_code: int, error_code: str | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    resp._content = json.dumps({"error_code": error_code}).encode()
    resp.headers["content-type"] = "application/json"
    return resp


@pytest.fixture(name="send")
def send_fixture(monkeypatch, fake_clock):
    """Sends a request that gets `responses`; returns the final one and their count."""
    monkeypatch.setattr("tests.wait.time", fake_clock)

    def send(method, responses):
        with mock.patch.object(helper.requests, "request", side_effect=responses) as m:
            resp = helper.http_request(method, "/v0/pipelines/p/ingress/t")
        return resp, m.call_count

    return send


def test_retries_connect_failed(send):
    resp, calls = send(
        "POST",
        [
            _response(503, "PipelineInteractionConnectFailed"),
            _response(503, "PipelineInteractionConnectFailed"),
            _response(200),
        ],
    )
    assert resp.status_code == 200
    assert calls == 3


def test_retries_auth_provider_unavailable(send):
    # The manager could not verify the token, so it did not apply the request.
    resp, calls = send(
        "POST", [_response(503, "AuthProviderUnavailable"), _response(200)]
    )
    assert resp.status_code == 200
    assert calls == 2


def test_gives_up_after_the_wait_limit(send):
    failures = itertools.repeat(_response(503, "PipelineInteractionConnectFailed"))
    with pytest.raises(TimeoutError, match="POST /v0/pipelines/p/ingress/t"):
        send("POST", failures)


def test_retries_a_get_from_an_unreachable_pipeline(send):
    unreachable = _response(503, "PipelineInteractionUnreachable")
    resp, calls = send("GET", [unreachable, _response(404)])
    assert resp.status_code == 404
    assert calls == 2


def test_does_not_retry_other_503(send):
    # The request may have reached the pipeline, so resending is unsafe.
    resp, calls = send("POST", [_response(503, "PipelineInteractionUnreachable")])
    assert resp.status_code == 503
    assert calls == 1
