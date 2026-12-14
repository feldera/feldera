"""Tests for the 503 retry in the platform test helper `http_request`.

These mock `requests.request`, without a running pipeline.
"""

from __future__ import annotations

import json
from unittest import mock

import requests

from tests.platform import helper


def _response(status_code: int, error_code: str | None = None) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    resp._content = json.dumps({"error_code": error_code}).encode()
    resp.headers["content-type"] = "application/json"
    return resp


def _request(responses, now=lambda: 0.0):
    with (
        mock.patch.object(helper.requests, "request", side_effect=responses) as request,
        mock.patch.object(helper.time, "monotonic", side_effect=now),
        mock.patch.object(helper.time, "sleep"),
    ):
        resp = helper.http_request("POST", "/v0/pipelines/p/ingress/t", data=b"{}")
    return resp, request.call_count


def test_retries_connect_failed():
    resp, calls = _request(
        [
            _response(503, "PipelineInteractionConnectFailed"),
            _response(503, "PipelineInteractionConnectFailed"),
            _response(200),
        ]
    )
    assert resp.status_code == 200
    assert calls == 3


def test_retries_auth_provider_unavailable():
    # The manager could not verify the token, so it did not apply the request.
    resp, calls = _request([_response(503, "AuthProviderUnavailable"), _response(200)])
    assert resp.status_code == 200
    assert calls == 2


def test_gives_up_on_connect_failed_after_deadline():
    # Read when setting the deadline, then after each response.
    times = iter([0.0, 0.0, helper.NOT_APPLIED_RETRY_S])
    resp, calls = _request(
        [
            _response(503, "PipelineInteractionConnectFailed"),
            _response(503, "PipelineInteractionConnectFailed"),
        ],
        now=lambda: next(times),
    )
    assert resp.status_code == 503
    assert calls == 2


def test_does_not_retry_other_503():
    # The request may have reached the pipeline, so resending is unsafe.
    resp, calls = _request([_response(503, "PipelineInteractionUnreachable")])
    assert resp.status_code == 503
    assert calls == 1
