"""Tests for the retry of requests to the OIDC provider in `testutils_oidc`.

These mock `requests.request`, without a provider.
"""

from __future__ import annotations

from unittest import mock

import pytest
import requests

from feldera import testutils_oidc


def _response(status_code: int) -> requests.Response:
    resp = requests.Response()
    resp.status_code = status_code
    return resp


def _request(outcomes):
    """Send one provider request. Returns the answer, the number of attempts
    and the waits between them."""
    with (
        mock.patch.object(
            testutils_oidc.requests, "request", side_effect=outcomes
        ) as request,
        mock.patch.object(testutils_oidc.time, "sleep") as sleep,
    ):
        resp = testutils_oidc._provider_request("GET", "https://issuer.example/x")
    return resp, request.call_count, [call.args[0] for call in sleep.call_args_list]


def test_sends_again_after_no_answer_and_after_a_server_error():
    resp, attempts, waits = _request(
        [requests.exceptions.ReadTimeout("slow"), _response(503), _response(200)]
    )
    assert resp.status_code == 200
    assert attempts == 3
    assert waits == [2.0, 4.0]


def test_does_not_send_again_after_a_client_error():
    # Wrong credentials stay wrong.
    resp, attempts, waits = _request([_response(401)])
    assert resp.status_code == 401
    assert (attempts, waits) == (1, [])


def test_returns_the_last_answer_when_the_provider_stays_unavailable():
    resp, attempts, _ = _request([_response(503)] * testutils_oidc._PROVIDER_ATTEMPTS)
    assert resp.status_code == 503
    assert attempts == testutils_oidc._PROVIDER_ATTEMPTS


def test_raises_when_the_provider_never_answers():
    outcomes = [
        requests.exceptions.ConnectionError("down")
    ] * testutils_oidc._PROVIDER_ATTEMPTS
    with pytest.raises(requests.exceptions.ConnectionError):
        _request(outcomes)
