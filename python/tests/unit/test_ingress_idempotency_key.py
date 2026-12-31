"""Unit tests for the `idempotency_key` argument of `push_to_pipeline`."""

import json

import pytest

from feldera.rest.errors import FelderaAPIError
from feldera.rest.feldera_client import FelderaClient
from tests.unit.test_httprequests_retry import (
    _make_client,
    _make_response,
    patch_requests,
)

# The answer of the API server when the pipeline does not answer in time. The
# pipeline can still apply the request.
_TIMEOUT_503 = _make_response(
    503,
    json.dumps(
        {
            "message": "Error sending HTTP request to pipeline: timeout (30s) "
            "was reached",
            "error_code": "PipelineInteractionUnreachable",
            "details": {},
        }
    ).encode(),
)


def _client() -> FelderaClient:
    """A ``FelderaClient`` whose HTTP layer retries at once."""
    c = FelderaClient.__new__(FelderaClient)
    c.http = _make_client()
    return c


def test_key_is_sent_and_request_is_retried():
    client = _client()
    with patch_requests(
        "post", [_TIMEOUT_503, _make_response(200, b'{"token": "t"}')]
    ) as m:
        token = client.push_to_pipeline(
            "p", "t", "json", {"id": 1}, wait=False, idempotency_key="k1"
        )
    assert token == "t"
    assert m.call_count == 2
    # Every attempt carries the same key.
    for call in m.call_args_list:
        assert call.kwargs["headers"]["Idempotency-Key"] == "k1"


def test_without_key_request_is_not_retried():
    client = _client()
    with patch_requests("post", [_TIMEOUT_503]) as m:
        with pytest.raises(FelderaAPIError):
            client.push_to_pipeline("p", "t", "json", {"id": 1}, wait=False)
    assert m.call_count == 1
    assert "Idempotency-Key" not in m.call_args.kwargs["headers"]


def test_key_in_progress_is_retried():
    client = _client()
    in_progress = _make_response(
        409,
        json.dumps(
            {
                "message": "A request with idempotency key 'k1' is still running.",
                "error_code": "IdempotencyKeyInProgress",
                "details": {},
            }
        ).encode(),
        headers={"Retry-After": "0"},
    )
    with patch_requests(
        "post", [in_progress, _make_response(200, b'{"token": "t"}')]
    ) as m:
        token = client.push_to_pipeline(
            "p", "t", "json", {"id": 1}, wait=False, idempotency_key="k1"
        )
    assert token == "t"
    assert m.call_count == 2


def test_other_409_is_not_retried():
    client = _client()
    with patch_requests("post", [_make_response(409)]) as m:
        with pytest.raises(FelderaAPIError):
            client.push_to_pipeline(
                "p", "t", "json", {"id": 1}, wait=False, idempotency_key="k1"
            )
    assert m.call_count == 1
