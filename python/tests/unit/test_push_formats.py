"""Unit tests for the JSON format checks of `push_to_pipeline` and `input_json`."""

from unittest.mock import MagicMock

import pytest

from feldera.enums import PipelineStatus
from feldera.pipeline import Pipeline
from feldera.rest.feldera_client import FelderaClient


@pytest.fixture()
def client() -> FelderaClient:
    """A ``FelderaClient`` with a mocked HTTP layer (no real network calls)."""
    c = FelderaClient.__new__(FelderaClient)
    c.http = MagicMock()
    c.http.post.return_value = {"token": "t"}
    return c


@pytest.mark.parametrize("flavor", ["debezium_postgres", "blockchain", "c_hex"])
def test_json_flavor_accepted(client: FelderaClient, flavor: str):
    client.push_to_pipeline("p", "t", "json", {"id": 1}, wait=False, json_flavor=flavor)
    assert client.http.post.call_args.kwargs["params"]["json_flavor"] == flavor


def test_json_flavor_rejected(client: FelderaClient):
    with pytest.raises(ValueError, match="json_flavor"):
        client.push_to_pipeline(
            "p", "t", "json", {"id": 1}, wait=False, json_flavor="bogus"
        )
    client.http.post.assert_not_called()


def test_input_json_accepts_debezium(client: FelderaClient):
    pipeline = Pipeline.__new__(Pipeline)
    pipeline.client = client
    pipeline._inner = MagicMock()
    pipeline._inner.name = "p"
    pipeline.status = MagicMock(return_value=PipelineStatus.RUNNING)
    data = {"payload": {"op": "c", "after": {"id": 1}}}
    pipeline.input_json("t", data, update_format="debezium", wait=False)
    assert client.http.post.call_args.kwargs["params"]["update_format"] == "debezium"


def test_debezium_rejects_none_map_key(client: FelderaClient):
    data = {"payload": {"op": "c", "before": None, "after": {"m": {None: 1}}}}
    with pytest.raises(ValueError, match="NULL"):
        client.push_to_pipeline(
            "p", "t", "json", data, wait=False, update_format="debezium"
        )
    client.http.post.assert_not_called()
