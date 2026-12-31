"""Tests for the helpers that set the table version of Delta Lake input
connectors in the ``manual`` transaction mode:
`Pipeline.set_delta_target_version` and `Pipeline.advance_delta_tables`.
"""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from feldera.pipeline import Pipeline
from feldera.rest.feldera_client import FelderaClient

TRANSACTION = {
    "transaction_id": 7,
    "incarnation_uuid": "0190f0e0-0000-7000-8000-000000000001",
}

ORDERS = ("orders", "orders_delta")
CUSTOMERS = ("customers", "customers_delta")
ITEMS = ("items", "items_delta")


class Refused(Exception):
    """Stands for the error of a connector that refuses a target version."""


def pipeline(answers: dict, fatal_errors: dict | None = None) -> Pipeline:
    """Returns a pipeline named `p` with a mock client.

    :param answers: For each connector, the status that it answers a target
        version with, or the error that it refuses the target version with.
    :param fatal_errors: The fatal error of each connector that has one.
    """

    def command(_pipeline_name, table_name, connector_name, command, idempotent):
        answer = answers[(table_name, connector_name)]
        if isinstance(answer, Exception):
            raise answer
        return {"target_version": command["set_target_version"], "status": answer}

    client = MagicMock(spec=FelderaClient)
    client.start_transaction_response.return_value = TRANSACTION
    client.input_connector_command.side_effect = command

    pipeline = Pipeline(client)
    pipeline._inner = SimpleNamespace(name="p")
    pipeline.input_connector_stats = lambda table_name, connector_name: SimpleNamespace(
        fatal_error=(fatal_errors or {}).get((table_name, connector_name))
    )
    return pipeline


def client_calls(pipeline: Pipeline) -> list[str]:
    """Returns the names of the client methods that `pipeline` called, in order."""
    return [name for name, _args, _kwargs in pipeline.client.mock_calls]


def targets_sent(pipeline: Pipeline) -> list[tuple]:
    """Returns the `(table, connector, target version)` of each command sent."""
    return [
        (call.args[1], call.args[2], call.args[3]["set_target_version"])
        for call in pipeline.client.input_connector_command.call_args_list
    ]


@pytest.mark.parametrize("status,accepted", [("accepted", True), ("unchanged", False)])
def test_set_target_version_sends_a_command_that_is_safe_to_repeat(status, accepted):
    p = pipeline({ORDERS: status})

    assert p.set_delta_target_version(*ORDERS, 42) is accepted

    p.client.input_connector_command.assert_called_once_with(
        "p", *ORDERS, {"set_target_version": 42}, idempotent=True
    )


def test_advance_sets_every_target_version_in_one_transaction():
    p = pipeline({ORDERS: "accepted", CUSTOMERS: "unchanged"})

    p.advance_delta_tables({ORDERS: 42, CUSTOMERS: 17}, timeout_s=30)

    assert client_calls(p) == [
        "start_transaction_response",
        "input_connector_command",
        "input_connector_command",
        "commit_transaction",
    ]
    assert targets_sent(p) == [(*ORDERS, 42), (*CUSTOMERS, 17)]
    # The commit names the transaction that the function started, and waits.
    commit = p.client.commit_transaction.call_args
    assert commit.args == ("p", TRANSACTION["transaction_id"], True, 30)
    assert commit.kwargs["incarnation_uuid"] == TRANSACTION["incarnation_uuid"]


def test_advance_commits_the_transaction_after_a_refusal():
    refusal = Refused("the table has no version 99")
    p = pipeline({ORDERS: "accepted", CUSTOMERS: refusal, ITEMS: "accepted"})

    with pytest.raises(Refused) as raised:
        p.advance_delta_tables({ORDERS: 42, CUSTOMERS: 99, ITEMS: 5})

    assert raised.value is refusal
    # The connector after the refusal gets no target version.
    assert targets_sent(p) == [(*ORDERS, 42), (*CUSTOMERS, 99)]
    assert client_calls(p)[-1] == "commit_transaction"
    p.client.commit_transaction.assert_called_once()


def test_advance_reports_a_connector_that_stopped():
    p = pipeline(
        {ORDERS: "accepted", CUSTOMERS: "accepted"},
        fatal_errors={CUSTOMERS: "error retrieving table version 17"},
    )

    with pytest.raises(RuntimeError) as raised:
        p.advance_delta_tables({ORDERS: 42, CUSTOMERS: 17})

    message = str(raised.value)
    assert "customers.customers_delta: error retrieving table version 17" in message
    assert "orders" not in message
    p.client.commit_transaction.assert_called_once()


def test_advance_without_target_versions_starts_no_transaction():
    p = pipeline({})

    p.advance_delta_tables({})

    assert client_calls(p) == []
