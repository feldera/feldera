"""Tests for GlobalPipelineMetrics.progress_summary(), which lets wait loops
(Pipeline.wait_for_completion, testutils.wait_end_of_input) report whether a
long wait is stalled or just slow."""

from feldera.stats import (
    CommitProgressSummary,
    ConnectorTransactionPhase,
    GlobalPipelineMetrics,
    TransactionInitiators,
)

BASE_METRICS_DICT = {
    "state": "running",
    "incarnation_uuid": "00000000-0000-0000-0000-000000000000",
    "start_time": 0,
    "transaction_status": "NoTransaction",
    "total_processed_records": 42,
    "total_input_records": 100,
}


def test_commit_progress_absent_when_no_transaction():
    metrics = GlobalPipelineMetrics.from_dict(BASE_METRICS_DICT)
    assert metrics.commit_progress is None


def test_commit_progress_parsed_into_object():
    d = {
        **BASE_METRICS_DICT,
        "commit_progress": {
            "completed": 3,
            "in_progress": 2,
            "remaining": 1,
            "in_progress_processed_records": 10,
            "in_progress_total_records": 50,
        },
    }
    metrics = GlobalPipelineMetrics.from_dict(d)
    assert isinstance(metrics.commit_progress, CommitProgressSummary)
    assert metrics.commit_progress.completed == 3
    assert metrics.commit_progress.in_progress_total_records == 50


def test_commit_progress_str_matches_rust_display_format():
    progress = CommitProgressSummary.from_dict(
        {
            "completed": 3,
            "in_progress": 2,
            "remaining": 1,
            "in_progress_processed_records": 10,
            "in_progress_total_records": 50,
        }
    )
    assert str(progress) == (
        "completed: 3 operators, evaluating: 2 operators "
        "[10/50 changes processed], remaining: 1 operators"
    )


def test_progress_summary_falls_back_to_record_counts_outside_transaction():
    metrics = GlobalPipelineMetrics.from_dict(BASE_METRICS_DICT)
    assert metrics.progress_summary() == "42/100 records processed"


def test_progress_summary_prefers_commit_progress_during_transaction():
    d = {
        **BASE_METRICS_DICT,
        "commit_progress": {
            "completed": 0,
            "in_progress": 1,
            "remaining": 7,
            "in_progress_processed_records": 0,
            "in_progress_total_records": 169,
        },
    }
    metrics = GlobalPipelineMetrics.from_dict(d)
    summary = metrics.progress_summary()
    assert "0/169 changes processed" in summary
    assert "records processed" not in summary


def test_transaction_initiators_parses_connector_map():
    initiators = TransactionInitiators.from_dict(
        {
            "transaction_id": 7,
            "initiated_by_api": "Started",
            "initiated_by_connectors": {
                "kafka_in": {"phase": "Started", "label": "batch-1"},
                "delta_in": {"phase": "Committed", "label": None},
            },
        }
    )
    assert initiators.transaction_id == 7
    assert initiators.initiated_by_api == "Started"
    assert isinstance(initiators.initiated_by_connectors, dict)
    assert set(initiators.initiated_by_connectors.keys()) == {"kafka_in", "delta_in"}
    kafka = initiators.initiated_by_connectors["kafka_in"]
    assert isinstance(kafka, ConnectorTransactionPhase)
    assert kafka.phase == "Started"
    assert kafka.label == "batch-1"
    delta = initiators.initiated_by_connectors["delta_in"]
    assert isinstance(delta, ConnectorTransactionPhase)
    assert delta.phase == "Committed"
    assert delta.label is None


def test_transaction_initiators_handles_missing_or_none_connectors():
    assert TransactionInitiators.from_dict({}).initiated_by_connectors is None
    assert (
        TransactionInitiators.from_dict(
            {"initiated_by_connectors": None}
        ).initiated_by_connectors
        is None
    )


def test_global_metrics_parses_transaction_initiators():
    d = {
        **BASE_METRICS_DICT,
        "transaction_initiators": {
            "transaction_id": 3,
            "initiated_by_api": None,
            "initiated_by_connectors": {
                "src": {"phase": "Started", "label": "v1"},
            },
        },
    }
    metrics = GlobalPipelineMetrics.from_dict(d)
    assert isinstance(metrics.transaction_initiators, TransactionInitiators)
    assert metrics.transaction_initiators.transaction_id == 3
    src = metrics.transaction_initiators.initiated_by_connectors["src"]
    assert isinstance(src, ConnectorTransactionPhase)
    assert src.phase == "Started"
