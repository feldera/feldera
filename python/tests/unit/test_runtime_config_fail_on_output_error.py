"""The `fail_on_output_error` setting of :class:`RuntimeConfig` (issue #8310)."""

from feldera.runtime_config import RuntimeConfig


def test_fail_on_output_error_is_sent_when_set():
    assert RuntimeConfig(fail_on_output_error=True).__dict__["fail_on_output_error"]
    assert not RuntimeConfig(fail_on_output_error=False).__dict__[
        "fail_on_output_error"
    ]


def test_fail_on_output_error_is_left_out_when_unset():
    # The server rejects null for a boolean setting.
    assert "fail_on_output_error" not in RuntimeConfig().__dict__


def test_fail_on_output_error_reads_back():
    config = RuntimeConfig.from_dict({"fail_on_output_error": True})
    assert config.fail_on_output_error
