"""The aggtest harness accepts doubles a few ulps apart and compares everything else exactly."""

import math

import pytest

from tests.runtime_aggtest.aggtst_base import (
    MAX_FLOAT_ULPS,
    View,
    rows_match,
    values_match,
)


def doubles_after(x: float, count: int) -> float:
    for _ in range(count):
        x = math.nextafter(x, math.inf)
    return x


@pytest.mark.parametrize(
    "received, expected",
    [
        # SECH(1) cast to VARCHAR, from two glibc releases.
        ("0.00024681960441430155", "0.0002468196044143015"),
        (doubles_after(1.5, MAX_FLOAT_ULPS), 1.5),
        (repr(doubles_after(-2.0, MAX_FLOAT_ULPS)), "-2.0"),
        ("-0.0", "0.0"),
        ({"a": ["0.00024681960441430155", 7]}, {"a": ["0.0002468196044143015", 7]}),
    ],
)
def test_doubles_within_tolerance_match(received, expected):
    assert values_match(received, expected)


@pytest.mark.parametrize(
    "received, expected",
    [
        (doubles_after(1.5, MAX_FLOAT_ULPS + 1), 1.5),
        (repr(doubles_after(1.5, MAX_FLOAT_ULPS + 1)), "1.5"),
        ("94", "93"),
        # Integers and DECIMALs beyond a double's precision compare exactly.
        ("9223372036854775807", "9223372036854775806"),
        ("1234567890.1234567891", "1234567890.1234567892"),
        ("0.0002468196044143015", 0.0002468196044143015),
        (["1.5", "2.5"], ("1.5", "2.5")),
    ],
)
def test_other_differences_do_not_match(received, expected):
    assert not values_match(received, expected)


def test_rows_pair_one_to_one():
    expected = [{"x": "1.0"}, {"x": "1.0"}]
    assert not rows_match([{"x": "1.0"}, {"x": "2.0"}], expected)
    assert not rows_match([{"x": "1.0"}], expected)
    assert rows_match([{"x": "1.0000000000000002"}, {"x": "1.0"}], expected)


def test_assert_result_accepts_one_ulp_and_rejects_more():
    view = View("CREATE MATERIALIZED VIEW v AS SELECT 1 AS x", [])
    expected = [{"id": 0, "y": "0.0002468196044143015"}]
    view.assert_result([{"id": 0, "y": "0.00024681960441430155"}], expected, "v")
    too_far = repr(doubles_after(0.0002468196044143015, MAX_FLOAT_ULPS + 1))
    with pytest.raises(AssertionError):
        view.assert_result([{"id": 0, "y": too_far}], expected, "v")
