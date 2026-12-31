import json
import unittest
import uuid
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import numpy as np
import pandas as pd

from feldera.pipeline import Pipeline

REAL = {"type": "REAL"}
DOUBLE = {"type": "DOUBLE"}
VARCHAR = {"type": "VARCHAR"}
VARIANT = {"type": "VARIANT"}


def decimal(precision: int, scale: int) -> dict:
    return {"type": "DECIMAL", "precision": precision, "scale": scale}


def array(component: dict) -> dict:
    return {"type": "ARRAY", "component": component}


def row(**fields: dict) -> dict:
    """As in the output of the compiler: the type of a ROW has no "type", and
    its fields have no "columntype"."""
    return {"fields": [{"name": name, **kind} for name, kind in fields.items()]}


def field(name: str, sql_type: dict) -> dict:
    return {"name": name, "case_sensitive": False, "columntype": sql_type}


def pushed_text(df: pd.DataFrame, fields: list) -> str:
    """The JSON text that `input_pandas` sends for a DataFrame of at most 1,000 rows."""
    client = Mock()
    pipeline = Pipeline(client)
    pipeline._inner = client.get_pipeline.return_value = SimpleNamespace(
        name="p",
        deployment_status="Running",
        tables=[SimpleNamespace(name="t", fields=fields)],
    )
    pipeline.input_pandas("t", df)
    return client.push_to_pipeline.call_args.args[3]


class TestInputPandasNumbers(unittest.TestCase):
    """`input_pandas` sends the digits that the columns of the table can store."""

    def rows(self, values, sql_type: dict, name: str = "x") -> list:
        """The values that the pipeline receives for a column."""
        text = pushed_text(pd.DataFrame({name: values}), [field("x", sql_type)])
        return [row[name] for row in json.loads(text)]

    def test_double(self):
        values = [1e-12, 0.12345678901234, 0.1 + 0.2, 5e-324, -1.7976931348623157e308]
        for column in (values, pd.array(values, dtype="Float64")):
            assert self.rows(column, DOUBLE) == values
        assert self.rows(values, DOUBLE, name="X") == values

    def test_real(self):
        values = np.array([0.1, 1e-12], dtype="float32")
        assert [np.float32(x) for x in self.rows(values, REAL)] == list(values)

    def test_decimal(self):
        values = [Decimal("12345678901234567.89"), Decimal("1E-12"), None]
        received = self.rows(values, decimal(38, 12))
        assert [x and Decimal(x) for x in received] == values
        # The server does not accept a string for a DOUBLE
        assert self.rows([Decimal("0.123456789012")], DOUBLE) == [0.123456789012]

    def test_float_in_decimal_column(self):
        """The server truncates, so 0.7999999999999999 would become 0.79."""
        values = [0.7 + 0.1, 1.15 * 100, 2.679]
        for sql_type in (decimal(10, 2), decimal(38, 12)):
            assert self.rows(values, sql_type) == [0.8, 115.0, 2.679]
            assert self.rows([values], array(sql_type)) == [[0.8, 115.0, 2.679]]
        assert self.rows([1e-12], decimal(38, 12)) == [1e-12]

    def test_nested(self):
        point = row(a=DOUBLE, b=array(DOUBLE))
        dictionary = {"type": "MAP", "key": VARCHAR, "value": DOUBLE}
        for value, sql_type, expected in (
            ([1e-12, None], array(DOUBLE), [1e-12, None]),
            ((0.1 + 0.2, 1), array(DOUBLE), [0.1 + 0.2, 1]),
            (np.array([[1e-12]]), array(array(DOUBLE)), [[1e-12]]),
            ({"A": 1e-12, "b": [0.1 + 0.2]}, point, {"A": 1e-12, "b": [0.1 + 0.2]}),
            ({"p": {"a": 1e-12}}, row(p=point), {"p": {"a": 1e-12}}),
            ({"é": 1e-12}, dictionary, {"é": 1e-12}),
        ):
            assert self.rows([value], sql_type) == [expected]

    def test_variant(self):
        """The server reads the text of a string in a VARIANT column as JSON."""
        values = [1e-12, Decimal("1E-12"), '{"a": 1}']
        assert self.rows(values, VARIANT) == [1e-12, "1E-12", '{"a": 1}']

    def test_not_finite(self):
        values = [float("nan"), float("inf"), float("-inf"), 1.5]
        for sql_type in (DOUBLE, decimal(10, 2)):
            assert self.rows(values, sql_type) == [None, None, None, 1.5]
        assert self.rows([Decimal("1E400"), Decimal("1.5")], DOUBLE) == [None, 1.5]

    def test_map_keys_with_same_text(self):
        """Two keys that become the same JSON key do not shift the other values."""
        dictionary = {"type": "MAP", "key": VARCHAR, "value": DOUBLE}
        [received] = self.rows([{1: 0.1, "1": 0.2, "z": 0.3}], dictionary)
        assert received == {"1": 0.2, "z": 0.3}

    def test_date_and_timestamp(self):
        """The server reads a DATE from a string and a TIMESTAMP from milliseconds."""
        times = [datetime(2024, 1, 2, 3, 4, 5), None]
        # `dataframe_from_response` returns datetime64[us] columns
        for unit in ("ns", "us"):
            column = pd.Series(times, dtype=f"datetime64[{unit}]")
            assert self.rows(column, {"type": "TIMESTAMP"}) == [1704164645000, None]
            assert self.rows(column, {"type": "DATE"}) == ["2024-01-02", None]
        dates = [date(2024, 1, 2), None]
        for values in (dates, pd.Series(times, dtype=object)):
            assert self.rows(values, {"type": "DATE"}) == ["2024-01-02", None]
        assert self.rows([dates], array({"type": "DATE"})) == [["2024-01-02", None]]

    def test_time(self):
        """The server reads a TIME from a string."""
        spans = [timedelta(hours=1, minutes=2, seconds=3, microseconds=4), None]
        expected = ["01:02:03.000004", None]
        # `dataframe_from_response` returns timedelta64[ns] columns
        for column in (
            pd.Series(spans, dtype="timedelta64[ns]"),
            pd.Series(spans, dtype=object),
            [time(1, 2, 3, 4), None],
        ):
            assert self.rows(column, {"type": "TIME"}) == expected
        assert self.rows([spans], array({"type": "TIME"})) == [expected]
        nanoseconds = pd.to_timedelta([0, 1], unit="ns")
        received = self.rows(nanoseconds, {"type": "TIME"})
        assert received == ["00:00:00", "00:00:00.000000001"]
        # The server rejects a TIME that is not between 0 and 24 hours
        [received] = self.rows([timedelta(hours=25)], {"type": "TIME"})
        assert received == "1 days 01:00:00"

    def test_uuid_and_binary(self):
        text = "00000000-0000-0000-0000-000000000005"
        assert self.rows([uuid.UUID(text)], {"type": "UUID"}) == [text]
        assert self.rows([b"\x01\xff"], {"type": "VARBINARY"}) == [[1, 255]]

    def test_other_types(self):
        """The values of the other columns are those of `DataFrame.to_json`."""
        columns = {
            "i": ("BIGINT", [2**63 - 1, -1]),
            "n": ("BIGINT", pd.array([1, None], dtype="Int64")),
            "b": ("BOOLEAN", [True, False]),
            "s": ("VARCHAR", ['"/é\n', None]),
            "d": ("VARCHAR", [Decimal("1.10"), None]),
            "t": ("TIMESTAMP", pd.to_datetime(["2024-01-01 00:00:00.123", None])),
        }
        df = pd.DataFrame({name: values for name, (_, values) in columns.items()})
        fields = [field(name, {"type": kind}) for name, (kind, _) in columns.items()]
        expected = json.loads(df.to_json(orient="records", date_format="epoch"))
        # pandas 2 sends a number, which the server rejects for a VARCHAR
        expected[0]["d"] = "1.10"
        assert json.loads(pushed_text(df, fields)) == expected
        # A DOUBLE column does not change the values of the other columns
        df["f"] = [1e-12, 2.0]
        received = json.loads(pushed_text(df, fields + [field("f", DOUBLE)]))
        assert [row.pop("f") for row in received] == [1e-12, 2.0]
        assert received == expected


if __name__ == "__main__":
    unittest.main()
