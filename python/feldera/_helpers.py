import json
import math
import uuid

import numpy as np
import pandas as pd
from decimal import Decimal
from datetime import datetime, timedelta
from typing import Mapping, Any


_UNKNOWN: Mapping[str, Any] = {"type": None}


def sql_type_to_pandas_type(sql_type: str):
    """
    Converts a SQL type to a pandas type.
    """

    match sql_type.upper():
        case "UUID":
            return None
        case "BOOLEAN":
            return "boolean"
        case "TINYINT":
            return "Int8"
        case "SMALLINT":
            return "Int16"
        case "INTEGER":
            return "Int32"
        case "BIGINT":
            return "Int64"
        case "REAL":
            return "Float32"
        case "DOUBLE":
            return "Float64"
        case "DECIMAL":
            return None
        case "CHAR":
            return "string"
        case "VARCHAR":
            return "string"
        case "DATE" | "TIMESTAMP":
            # SQL DATE and TIMESTAMP cover years 1 to 9999, with microsecond
            # precision. datetime64[ns] only covers about 1677 to 2262.
            return "datetime64[us]"
        case "TIME" | "INTERVAL":
            return "timedelta64[ns]"
        case "ARRAY":
            return None
        case "NULL":
            return None
        case "BINARY" | "VARBINARY":
            return None
        case "STRUCT" | "MAP":
            return None


def ensure_dataframe_has_columns(df: pd.DataFrame):
    """
    Ensures that the DataFrame has column names set.
    """

    if [v for v in range(df.shape[1])] == list(df.columns):
        raise ValueError(
            """
            DataFrame has no column names set.
            Input DataFrame must have column names set and they must be consistent with the columns in the input table.
            """
        )


def dataframe_from_response(
    buffer: list[list[Mapping[str, Any]]], fields: list[Mapping[str, Any]]
):
    """
    Converts the response from Feldera to a pandas DataFrame.

    :param buffer: A buffer of a list of JSON formatted output of the view you are listening to.
    :param fields: The schema (list of fields) of the view you are listening to.
    """

    pd_schema = {}

    decimal_col = []
    uuid_col = []

    for column in fields:
        column_name = column["name"]
        if not column["case_sensitive"]:
            column_name = column_name.lower()
        if "type" in column["columntype"]:
            column_type = column["columntype"]["type"]
        else:
            # default column type
            column_type = "struct"
        if column_type == "DECIMAL":
            decimal_col.append(column_name)
        elif column_type == "UUID":
            uuid_col.append(column_name)

        pd_schema[column_name] = sql_type_to_pandas_type(column_type)

    data = [
        {**item["insert"], "insert_delete": 1}
        if "insert" in item
        else {**item["delete"], "insert_delete": -1}
        for sublist in buffer
        for item in sublist
    ]

    if len(decimal_col) != 0:
        for datum in data:
            for col in decimal_col:
                if datum[col] is not None:
                    datum[col] = Decimal(datum[col])

    if len(uuid_col) != 0:
        for datum in data:
            for col in uuid_col:
                if datum[col] is not None:
                    datum[col] = uuid.UUID(datum[col])

    df = (
        pd.DataFrame(data)
        if data
        else pd.DataFrame(columns=[*pd_schema, "insert_delete"])
    )
    df = df.astype(pd_schema)

    return df


def chunk_dataframe(df, chunk_size=1000):
    """
    Yield successive n-sized chunks from the given dataframe.
    """

    for i in range(0, len(df), chunk_size):
        yield df.iloc[i : i + chunk_size]


def _field_type(fields: list[Mapping[str, Any]], name: str) -> Mapping[str, Any]:
    """The SQL type of the field that receives the value called `name`."""

    exact = [f for f in fields if f["name"] == name]
    any_case = [f for f in fields if f["name"].lower() == name.lower()]
    # A field of a ROW is its own type: it has no "columntype"
    return next((f.get("columntype", f) for f in exact + any_case), {"type": None})


def _json_value(value: Any, sql_type: Mapping[str, Any]) -> Any:
    """Converts a DataFrame value to the JSON value that the "pandas" flavor reads."""

    # The most common types come first: this runs for every value
    if value is None or isinstance(value, (str, int)):
        return value
    kind = sql_type.get("type", "STRUCT")
    if isinstance(value, (float, Decimal)):
        if isinstance(value, Decimal) and kind not in ("REAL", "DOUBLE"):
            return str(value) if value.is_finite() else None
        value = float(value)
        if not math.isfinite(value):
            return None
        # The pipeline truncates to the scale: 0.7 + 0.1 would become 0.79
        return round(value, max(10, sql_type["scale"])) if kind == "DECIMAL" else value
    if isinstance(value, (list, tuple, set, np.ndarray, pd.Series)):
        element = sql_type.get("component", _UNKNOWN)
        return [_json_value(v, element) for v in value]
    if isinstance(value, Mapping):
        if kind == "STRUCT":
            fields = sql_type["fields"]
            return {k: _json_value(v, _field_type(fields, k)) for k, v in value.items()}
        element = sql_type.get("value", _UNKNOWN)
        return {str(k): _json_value(v, element) for k, v in value.items()}
    if isinstance(value, (bytes, bytearray)):
        return list(value)
    if pd.isna(value):
        return None
    if isinstance(value, (datetime, np.datetime64)):
        time = pd.Timestamp(value)
        # The server reads a DATE from a string
        return str(time.date()) if kind == "DATE" else time.value // 1_000_000
    if isinstance(value, (timedelta, np.timedelta64)):
        span = pd.Timedelta(value)
        if kind == "TIME":
            # The server reads a TIME from a string
            return str(span).removeprefix("0 days ")
        return span.value // 1_000_000
    if isinstance(value, np.generic):
        return _json_value(value.item(), sql_type)
    return str(value)


def _json_column(column: pd.Series, sql_type: Mapping[str, Any]) -> list:
    """Converts a DataFrame column to a list of JSON values."""

    if isinstance(column.dtype, (np.dtype, pd.DatetimeTZDtype)):
        if column.dtype.kind in "iub":
            return column.tolist()
        is_text = sql_type.get("type") in ("DATE", "TIME")
        if column.dtype.kind in "mM" and not is_text:
            millis = column.dt.as_unit("ms")
            return (
                millis.astype("int64")
                .astype(object)
                .where(column.notna(), None)
                .tolist()
            )
    return [_json_value(v, sql_type) for v in column.tolist()]


def dataframe_to_json(df: pd.DataFrame, fields: list[Mapping[str, Any]]) -> str:
    """Converts a DataFrame to a JSON array with one object for each row."""

    names = [str(name) for name in df.columns]
    columns = [
        _json_column(df.iloc[:, i], _field_type(fields, name))
        for i, name in enumerate(names)
    ]
    rows = [dict(zip(names, row)) for row in zip(*columns)]
    return json.dumps(rows, separators=(",", ":"))


def parse_datetime(value: str, field: str) -> datetime:
    """Parse RFC3339-like datetime strings returned by the API."""
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid datetime for '{field}': {value!r}") from exc


def expect_mapping(d: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    """Return required mapping field or raise ValueError."""
    value = d.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"missing or invalid required object field '{key}'")
    return value


def expect_str(d: Mapping[str, Any], key: str) -> str:
    """Return required string field or raise ValueError."""
    value = d.get(key)
    if not isinstance(value, str):
        raise ValueError(f"missing or invalid required string field '{key}'")
    return value


def expect_int(d: Mapping[str, Any], key: str) -> int:
    """Return required integer field or raise ValueError."""
    value = d.get(key)
    if not isinstance(value, int):
        raise ValueError(f"missing or invalid required integer field '{key}'")
    return value


def expect_bool(d: Mapping[str, Any], key: str) -> bool:
    """Return required boolean field or raise ValueError."""
    value = d.get(key)
    if not isinstance(value, bool):
        raise ValueError(f"missing or invalid required boolean field '{key}'")
    return value
