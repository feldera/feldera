import gzip
import io
import json
import os
import pathlib
import tempfile
import threading
import time
import unittest
import zipfile

import pandas as pd
import pytest

from feldera import Pipeline
from feldera.enums import CompletionTokenStatus, PipelineFieldSelector, PipelineStatus
from feldera.rest.errors import FelderaAPIError
from feldera.runtime_config import RuntimeConfig
from tests import TEST_CLIENT, enterprise_only
from tests.shared_test_pipeline import SharedTestPipeline
from tests.platform.helper import http_request, API_PREFIX
from feldera.testutils import (
    FELDERA_TEST_NUM_WORKERS,
    FELDERA_TEST_NUM_HOSTS,
)
from .helper import (
    wait_for_condition,
    wait_for_records,
    wait_for_pipeline_reachable,
)


def without_live_values(profile):
    """The circuit profile without what changes while the pipeline is idle: the
    times, the percentages, which can be shares of a time, and the memory use of
    each host."""
    if isinstance(profile, list):
        return [without_live_values(value) for value in profile]
    if not isinstance(profile, dict):
        return profile
    if profile.get("type") in ("duration", "percent"):
        return {"type": profile["type"]}
    return {
        key: without_live_values(value)
        for key, value in profile.items()
        if key != "memory_used_bytes"
    }


class TestPipeline(SharedTestPipeline):
    result = None

    def test_create_pipeline(self):
        """
        CREATE TABLE tbl(id INT) WITH ('materialized' = 'true', 'connectors' = '[{
            "name": "d1",
            "paused": true,
            "transport": {
                "name": "datagen",
                "config": {
                    "plan": [{
                        "limit": 10,
                        "rate": 1
                    }]
                }
            }

        }]');
        CREATE MATERIALIZED VIEW v0 AS SELECT * FROM tbl;
        CREATE MATERIALIZED VIEW "V0" AS SELECT * FROM tbl WHERE id % 2 <> 0;
        CREATE MATERIALIZED VIEW "DATE" AS SELECT * FROM tbl WHERE id % 2 = 0;
        """
        pass

    def __test_push_to_pipeline(self, data, format, array):
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(
            pipeline_name=self.pipeline.name,
            table_name="tbl",
            format=format,
            array=array,
            data=data,
        )

    def test_push_to_pipeline_json(self):
        data = [
            {"id": 1},
            {"id": 2},
            {"id": 3},
        ]
        self.__test_push_to_pipeline(data, format="json", array=True)

    def test_push_to_pipeline_csv0(self):
        data = "1\n2\n"
        self.__test_push_to_pipeline(data, format="csv", array=False)

    def test_list_pipelines(self):
        pipelines = TEST_CLIENT.pipelines()
        assert len(pipelines) > 0
        assert self.pipeline.name in [p.name for p in pipelines]

    def test_get_pipeline(self):
        p = TEST_CLIENT.get_pipeline(self.pipeline.name, PipelineFieldSelector.ALL)
        assert self.pipeline.name == p.name

    def test_wait_for_condition(self):
        self.pipeline.start(wait=False)
        self.pipeline.wait_for_condition(
            "pipeline is running",
            lambda p: p.status() == PipelineStatus.RUNNING,
            timeout_s=120,
            poll_interval_s=1,
        )
        self.assertEqual(self.pipeline.status(), PipelineStatus.RUNNING)

    def test_wait_for_condition_timeout(self):
        with self.assertRaisesRegex(TimeoutError, "pipeline is running"):
            self.pipeline.wait_for_condition(
                "pipeline is running",
                lambda p: p.status() == PipelineStatus.RUNNING,
                timeout_s=0.1,
                poll_interval_s=0.01,
            )

    def test_wait_for_condition_without_timeout(self):
        statuses = []

        def read_status_twice(pipeline):
            statuses.append(pipeline.status())
            return len(statuses) == 2

        self.pipeline.wait_for_condition(
            "two status readings", read_status_twice, timeout_s=None
        )
        self.assertEqual(statuses, [PipelineStatus.STOPPED, PipelineStatus.STOPPED])

    def test_get_pipeline_config(self):
        config = TEST_CLIENT.get_runtime_config(self.pipeline.name)
        assert config is not None

    def test_get_pipeline_stats(self):
        self.pipeline.start()
        stats = TEST_CLIENT.get_pipeline_stats(self.pipeline.name)
        assert stats is not None
        assert stats.get("global_metrics") is not None
        assert stats.get("inputs") is not None
        assert stats.get("outputs") is not None

    def test_start_compaction(self):
        self.pipeline.start()
        self.pipeline.input_json("tbl", [{"id": 1}, {"id": 2}])

        before = list(self.pipeline.query("SELECT COUNT(*) AS num_rows FROM v0"))
        self.pipeline.start_compaction()
        self.pipeline.start_compaction()
        after = list(self.pipeline.query("SELECT COUNT(*) AS num_rows FROM v0"))

        assert after == before

    def test_case_sensitive_views_listen(self):
        self.pipeline.start_paused()

        all_stream = self.pipeline.listen("v0")
        odd_stream = self.pipeline.listen("V0")
        even_stream = self.pipeline.listen("DATE")

        self.pipeline.resume()
        self.pipeline.input_json("tbl", [{"id": i} for i in range(10)])

        expected_all = list(self.pipeline.query("select * from v0"))
        expected_odd = list(self.pipeline.query('select * from "V0"'))
        expected_even = list(self.pipeline.query('select * from "DATE"'))

        wait_for_records(all_stream, len(expected_all))
        wait_for_records(odd_stream, len(expected_odd))
        wait_for_records(even_stream, len(expected_even))

        all = all_stream.to_dict()
        odd = odd_stream.to_dict()
        even = even_stream.to_dict()

        def extract_ids(x):
            return sorted(i["id"] for i in x)

        assert extract_ids(all) == extract_ids(expected_all)
        assert extract_ids(odd) == extract_ids(expected_odd)
        assert extract_ids(even) == extract_ids(expected_even)

    def test_adhoc_query_text(self):
        data = "1\n2\n"
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(self.pipeline.name, "tbl", "csv", data)
        resp = TEST_CLIENT.query_as_text(
            self.pipeline.name, "SELECT * FROM tbl ORDER BY id"
        )
        expected = [
            """+----+
| id |
+----+
| 1  |
| 2  |
+----+"""
        ]

        got = "\n".join(resp)
        assert got in expected

    def test_adhoc_query_hash(self):
        data = "1\n2\n"
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(self.pipeline.name, "tbl", "csv", data)
        resp = TEST_CLIENT.query_as_hash(
            self.pipeline.name, "SELECT * FROM tbl ORDER BY id"
        )
        assert (
            resp == "EAA17D83271D48F5B0A2871210F102DAF5A0FC6F3CB8367FB757BBA6B0378086"
        )

    def test_adhoc_query_parquet(self):
        data = "1\n2\n"
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(self.pipeline.name, "tbl", "csv", data)
        file = self.pipeline.name.split("-")[0]
        TEST_CLIENT.query_as_parquet(self.pipeline.name, "SELECT * FROM tbl", file)
        path = pathlib.Path(file + ".parquet")
        assert path.stat().st_size > 0
        os.remove(path)

    def test_adhoc_query_json(self):
        data = "1\n2\n"
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(self.pipeline.name, "tbl", "csv", data)
        resp = TEST_CLIENT.query_as_json(self.pipeline.name, "SELECT * FROM tbl")
        expected = [{"id": 2}, {"id": 1}]
        got = list(resp)
        self.assertCountEqual(got, expected)

    def test_adhoc_query_arrow(self):
        import pyarrow as pa

        data = "1\n2\n"
        self.pipeline.start()
        TEST_CLIENT.push_to_pipeline(self.pipeline.name, "tbl", "csv", data)

        expected_rows = list(
            TEST_CLIENT.query_as_json(
                self.pipeline.name,
                "SELECT * FROM tbl ORDER BY id",
            )
        )
        expected_ids = [row["id"] for row in expected_rows]

        batches_client = list(
            TEST_CLIENT.query_as_arrow(
                self.pipeline.name,
                "SELECT * FROM tbl ORDER BY id",
            )
        )
        table_client = pa.Table.from_batches(batches_client)
        assert table_client.column("id").to_pylist() == expected_ids

        batches_pipeline = list(
            self.pipeline.query_arrow("SELECT * FROM tbl ORDER BY id")
        )
        table_pipeline = pa.Table.from_batches(batches_pipeline)
        assert table_pipeline.column("id").to_pylist() == expected_ids

    def test_adhoc_json_functions(self):
        """
        CREATE TABLE json_docs (id INT NOT NULL, doc VARIANT) WITH ('materialized' = 'true');
        """
        self.pipeline.start()
        self.pipeline.input_json(
            "json_docs",
            [
                {"id": 1, "doc": {"name": "Bob", "scores": [8, 10], "active": True}},
                {
                    "id": 2,
                    "doc": {
                        "name": "Ann",
                        "scores": [3],
                        "address": {"city": "Berlin"},
                    },
                },
                {"id": 3, "doc": None},
            ],
        )

        # A bare VARIANT column comes back as a JSON-encoded string.
        got = list(self.pipeline.query("SELECT doc FROM json_docs WHERE id = 1"))
        assert json.loads(got[0]["doc"]) == {
            "name": "Bob",
            "scores": [8, 10],
            "active": True,
        }

        got = list(
            self.pipeline.query(
                "SELECT id, json_get_str(doc, 'name') AS name,"
                " json_get_int(doc, 'scores', 1) AS second_score"
                " FROM json_docs ORDER BY id"
            )
        )
        assert got == [
            {"id": 1, "name": "Bob", "second_score": 10},
            {"id": 2, "name": "Ann", "second_score": None},
            {"id": 3, "name": None, "second_score": None},
        ]

        # Nested paths mix object keys and array indexes.
        got = list(
            self.pipeline.query(
                "SELECT json_get_str(doc, 'address', 'city') AS city"
                " FROM json_docs WHERE id = 2"
            )
        )
        assert got == [{"city": "Berlin"}]

        # JSON predicates filter on document contents.
        got = list(
            self.pipeline.query(
                "SELECT id FROM json_docs WHERE json_contains(doc, 'address')"
            )
        )
        assert got == [{"id": 2}]
        got = list(
            self.pipeline.query(
                "SELECT id FROM json_docs WHERE json_get_bool(doc, 'active') = TRUE"
            )
        )
        assert got == [{"id": 1}]

        got = list(
            self.pipeline.query(
                "SELECT doc->>'name' AS name,"
                " CAST(json_get(doc, 'scores', 0) AS BIGINT) AS first_score"
                " FROM json_docs WHERE id = 1"
            )
        )
        assert got == [{"name": "Bob", "first_score": 8}]
        self.pipeline.stop(force=True)

    def test_local(self):
        """
        CREATE TABLE students (
            name STRING,
            id INT
        );
        CREATE TABLE grades (
            student_id INT,
            science INT,
            maths INT,
            art INT
        );
        CREATE MATERIALIZED VIEW average_scores AS
            SELECT name, ((science + maths + art) / 3) as average
            FROM students JOIN grades on id = student_id
            ORDER BY average DESC;
        """
        df_students = pd.read_csv("tests/assets/students.csv")
        df_grades = pd.read_csv("tests/assets/grades.csv")
        self.pipeline.start_paused()
        out = self.pipeline.listen("average_scores")
        self.pipeline.resume()
        self.pipeline.input_pandas("students", df_students)
        self.pipeline.input_pandas("grades", df_grades)
        wait_for_records(out, 100)
        df = out.to_pandas()
        assert df.shape[0] == 100
        self.pipeline.stop(force=True)

    def test_local_listen_after_start(self):
        df_students = pd.read_csv("tests/assets/students.csv")
        df_grades = pd.read_csv("tests/assets/grades.csv")
        self.pipeline.start()
        out = self.pipeline.listen("average_scores")
        self.pipeline.input_pandas("students", df_students)
        self.pipeline.input_pandas("grades", df_grades)
        wait_for_records(out, 100)
        df = out.to_pandas()
        assert df.shape[0] == 100
        self.pipeline.stop(force=True)

    def test_listen_null_strings(self):
        """
        CREATE TABLE nullable_strings (
            id INT NOT NULL,
            n INT,
            s VARCHAR,
            c CHAR(4)
        );
        CREATE MATERIALIZED VIEW nullable_strings_view AS
            SELECT * FROM nullable_strings;
        """
        self.pipeline.start()
        out = self.pipeline.listen("nullable_strings_view")
        self.pipeline.input_json(
            "nullable_strings",
            [
                {"id": 1, "n": None, "s": None, "c": None},
                {"id": 2, "n": 0, "s": "None", "c": "None"},
                {"id": 3, "n": 3, "s": "a", "c": "a"},
            ],
        )
        wait_for_records(out, 3)
        rows = sorted(out.to_dict(), key=lambda row: row["id"])
        assert rows == [
            {"id": 1, "n": None, "s": None, "c": None, "insert_delete": 1},
            {"id": 2, "n": 0, "s": "None", "c": "None", "insert_delete": 1},
            {"id": 3, "n": 3, "s": "a", "c": "a", "insert_delete": 1},
        ]
        self.pipeline.stop(force=True)

    def test_foreach_chunk(self):
        received_rows = 0
        lock = threading.Lock()
        done = threading.Event()

        def callback(df: pd.DataFrame, seq_no: int):
            nonlocal received_rows
            print(f"\nSeq No: {seq_no}, DF size: {df.shape[0]}\n")
            with lock:
                received_rows += len(df)
                if received_rows >= 100:
                    done.set()

        df_students = pd.read_csv("tests/assets/students.csv")
        df_grades = pd.read_csv("tests/assets/grades.csv")
        self.pipeline.start_paused()
        self.pipeline.foreach_chunk("average_scores", callback)
        self.pipeline.resume()
        self.pipeline.input_pandas("students", df_students)
        self.pipeline.input_pandas("grades", df_grades)
        self.assertTrue(
            done.wait(timeout=60.0),
            f"timed out waiting for 100 average_scores rows in foreach_chunk; received {received_rows}",
        )
        self.pipeline.stop(force=True)

    def test_df_without_columns(self):
        df = pd.DataFrame([(1, "a"), (2, "b"), (3, "c")])
        self.pipeline.start()
        with self.assertRaises(ValueError):
            self.pipeline.input_pandas("students", df)
        self.pipeline.stop(force=True)

    def test_variant(self):
        """
        -- Ingest JSON as string; output it as VARIANT.
        CREATE TABLE json_table (json VARCHAR) with ('materialized' = 'true');
        CREATE MATERIALIZED VIEW json_view AS SELECT PARSE_JSON(json) AS json FROM json_table;
        CREATE MATERIALIZED VIEW json_string_view AS SELECT TO_JSON(json) AS json FROM json_view;

        CREATE MATERIALIZED VIEW average_view AS SELECT
        CAST(json['name'] AS VARCHAR) as name,
        ((CAST(json['scores'][1] AS DECIMAL(8, 2)) + CAST(json['scores'][2] AS DECIMAL(8, 2))) / 2) as average
        FROM json_view;

        -- Ingest JSON as variant; extract strongly typed columns from it.
        CREATE TABLE variant_table(val VARIANT) with ('materialized' = 'true');

        CREATE MATERIALIZED VIEW typed_view AS SELECT
            CAST(val['name'] AS VARCHAR) as name,
            CAST(val['scores'] AS DECIMAL ARRAY) as scores
        FROM variant_table;
        """
        from decimal import Decimal

        # Input as JSON strings
        input_strings = [
            {"json": '{"name":"Bob","scores":[8,10]}'},
            {"json": '{"name":"Dunce","scores":[3,4]}'},
            {"json": '{"name":"John","scores":[9,10]}'},
        ]

        # Input as VARIANT
        input_json = [
            {"val": {"name": "Bob", "scores": [8, 10]}},
            {"val": {"name": "Dunce", "scores": [3, 4]}},
            {"val": {"name": "John", "scores": [9, 10]}},
        ]

        # Expected outputs
        expected_strings = [{**j, "insert_delete": 1} for j in input_strings]
        expected_average = [
            {"name": "Bob", "average": Decimal(9)},
            {"name": "Dunce", "average": Decimal(3.5)},
            {"name": "John", "average": Decimal(9.5)},
        ]
        for datum in expected_average:
            datum["insert_delete"] = 1  # Add insert_delete marker
        expected_typed = [
            {"name": "Bob", "scores": [8, 10]},
            {"name": "Dunce", "scores": [3, 4]},
            {"name": "John", "scores": [9, 10]},
        ]
        for datum in expected_typed:
            datum["insert_delete"] = 1
        expected_variant = [
            {"json": {"name": "Bob", "scores": [8, 10]}, "insert_delete": 1},
            {"json": {"name": "Dunce", "scores": [3, 4]}, "insert_delete": 1},
            {"json": {"name": "John", "scores": [9, 10]}, "insert_delete": 1},
        ]
        # Set up listeners for all output views
        self.pipeline.start_paused()
        variant_out = self.pipeline.listen("json_view")
        json_out = self.pipeline.listen("json_string_view")
        average_out = self.pipeline.listen("average_view")
        typed_out = self.pipeline.listen("typed_view")
        self.pipeline.resume()

        # Feed JSON as strings, receive output from `average_view` and `json_view`
        self.pipeline.input_json("json_table", input_strings)

        wait_for_records(average_out, len(expected_average))
        wait_for_records(variant_out, len(expected_variant))
        wait_for_records(json_out, len(expected_strings))
        # Outputs may arrive in any order, so compare ignoring order.
        self.assertCountEqual(expected_average, average_out.to_dict())
        self.assertCountEqual(expected_variant, variant_out.to_dict())
        self.assertCountEqual(expected_strings, json_out.to_dict())

        # Feed VARIANT, read strongly typed columns. Since output columns have the same
        # shape as inputs, output and input should be identical.
        self.pipeline.input_json("variant_table", input_json)
        wait_for_records(typed_out, len(expected_typed))
        self.assertCountEqual(expected_typed, typed_out.to_dict())
        self.pipeline.stop(True)

    def test_issue2142(self):
        self.pipeline.start_paused()
        data = [{"id": None}, {"id": 1}]
        out = self.pipeline.listen("v0")
        self.pipeline.resume()
        self.pipeline.input_json("tbl", data=data)
        wait_for_records(out, len(data))
        out_data = out.to_dict()
        expected = []
        for d in data:
            row = dict(d)
            row["insert_delete"] = 1
            expected.append(row)
        assert out_data == expected
        self.pipeline.stop(force=True)

    def test_failed_pipeline_stop(self):
        """
        CREATE VIEW id_plus_one AS SELECT id + 1 FROM tbl;
        """

        self.pipeline.start()
        data = [{"id": 2147483647}]
        self.pipeline.input_json("tbl", data, wait=False)
        wait_for_condition(
            "pipeline stops with deployment error after worker panic",
            lambda: (
                self.pipeline.status() == PipelineStatus.STOPPED
                and len(self.pipeline.deployment_error()) > 0
            ),
            # Panic -> pod exit -> runner notices -> status transition takes
            # longer on a fresh k8s install than on a warm instance, and a
            # brief Kubernetes API server outage can delay the runner from
            # detecting the pod exit and updating the status by over a minute.
            timeout_s=180.0,
            poll_interval_s=1.0,
        )
        self.pipeline.stop(force=True)

    def test_adhoc_execute(self):
        self.pipeline.start()
        self.pipeline.execute("INSERT INTO tbl VALUES (1), (2);", wait=True)
        resp = self.pipeline.query("SELECT * FROM tbl;")
        got = list(resp)
        expected = [{"id": 1}, {"id": 2}]
        self.pipeline.stop(force=True)
        self.assertCountEqual(got, expected)

    def test_input_json0(self):
        data = {"insert": {"id": 1}}
        self.pipeline.start_paused()
        out = self.pipeline.listen("v0")
        self.pipeline.resume()
        self.pipeline.input_json("tbl", data, update_format="insert_delete")
        wait_for_records(out, 1)
        out_data = out.to_dict()
        expected = [dict(data["insert"], insert_delete=1)]
        assert out_data == expected
        self.pipeline.stop(force=True)

    def test_input_json1(self):
        data = [{"id": 1}, {"id": 2}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v0")
        self.pipeline.resume()
        self.pipeline.input_json("tbl", data)
        wait_for_records(out, len(data))
        out_data = out.to_dict()
        expected = [dict(row, insert_delete=1) for row in data]
        assert out_data == expected
        self.pipeline.stop(force=True)

    @enterprise_only
    def test_suspend(self):
        data = {"insert": {"id": 1}}
        self.pipeline.start_paused()
        out = self.pipeline.listen("v0")
        self.pipeline.resume()
        self.pipeline.input_json("tbl", data, update_format="insert_delete")
        wait_for_records(out, 1)
        out_data = out.to_dict()
        expected = [dict(data["insert"], insert_delete=1)]
        assert out_data == expected
        self.pipeline.stop(force=False)

    def test_timestamp_pandas(self):
        """
        CREATE TABLE tbl_timestamp (
            id INT,
            name STRING,
            birthdate TIMESTAMP
        );
        CREATE VIEW v_timestamp AS SELECT * FROM tbl_timestamp;
        """
        df = pd.DataFrame(
            {
                "id": [1, 2, 3],
                "name": ["a", "b", "c"],
                "birthdate": [
                    pd.Timestamp.now(),
                    pd.Timestamp.now(),
                    pd.Timestamp.now(),
                ],
            }
        )
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_timestamp")
        self.pipeline.resume()
        self.pipeline.input_pandas("tbl_timestamp", df)
        wait_for_records(out, 3)
        df_out = out.to_pandas()
        assert df_out.shape[0] == 3
        self.pipeline.stop(force=True)

    def test_pandas_binary(self):
        """
        CREATE TABLE tbl_binary (c1 VARBINARY);
        CREATE VIEW v_binary AS SELECT SUBSTRING(c1 FROM 2) as c1 FROM tbl_binary;
        """
        data = [{"c1": [12, 34, 56]}]
        expected_data = [{"c1": [34, 56], "insert_delete": 1}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_binary")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_binary", data=data)
        wait_for_records(out, len(expected_data))
        got = out.to_dict()
        assert expected_data == got
        self.pipeline.stop(force=True)

    def test_pandas_decimal(self):
        """
        CREATE TABLE tbl_decimal (c1 DECIMAL(5, 2));
        CREATE VIEW v_decimal AS SELECT c1 + 2.75::DECIMAL(5, 2) as c1 FROM tbl_decimal;
        """
        from decimal import Decimal

        data = [{"c1": 2.25}]
        expected = [{"c1": Decimal("5.00"), "insert_delete": 1}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_decimal")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_decimal", data=data)
        wait_for_records(out, len(expected))
        got = out.to_dict()
        assert expected == got
        self.pipeline.stop(force=True)

    def test_pandas_array(self):
        """
        CREATE TABLE tbl_array (c1 INT ARRAY);
        CREATE VIEW v_array AS SELECT c1 FROM tbl_array;
        """
        data = [{"c1": [1, 2, 3]}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_array")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_array", data=data)
        wait_for_records(out, len(data))
        got = out.to_dict()
        expected = [{"c1": [1, 2, 3], "insert_delete": 1}]
        assert got == expected
        self.pipeline.stop(force=True)

    def test_pandas_struct(self):
        """
        CREATE TYPE s_struct AS (
            f1 INT,
            f2 STRING
        );
        CREATE TABLE tbl_struct (c1 s_struct);
        CREATE VIEW v_struct AS SELECT c1 FROM tbl_struct;
        """
        data = [{"c1": {"f1": 1, "f2": "a"}}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_struct")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_struct", data)
        wait_for_records(out, len(data))
        got = out.to_dict()
        expected = [{"c1": {"f1": 1, "f2": "a"}, "insert_delete": 1}]
        assert got == expected
        self.pipeline.stop(force=True)

    def test_pandas_date_time_timestamp(self):
        """
        CREATE TABLE tbl_datetime (c1 DATE, c2 TIME, c3 TIMESTAMP);
        CREATE VIEW v_datetime AS SELECT c1, c2, c3 FROM tbl_datetime;
        """
        from pandas import Timedelta, Timestamp

        data = [{"c1": "2022-01-01", "c2": "12:00:00", "c3": "2022-01-01 12:00:00"}]
        expected = [
            {
                "c1": Timestamp("2022-01-01 00:00:00"),
                "c2": Timedelta("0 days 12:00:00"),
                "c3": Timestamp("2022-01-01 12:00:00"),
                "insert_delete": 1,
            }
        ]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_datetime")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_datetime", data)
        wait_for_records(out, len(expected))
        got = out.to_dict()
        assert expected == got
        self.pipeline.stop(force=True)

    def test_pandas_simple(self):
        """
        CREATE TABLE tbl_simple (
            c0 BOOLEAN, c1 TINYINT, c2 SMALLINT, c3 INT, c4 BIGINT, c5 REAL, c6 DOUBLE, c7 VARCHAR, c8 CHAR
        );
        CREATE VIEW v_simple AS SELECT * FROM tbl_simple;
        """
        data = [
            {
                "c0": True,
                "c1": 1,
                "c2": 2,
                "c3": 3,
                "c4": 4,
                "c5": 5.0,
                "c6": 6.0,
                "c7": "seven",
                "c8": "c",
            }
        ]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_simple")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_simple", data)
        wait_for_records(out, len(data))
        got = out.to_dict()
        expected = []
        for d in data:
            row = dict(d)
            row["insert_delete"] = 1
            expected.append(row)
        assert got == expected
        self.pipeline.stop(force=True)

    def test_pandas_map(self):
        """
        CREATE TABLE tbl_map (c1 MAP<STRING, INT>);
        CREATE VIEW v_map AS SELECT c1 FROM tbl_map;
        """
        data = [{"c1": {"a": 1, "b": 2}}]
        expected = [{"c1": {"a": 1, "b": 2}, "insert_delete": 1}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_map")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_map", data)
        wait_for_records(out, len(expected))
        got = out.to_dict()
        assert expected == got
        self.pipeline.stop(force=True)

        # Second round: single dict
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_map")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_map", {"c1": {"a": 1, "b": 2}})
        wait_for_records(out, len(expected))
        got = out.to_dict()
        assert expected == got
        self.pipeline.stop(force=True)

    def test_input_pandas_types(self):
        """
        CREATE TABLE tbl_pandas_types (
            c_real REAL,
            c_double DOUBLE,
            c_decimal DECIMAL(10, 2),
            c_wide DECIMAL(38, 12),
            c_varchar VARCHAR,
            c_variant VARIANT,
            c_array DOUBLE ARRAY,
            c_decimals DECIMAL(10, 2) ARRAY,
            c_map MAP<VARCHAR, DOUBLE>,
            c_row ROW(x DOUBLE, y DECIMAL(10, 2)),
            c_date DATE,
            c_timestamp TIMESTAMP,
            c_time TIME,
            c_uuid UUID,
            c_binary VARBINARY
        );
        CREATE VIEW v_pandas_types AS SELECT
            c_real, c_double, c_decimal, c_wide, c_varchar,
            CAST(c_variant AS DECIMAL(38, 12)) AS c_variant,
            c_array[1] AS c_array,
            c_decimals[1] AS c_decimals,
            c_map['k'] AS c_map,
            t.c_row.x AS c_row_x,
            t.c_row.y AS c_row_y,
            c_date, c_timestamp, c_time, c_uuid, c_binary
        FROM tbl_pandas_types AS t;
        """
        import uuid
        from decimal import Decimal

        # The pipeline truncates to the scale: 0.7999999999999999 becomes 0.79
        noise = 0.7 + 0.1
        time = pd.Series(["2024-01-02 03:04:05"], dtype="datetime64[us]")
        df = pd.DataFrame(
            {
                "c_real": pd.array([1e-12], dtype="Float32"),
                "c_double": [0.123456789012],
                "c_decimal": [noise],
                "c_wide": [Decimal("12345678901234567.891234567891")],
                "c_varchar": ["1.10"],
                "c_variant": [1e-12],
                "c_array": [[1e-12]],
                "c_decimals": [[noise]],
                "c_map": [{"k": 1e-12}],
                "c_row": [{"x": 1e-12, "y": noise}],
                "c_date": time,
                "c_timestamp": time,
                "c_time": pd.to_timedelta(["10:20:30.5"]),
                "c_uuid": [uuid.UUID(int=5)],
                "c_binary": [b"\x01\xff"],
            }
        )
        self.pipeline.start()
        out = self.pipeline.listen("v_pandas_types")
        out.wait_for_token(self.pipeline.input_pandas("tbl_pandas_types", df))
        [got] = out.to_dict()
        assert got.pop("c_real") == pytest.approx(1e-12, rel=1e-6)
        assert got == {
            "c_double": 0.123456789012,
            "c_decimal": Decimal("0.8"),
            "c_wide": Decimal("12345678901234567.891234567891"),
            "c_varchar": "1.10",
            "c_variant": Decimal("1E-12"),
            "c_array": 1e-12,
            "c_decimals": Decimal("0.8"),
            "c_map": 1e-12,
            "c_row_x": 1e-12,
            "c_row_y": Decimal("0.8"),
            "c_date": pd.Timestamp("2024-01-02"),
            "c_timestamp": pd.Timestamp("2024-01-02 03:04:05"),
            "c_time": pd.Timedelta("10:20:30.5"),
            "c_uuid": uuid.UUID(int=5),
            "c_binary": [1, 255],
            "insert_delete": 1,
        }
        self.pipeline.stop(force=True)

    def test_uuid(self):
        """
        CREATE TABLE tbl_uuid(c0 UUID);
        CREATE MATERIALIZED VIEW v_uuid AS SELECT c0 FROM tbl_uuid;
        """
        import uuid

        data = [{"c0": uuid.uuid4()}]
        self.pipeline.start_paused()
        out = self.pipeline.listen("v_uuid")
        self.pipeline.resume()
        self.pipeline.input_json("tbl_uuid", data)
        wait_for_records(out, len(data))
        got = out.to_dict()
        # Compare only the UUID values
        got_uuids = sorted([row["c0"] for row in got])
        expected_uuids = sorted([row["c0"] for row in data])
        assert got_uuids == expected_uuids
        self.pipeline.stop(force=True)

    def test_issue3754(self):
        """
        CREATE TABLE tbl_map_issue3754(m_var MAP<VARCHAR, VARCHAR>);
        CREATE MATERIALIZED VIEW v_map_issue3754 AS SELECT * FROM tbl_map_issue3754;
        """
        self.pipeline.start()
        with self.assertRaises(ValueError):
            data = {"insert": {"m_var": {None: 1}}}
            TEST_CLIENT.push_to_pipeline(
                self.pipeline.name, "tbl_map_issue3754", "insert_delete", [data]
            )
        with self.assertRaises(ValueError):
            data = {"delete": {"m_var": {None: 1}}}
            TEST_CLIENT.push_to_pipeline(
                self.pipeline.name, "tbl_map_issue3754", "insert_delete", [data]
            )
        with self.assertRaises(ValueError):
            data = {"m_var": {None: 1}}
            TEST_CLIENT.push_to_pipeline(
                self.pipeline.name, "tbl_map_issue3754", "raw", [data]
            )
        with self.assertRaises(ValueError):
            data = {"m_var": {None: 1}}
            self.pipeline.input_json("tbl_map_issue3754", [data])
        self.pipeline.stop(force=True)

    def test_pipeline_resource_config(self):
        from feldera.runtime_config import Resources, RuntimeConfig

        config = {
            "cpu_cores_max": 3,
            "cpu_cores_min": 2,
            "memory_mb_max": 500,
            "memory_mb_min": 300,
            "storage_mb_max": None,
            "storage_class": None,
            "namespace": None,
            "service_account_name": None,
        }

        resources = Resources(config)
        self.pipeline.set_runtime_config(
            RuntimeConfig(
                workers=FELDERA_TEST_NUM_WORKERS,
                hosts=FELDERA_TEST_NUM_HOSTS,
                resources=resources,
            )
        )
        self.pipeline.start()
        got = TEST_CLIENT.get_pipeline(
            self.pipeline.name, PipelineFieldSelector.ALL
        ).runtime_config["resources"]
        # The sizes were given under their deprecated names; the manager stores
        # them under the current ones, as sizes, and leaves out an unset size.
        assert got == {
            "cpu_cores_max": 3,
            "cpu_cores_min": 2,
            "memory_max": "500M",
            "memory_min": "300M",
            "storage_class": None,
            "namespace": None,
            "service_account_name": None,
        }

    def test_support_bundle(self):
        self.pipeline.start()

        # Test getting support bundle as bytes (all collections enabled)
        support_bundle_bytes = self.pipeline.support_bundle()
        assert isinstance(support_bundle_bytes, bytes)
        assert len(support_bundle_bytes) > 0

        # Test that it's a valid ZIP file
        try:
            with zipfile.ZipFile(io.BytesIO(support_bundle_bytes), "r") as zip_file:
                file_list = zip_file.namelist()
                # Files now live inside per-collection timestamp directories.
                # The JSON profile is stored gzip-compressed, as the pipeline sent it.
                json_profiles = [
                    item
                    for item in file_list
                    if item.endswith("/circuit_profile.json.gz")
                ]
                assert json_profiles, file_list
                with zip_file.open(json_profiles[0]) as member:
                    with gzip.GzipFile(fileobj=member) as gz:
                        profile = json.load(gz)
                assert "worker_profiles" in profile
                assert "metadata.txt" in file_list
                assert "metadata.json" in file_list
        except zipfile.BadZipFile:
            self.fail("Support bundle is not a valid ZIP file")

        # Test saving to file
        with tempfile.NamedTemporaryFile(suffix=".zip", delete=False) as temp_file:
            temp_path = temp_file.name

        try:
            # Test saving with explicit path
            self.pipeline.support_bundle(output_path=temp_path)

            # Verify the file was created and is a valid ZIP
            assert os.path.exists(temp_path)
            with zipfile.ZipFile(temp_path, "r") as zip_file:
                file_list = zip_file.namelist()
                assert len(file_list) > 0
                assert "metadata.json" in file_list
        finally:
            # Clean up
            if os.path.exists(temp_path):
                os.unlink(temp_path)

    def test_support_bundle_with_selectors(self):
        self.pipeline.start()

        # Test with all collections disabled
        support_bundle_bytes = self.pipeline.support_bundle(
            circuit_profile=False,
            heap_profile=False,
            metrics=False,
            logs=False,
            stats=False,
            pipeline_config=False,
            system_config=False,
            dataflow_graph=False,
            pipeline_events=False,
        )

        assert isinstance(support_bundle_bytes, bytes)
        assert len(support_bundle_bytes) > 0

        # Verify it's a valid ZIP file
        with zipfile.ZipFile(io.BytesIO(support_bundle_bytes), "r") as zip_file:
            file_list = zip_file.namelist()
            # With every collection disabled, only the metadata files and the
            # log of the new (empty) collection remain.
            assert sorted(file_list) == [
                "collection_log.txt",
                "metadata.json",
                "metadata.txt",
            ]

        # Test with partial collections enabled
        support_bundle_bytes = self.pipeline.support_bundle(
            circuit_profile=True,
            heap_profile=False,
            metrics=True,
            logs=False,
            stats=True,
            pipeline_config=False,
            system_config=True,
            pipeline_events=False,
        )

        assert isinstance(support_bundle_bytes, bytes)
        assert len(support_bundle_bytes) > 0

        # Verify it's a valid ZIP file
        with zipfile.ZipFile(io.BytesIO(support_bundle_bytes), "r") as zip_file:
            file_list = zip_file.namelist()
            assert len(file_list) >= 3
            assert "metadata.txt" in file_list
            assert "metadata.json" in file_list

        # Without the source code, each pipeline configuration keeps the rest
        # of the configuration.
        support_bundle_bytes = self.pipeline.support_bundle(source_code=False)
        with zipfile.ZipFile(io.BytesIO(support_bundle_bytes), "r") as zip_file:
            configs = [
                name
                for name in zip_file.namelist()
                if name.endswith("/pipeline_config.json")
            ]
            assert configs
            for name in configs:
                config = json.loads(zip_file.read(name))
                assert "program_code" not in config
                assert config["name"] == self.pipeline.name

    def test_support_bundle_limit(self):
        # limit=1 together with collect=True should yield exactly one
        # collection directory in the resulting bundle.
        self.pipeline.start()

        support_bundle_bytes = self.pipeline.support_bundle(limit=1)
        assert isinstance(support_bundle_bytes, bytes)

        with zipfile.ZipFile(io.BytesIO(support_bundle_bytes), "r") as zip_file:
            file_list = zip_file.namelist()
            collection_dirs = {
                item.split("/", 1)[0] for item in file_list if "/" in item
            }
            assert len(collection_dirs) == 1

    def test_url_encoding_ingress_egress_table_name(self):
        """
        CREATE TABLE "t1#a1" (
            c1 TEXT NOT NULL
        ) WITH ('materialized' = 'true');
        """
        # Test egress with URL encoding - listen directly to table with special characters
        self.pipeline.start_paused()
        out = self.pipeline.listen("t1#a1")

        # Test ingress with URL encoding
        self.pipeline.resume()
        data = [{"c1": "test_value"}]

        # Test pushing data to table with special characters in name
        TEST_CLIENT.push_to_pipeline(
            pipeline_name=self.pipeline.name,
            table_name="t1#a1",
            format="json",
            array=True,
            data=data,
        )

        # Verify data was inserted correctly via query
        result = list(self.pipeline.query('SELECT * FROM "t1#a1"'))
        expected = [{"c1": "test_value"}]
        self.assertCountEqual(result, expected)

        # Insert another value to test egress
        additional_data = [{"c1": "test_value_2"}]
        TEST_CLIENT.push_to_pipeline(
            pipeline_name=self.pipeline.name,
            table_name="t1#a1",
            format="json",
            array=True,
            data=additional_data,
        )

        # Verify egress data includes both values with insert_delete markers
        expected_egress = [
            {"c1": "test_value", "insert_delete": 1},
            {"c1": "test_value_2", "insert_delete": 1},
        ]
        wait_for_records(out, len(expected_egress))
        egress_result = out.to_dict()
        self.assertCountEqual(egress_result, expected_egress)

    def test_listen_non_existent_view_paused(self):
        self.pipeline.start_paused()
        with self.assertRaises(ValueError):
            self.pipeline.listen("FrodoBagginsInMordor")

    def test_listen_non_existent_view_running(self):
        self.pipeline.start()
        with self.assertRaises(ValueError):
            self.pipeline.listen("FrodoBagginsInMordor")

    def test_pipelines(self):
        assert self.pipeline.name in [p.name for p in Pipeline.all(TEST_CLIENT)]

    # Give this test a different name than the one in platform/test_completion_tokens.
    def test_completion_tokens_sdk(self):
        self.pipeline.start()
        self.pipeline.start_input_connector("tbl", "d1")
        token = self.pipeline.generate_completion_token("tbl", "d1")
        self.pipeline.wait_for_token(token)
        assert (
            self.pipeline.completion_token_status(token)
            == CompletionTokenStatus.COMPLETE
        )

    def _skip_if_perf_events_blocked(self, e: FelderaAPIError):
        # samply needs perf events.  A host whose kernel.perf_event_paranoid
        # is too high (Ubuntu's default is 4) blocks them even with the
        # PERFMON capability, and samply's error names that setting.  Skip
        # only outside CI, so that CI cannot lose this test without notice.
        if (
            not os.environ.get("CI")
            and e.error_code == "SamplyProfilingFailure"
            and "perf_event_paranoid" in str(e.details)
        ):
            self.skipTest(
                "host blocks perf events (lower kernel.perf_event_paranoid): "
                + str(e.details)
            )

    @enterprise_only
    def test_samply_profile(self):
        self.pipeline.set_runtime_config(
            RuntimeConfig(dev_tweaks={"profiling": "samply"})
        )
        self.pipeline.start()

        duration = 5
        try:
            self.pipeline.start_samply_profile(duration)
        except FelderaAPIError as e:
            self._skip_if_perf_events_blocked(e)
            raise
        time.sleep(duration)

        # Under CI load, samply can take several seconds to stop and
        # presymbolicate after the recording window ends.
        timeout = time.monotonic() + 30

        samply_profile_bytes = None

        while time.monotonic() < timeout:
            try:
                samply_profile_bytes = self.pipeline.get_samply_profile()
                if samply_profile_bytes:
                    break
                time.sleep(0.1)
            except FelderaAPIError as e:
                if e.status_code == 500:
                    self._skip_if_perf_events_blocked(e)
                    raise
                time.sleep(0.1)

        assert isinstance(samply_profile_bytes, bytes)
        assert len(samply_profile_bytes) > 0

        # Verify it's a valid GZIP file
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(samply_profile_bytes)) as gz:
                # Try reading a small chunk to verify it's a valid gzip
                chunk = gz.read(10)
                assert len(chunk) > 0
        except OSError:
            self.fail("Samply profile is not a valid GZIP file")

    # Verify /circuit_json_profile streams valid JSON via the streaming proxy
    # (Transfer-Encoding: chunked) and that the gzip compression round-trip
    # is transparent (compressed and uncompressed responses yield the same data).
    def test_circuit_json_profile_streaming(self):
        self.pipeline.start()
        wait_for_pipeline_reachable(self.pipeline.name)

        # Request with gzip — the pipeline compresses and the streaming
        # proxy passes the compressed bytes through.  `requests`
        # auto-decompresses, so resp.content is plain JSON.
        resp_gzip = http_request(
            "GET",
            f"{API_PREFIX}/pipelines/{self.pipeline.name}/circuit_json_profile",
            headers={"Accept-Encoding": "gzip"},
            timeout=120,
        )
        assert resp_gzip.status_code == 200, (
            f"Expected 200, got {resp_gzip.status_code}: {resp_gzip.text[:200]}"
        )
        try:
            data_gzip = resp_gzip.json()
        except json.JSONDecodeError:
            self.fail("circuit_json_profile (gzip) did not return valid JSON")
        assert isinstance(data_gzip, (dict, list))

        # Confirm the streaming proxy is used (not the buffered path, which
        # would set Content-Length instead of Transfer-Encoding: chunked).
        assert resp_gzip.headers.get("transfer-encoding") == "chunked", (
            "Expected Transfer-Encoding: chunked (streaming proxy)"
        )

        # Request without compression
        resp_plain = http_request(
            "GET",
            f"{API_PREFIX}/pipelines/{self.pipeline.name}/circuit_json_profile",
            headers={"Accept-Encoding": "identity"},
            timeout=120,
        )
        assert resp_plain.status_code == 200
        try:
            data_plain = resp_plain.json()
        except json.JSONDecodeError:
            self.fail("circuit_json_profile (identity) did not return valid JSON")

        # Both should return the same profile data, except the values that
        # change between the two requests.
        assert without_live_values(data_gzip) == without_live_values(data_plain), (
            "Compressed and uncompressed responses returned different data"
        )


if __name__ == "__main__":
    unittest.main()
