import unittest

import pandas as pd

from feldera._helpers import dataframe_from_response


def nullable_field(name: str, sql_type: str) -> dict:
    return {
        "name": name,
        "case_sensitive": False,
        "columntype": {"type": sql_type, "nullable": True},
    }


class TestDataframeFromResponse(unittest.TestCase):
    def test_empty_batches_keep_schema(self):
        fields = [
            nullable_field("ID", "INTEGER"),
            nullable_field("S", "VARCHAR"),
            {**nullable_field("Quoted", "BOOLEAN"), "case_sensitive": True},
        ]
        for buffer in [[], [[]], [[], []]]:
            with self.subTest(buffer=buffer):
                df = dataframe_from_response(buffer, fields)

                self.assertTrue(df.empty)
                self.assertEqual(
                    list(df.columns), ["id", "s", "Quoted", "insert_delete"]
                )
                self.assertEqual(str(df["id"].dtype), "Int32")
                self.assertEqual(str(df["s"].dtype), "string")
                self.assertEqual(str(df["Quoted"].dtype), "boolean")

    def test_null_strings_stay_null(self):
        fields = [
            nullable_field("id", "INTEGER"),
            nullable_field("s", "VARCHAR"),
            nullable_field("c", "CHAR"),
        ]
        changes = [
            {"insert": {"id": 1, "s": None, "c": None}},
            {"insert": {"id": 2, "s": "None", "c": "None"}},
            {"insert": {"id": 3, "s": "a", "c": "a"}},
        ]

        df = dataframe_from_response([changes], fields)

        assert df["s"].isna().tolist() == [True, False, False]
        assert df["c"].isna().tolist() == [True, False, False]
        assert df.to_dict(orient="records") == [
            {"id": 1, "s": None, "c": None, "insert_delete": 1},
            {"id": 2, "s": "None", "c": "None", "insert_delete": 1},
            {"id": 3, "s": "a", "c": "a", "insert_delete": 1},
        ]

    def test_date_and_timestamp_cover_the_full_sql_range(self):
        # SQL DATE and TIMESTAMP go from year 1 to year 9999, which does not
        # fit in a pandas datetime64[ns] column (about 1677 to 2262).
        fields = [
            nullable_field("id", "INTEGER"),
            nullable_field("d", "DATE"),
            nullable_field("ts", "TIMESTAMP"),
        ]
        for sep in ["T", " "]:
            with self.subTest(separator=sep):
                changes = [
                    {
                        "insert": {
                            "id": 1,
                            "d": "0001-01-01",
                            "ts": f"0001-01-01{sep}00:00:00",
                        }
                    },
                    {
                        "insert": {
                            "id": 2,
                            "d": "2024-02-29",
                            "ts": f"2024-02-29{sep}12:34:56.123456",
                        }
                    },
                    {
                        "insert": {
                            "id": 3,
                            "d": "9999-12-31",
                            "ts": f"9999-12-31{sep}23:59:59.999999",
                        }
                    },
                    {"delete": {"id": 4, "d": None, "ts": None}},
                ]

                df = dataframe_from_response([changes], fields)

                self.assertEqual(str(df["d"].dtype), "datetime64[us]")
                self.assertEqual(str(df["ts"].dtype), "datetime64[us]")
                self.assertEqual(
                    df["d"].tolist()[:3],
                    [
                        pd.Timestamp(1, 1, 1),
                        pd.Timestamp(2024, 2, 29),
                        pd.Timestamp(9999, 12, 31),
                    ],
                )
                self.assertEqual(
                    df["ts"].tolist()[:3],
                    [
                        pd.Timestamp(1, 1, 1),
                        pd.Timestamp(2024, 2, 29, 12, 34, 56, 123456),
                        pd.Timestamp(9999, 12, 31, 23, 59, 59, 999999),
                    ],
                )
                self.assertEqual(df["d"].isna().tolist(), [False, False, False, True])
                self.assertEqual(df["ts"].isna().tolist(), [False, False, False, True])
                self.assertEqual(df["insert_delete"].tolist(), [1, 1, 1, -1])

    def test_empty_date_and_timestamp_columns_keep_the_same_dtype(self):
        fields = [nullable_field("d", "DATE"), nullable_field("ts", "TIMESTAMP")]

        df = dataframe_from_response([], fields)

        self.assertEqual(str(df["d"].dtype), "datetime64[us]")
        self.assertEqual(str(df["ts"].dtype), "datetime64[us]")


if __name__ == "__main__":
    unittest.main()
