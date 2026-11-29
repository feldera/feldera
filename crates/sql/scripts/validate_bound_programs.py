#!/usr/bin/env python3
"""Compare Rust binding and direct Java binding through the entire downstream compiler."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from benchmark_bound_gen2 import compare
from compile_bound_gen2 import compile_program

METERS = "CREATE TABLE meters (sensor INT NOT NULL, reading INT);\nCREATE VIEW totals AS "

SET_TABLES = ("CREATE TABLE a(x INT, y BIGINT NOT NULL); CREATE TABLE b(p INT, q BIGINT NOT NULL);"
              " CREATE TABLE c(n INT, m BIGINT NOT NULL); CREATE VIEW v AS ")

JOIN_TABLES = ("CREATE TABLE a(k INT NOT NULL, v BIGINT); CREATE TABLE b(k INT, v BIGINT NOT NULL); "
               "CREATE VIEW v AS ")
JOIN_CASES = {
    **{f"binary_{kind.lower()}_join": JOIN_TABLES + f"SELECT a.*, b.* FROM a {kind} JOIN b ON (b.k = a.k);"
       for kind in ("INNER", "LEFT", "RIGHT", "FULL")},
    "right_self_join": JOIN_TABLES + "SELECT l.v, r.k FROM a AS l RIGHT JOIN a AS r ON l.k = r.k;",
    "comma_join": JOIN_TABLES + "SELECT * FROM a, b;",
    "cross_join": JOIN_TABLES + "SELECT * FROM a CROSS JOIN b;",
    "true_join": JOIN_TABLES + "SELECT * FROM a JOIN b ON TRUE;",
    "outer_record": "CREATE TABLE a(k INT); CREATE TABLE b(k INT, r ROW(i INT NOT NULL) NOT NULL); "
                    "CREATE VIEW v AS SELECT * FROM a LEFT JOIN b ON a.k=b.k;",
    "filtered_join_payload": JOIN_TABLES + "SELECT a.k, b.v FROM a JOIN b ON a.k = b.k WHERE b.v = 10;",
    "filtered_left_join": JOIN_TABLES + "SELECT * FROM a LEFT JOIN b ON a.k = b.k WHERE a.v IS NULL;",
    "filtered_right_join": JOIN_TABLES + "SELECT * FROM b RIGHT JOIN a ON a.k = b.k WHERE a.k = 5;",
    "filtered_cross_join": JOIN_TABLES + "SELECT b.v, a.k FROM a CROSS JOIN b WHERE b.v > 5;",
    "left_join_required_value": JOIN_TABLES + "SELECT b.v FROM a LEFT JOIN b ON a.k=b.k WHERE b.v > 3;",
    "full_join_filtered_right": JOIN_TABLES + "SELECT b.v, a.k FROM a FULL JOIN b ON a.k=b.k WHERE b.k = 5;",
    "right_join_unmatched": JOIN_TABLES + "SELECT a.v AS payload FROM a RIGHT JOIN b ON a.k=b.k WHERE a.k IS NULL;",
    "empty_outer_join": JOIN_TABLES + "SELECT * FROM a FULL JOIN b ON a.k=b.k WHERE FALSE;",
    "null_safe_required_key": JOIN_TABLES + "SELECT * FROM a LEFT JOIN b ON (a.k <=> b.k);",
    "null_safe_nullable_keys": "CREATE TABLE a(k INT); CREATE TABLE b(k INT); "
                               "CREATE VIEW j AS SELECT * FROM a FULL JOIN b ON b.k IS NOT DISTINCT FROM a.k;",
    "composite_outer_join": "CREATE TABLE a(x INT, y INT NOT NULL, z VARCHAR); "
                            "CREATE TABLE b(x INT, y INT, z VARCHAR); "
                            "CREATE VIEW j AS SELECT * FROM a FULL JOIN b "
                            "ON b.y=a.x AND (a.z IS NOT DISTINCT FROM b.z AND a.y=b.x);",
    "composite_left_join": "CREATE TABLE a(x INT, y INT); CREATE TABLE b(x INT, y INT); "
                           "CREATE VIEW j AS SELECT b.y, a.x FROM a LEFT JOIN b ON a.x=b.y AND a.y=b.x;",
    "right_join_on_input": JOIN_TABLES + "SELECT * FROM a RIGHT JOIN b ON a.k=b.k AND a.v=0;",
    "left_join_preserved_condition": JOIN_TABLES + "SELECT * FROM a LEFT JOIN b ON a.k=b.k AND a.v=5;",
    "full_join_pair_condition": JOIN_TABLES + "SELECT * FROM a FULL JOIN b ON a.v=b.v AND a.k < b.k;",
    **{f"full_join_input_filters_{first}":
       "CREATE TABLE l(k INT, x INT); CREATE TABLE r(k INT, tag INT, y INT); "
       f"CREATE VIEW v AS SELECT * FROM {first} FULL JOIN {second} "
       "ON l.k=r.k AND l.x>0 AND r.y>0;"
       for first, second in [("l", "r"), ("r", "l")]},
    "join_key_in_pair_condition": JOIN_TABLES + "SELECT * FROM a JOIN b ON a.k=b.k AND b.k < a.v;",
    "join_arithmetic_conditions": JOIN_TABLES + "SELECT * FROM a JOIN b ON a.k=b.k "
                                               "AND b.v >= a.v AND b.v <= a.v + 100;",
    "join_required_arithmetic_bound":
        "CREATE TABLE a(k BIGINT NOT NULL, t BIGINT NOT NULL LATENESS 0); "
        "CREATE TABLE b(k BIGINT NOT NULL, t BIGINT NOT NULL LATENESS 0); "
        "CREATE VIEW v AS SELECT a.k, a.t, b.t AS bt FROM a JOIN b "
        "ON a.k=b.k AND b.t >= a.t AND b.t <= a.t + 100;",
    "outer_join_integer_range": JOIN_TABLES + "SELECT * FROM a FULL JOIN b "
                                            "ON a.v<9 AND a.k=b.k AND a.v>=-2;",
    "join_pushed_point": JOIN_TABLES + "SELECT * FROM a JOIN b ON a.k=b.k AND a.v>=2 AND a.v<=2;",
    "join_text_choices": "CREATE TABLE a(k INT, category BIGINT); CREATE TABLE p(k INT, state VARCHAR); "
                         "CREATE VIEW v AS SELECT p.state FROM a JOIN p ON a.k=p.k "
                         "WHERE a.category=10 AND (p.state='OR' OR p.state='ID' OR p.state='CA');",
    "join_on_and_where": JOIN_TABLES + "SELECT a.v, b.v AS price FROM a JOIN b "
                                       "ON a.k=b.k AND b.v=5 WHERE a.v=6;",
    "join_on_and_unmatched": JOIN_TABLES + "SELECT * FROM a LEFT JOIN b "
                                           "ON a.k=b.k AND b.v=5 WHERE b.k IS NULL;",
    **{f"outer_join_boolean_{label}":
       "CREATE TABLE a(k INT); CREATE TABLE b(k INT, flag BOOLEAN NOT NULL); "
       f"CREATE VIEW v AS SELECT * FROM a LEFT JOIN b ON a.k=b.k WHERE {predicate};"
       for label, predicate in (("field", "b.flag"), ("test", "b.flag IS TRUE"))},
    "floating_join": "CREATE TABLE a(k REAL); CREATE TABLE b(k REAL); "
                     "CREATE VIEW v AS SELECT a.k FROM a JOIN b ON a.k = b.k;",
}
# Exercise both orders of nullability. Division reuses its left operand's
# type when it already has the inferred nullability.
NUMERIC_COLUMN_CASES = {
    f"column_arithmetic_{sql_type.lower().replace(' ', '_')}":
        f"CREATE TABLE t(a {sql_type} NOT NULL, b {sql_type});"
        " CREATE VIEW v AS SELECT a+b AS p, a-b AS m, b*a AS x, a/b AS d,"
        " b/a AS nd, b/b AS bd, a/a AS self_div, a+a AS twice,"
        " ABS(a) AS magnitude, ABS(b) AS nullable_magnitude, SIGN(a) AS s, SIGN(b) AS ns FROM t;"
    for sql_type in ("TINYINT", "SMALLINT", "INT", "BIGINT", "REAL", "DOUBLE",
                     "TINYINT UNSIGNED", "SMALLINT UNSIGNED", "INT UNSIGNED", "BIGINT UNSIGNED")
}
NUMERIC_COLUMN_CASES["decimal_sign_and_abs"] = (
    "CREATE TABLE t(a DECIMAL(12,3) NOT NULL, b DECIMAL(10));"
    " CREATE VIEW v AS SELECT SIGN(a), SIGN(b), ABS(a), ABS(b) FROM t;"
)

COLUMN_CAST_CASES = {
    **{f"inferred_column_cast_{label}":
       "CREATE TABLE t(n INTEGER); CREATE VIEW v AS SELECT CAST(n AS TINYINT),"
       " CAST(n AS REAL), CAST(n AS TINYINT UNSIGNED), CAST(n AS DECIMAL(5,2)),"
       f" CAST(n AS VARCHAR), CAST(n AS CHAR(3)) FROM t WHERE {condition};"
       for label, condition in (("null", "n IS NULL"), ("known", "n = 7"), ("overflow", "n = 1000"))},
    "integer_column_casts": "CREATE TABLE t(n BIGINT NOT NULL, s SMALLINT);"
                            " CREATE VIEW v AS SELECT CAST(n AS INT), CAST(t.s AS BIGINT),"
                            " CAST(n AS BIGINT) AS ident, s::INT FROM t;",
    "text_column_casts": "CREATE TABLE t(n INT NOT NULL, s VARCHAR, b BOOLEAN, f DOUBLE);"
                         " CREATE VIEW v AS SELECT CAST(n AS VARCHAR), CAST(s AS INTEGER),"
                         " CAST(b AS VARCHAR(9)), CAST(f AS VARCHAR), CAST(s AS CHAR(3)) FROM t;",
    "numeric_column_casts": "CREATE TABLE t(n DECIMAL(8,2), s SMALLINT NOT NULL, f REAL);"
                            " CREATE VIEW v AS SELECT CAST(s AS DECIMAL(8,2)), CAST(s AS DECIMAL(4)),"
                            " CAST(n AS DOUBLE), CAST(f AS DECIMAL(38,20)), CAST(f AS INT) FROM t;",
}

TEMPORAL_COLUMN_CAST_CASES = {
    "clock_column_casts": "CREATE TABLE t(d DATE, t TIME, z TIMESTAMP NOT NULL, s VARCHAR);"
                          " CREATE VIEW v AS SELECT CAST(d AS TIMESTAMP), CAST(z AS DATE),"
                          " CAST(z AS TIME), CAST(d AS VARCHAR), CAST(t AS VARCHAR),"
                          " CAST(z AS VARCHAR), CAST(s AS DATE), CAST(s AS TIME), s::TIMESTAMP FROM t;",
    "clock_cast_precision": "CREATE TABLE t(a TIME(3), b TIMESTAMP(3));"
                            " CREATE VIEW v AS SELECT CAST(a AS TIME), CAST(a AS TIME(0)),"
                            " CAST(b AS TIMESTAMP), CAST(b AS TIMESTAMP(0)), CAST(b AS TIME(4)) FROM t;",
    "clock_cast_identity": "CREATE TABLE t(a DATE NOT NULL, b TIME(3) NOT NULL, c TIMESTAMP(2));"
                           " CREATE VIEW v AS SELECT CAST(a AS DATE), CAST(b AS TIME(3)),"
                           " CAST(c AS TIMESTAMP(2)) FROM t;",
    "clock_cast_filter": "CREATE TABLE t(a TIMESTAMP); CREATE VIEW v AS SELECT CAST(a AS DATE),"
                         " CAST(a AS VARCHAR), CAST(a AS TIME(2)) FROM t WHERE a IS NULL;",
}

SAFE_COLUMN_CAST_CASES = {
    "safe_cast_columns": "CREATE TABLE t(s VARCHAR, n BIGINT, a SMALLINT NOT NULL, b BOOLEAN NOT NULL);"
                         " CREATE VIEW v AS SELECT SAFE_CAST(s AS INTEGER), SAFE_CAST(n AS SMALLINT),"
                         " SAFE_CAST(a AS BIGINT), SAFE_CAST(n AS VARCHAR), SAFE_CAST(n AS BIGINT),"
                         " SAFE_CAST(a AS SMALLINT), SAFE_CAST(b AS BOOLEAN) FROM t;",
    "safe_cast_decimal": "CREATE TABLE t(s VARCHAR, a SMALLINT NOT NULL, b DECIMAL(5,3));"
                         " CREATE VIEW v AS SELECT SAFE_CAST(s AS DECIMAL(9,3)),"
                         " SAFE_CAST(a AS DECIMAL(12,2)), SAFE_CAST(b AS DECIMAL(5,3)) FROM t;",
    "safe_cast_temporal": "CREATE TABLE t(s VARCHAR NOT NULL, d DATE, z TIMESTAMP NOT NULL);"
                          " CREATE VIEW v AS SELECT SAFE_CAST(s AS DATE), SAFE_CAST(d AS TIMESTAMP),"
                          " SAFE_CAST(z AS TIME), SAFE_CAST(z AS TIMESTAMP), SAFE_CAST(d AS DATE) FROM t;",
    "safe_cast_known_null": "CREATE TABLE t(s VARCHAR); CREATE VIEW v AS SELECT SAFE_CAST(s AS DOUBLE),"
                            " SAFE_CAST(s AS CHAR(5)), SAFE_CAST(s AS DECIMAL(4,2)), SAFE_CAST(s AS DATE)"
                            " FROM t WHERE s IS NULL;",
    **{
        f"safe_cast_filter_{name}":
            "CREATE TABLE t(n INTEGER); CREATE VIEW v AS SELECT SAFE_CAST(n AS TINYINT),"
            f" SAFE_CAST(n AS {unsigned}), SAFE_CAST(n AS REAL), SAFE_CAST(n AS DOUBLE),"
            " SAFE_CAST(n AS CHAR(3)), SAFE_CAST(n AS VARCHAR), SAFE_CAST(n AS DECIMAL(5,2))"
            f" FROM t WHERE n = {number};"
        for name, number, unsigned in (
            ("in_range", 7, "TINYINT UNSIGNED"),
            ("negative", -21, "TINYINT UNSIGNED"),
            ("overflow", 1000, "TINYINT UNSIGNED"),
            ("deferred", 1000, "INTEGER UNSIGNED"),
        )
    },
}

SAFE_LITERAL_CAST_CASES = {
    "safe_boolean_literals": "CREATE VIEW v AS SELECT SAFE_CAST(' TrUe ' AS BOOLEAN),"
                             " SAFE_CAST('no' AS BOOL), SAFE_CAST(0 AS BOOLEAN), SAFE_CAST(FALSE AS BOOLEAN);",
    "safe_integer_literals": "CREATE VIEW v AS SELECT SAFE_CAST(' +127' AS TINYINT),"
                             " SAFE_CAST('128' AS TINYINT), SAFE_CAST('-9223372036854775808' AS BIGINT),"
                             " SAFE_CAST('１２' AS INTEGER), SAFE_CAST('𝟙' AS INTEGER);",
    "safe_float_literals": "CREATE VIEW v AS SELECT SAFE_CAST('Infinity' AS REAL),"
                           " SAFE_CAST('nan' AS DOUBLE), SAFE_CAST('NaN' AS REAL),"
                           " SAFE_CAST('-0.0' AS DOUBLE), SAFE_CAST('1.0000000596046447753906251' AS REAL);",
    "safe_null_literals": "CREATE VIEW v AS SELECT SAFE_CAST(NULL AS DATE), SAFE_CAST(NULL AS CHAR(2)),"
                          " SAFE_CAST(NULL AS DECIMAL(9,4)), SAFE_CAST(NULL AS BIGINT UNSIGNED);",
    "safe_literal_batch_error": "CREATE VIEW v AS SELECT SAFE_CAST('true' AS BOOLEAN),"
                                " SAFE_CAST('NaN' AS REAL), SAFE_CAST('x' AS INTEGER), 1 / 0;",
}

INTEGER_PROJECTION_CASES = {
    name: f"CREATE TABLE t({columns}); CREATE VIEW v AS SELECT {projection} FROM t{predicate};"
    for name, columns, projection, predicate in (
        ("widen_columns", "a SMALLINT, b BIGINT NOT NULL", "a+b, b+a, a-b, b-a, a*b, b*a, a/b, b/a", ""),
        ("widen_nullable", "a SMALLINT, b BIGINT", "a+b, b/a", ""),
        ("widen_required", "a SMALLINT NOT NULL, b BIGINT NOT NULL", "a+b, b/a", ""),
        ("widen_literals", "a BIGINT, b SMALLINT NOT NULL", "a+2, 3+a, b-2, 4-b, a*3, 3*a, a/3, 3/a, 3000000000/b", ""),
        ("widen_identities", "a SMALLINT", "a+0, 0+a, a-0, a*1, 1*a, a/1", ""),
        ("signed_operands", "a INT", "(a)+(-2), (-2)*(a), (+7)-a, a/(+7)", ""),
        ("null_operands", "a INT", "a+NULL, NULL/a, NULL*a, a+CAST(NULL AS BIGINT), CAST(NULL AS SMALLINT)*a", ""),
        ("zero_divisor", "a INT, b INT NOT NULL", "a*0, a/0, b/3", ""),
        ("widen_bound_constant", "a SMALLINT", "a+1, a+2147483648, 2147483648-a, a/1", " WHERE a=2"),
        ("fold_at_int_limit", "a INT", "a+2147483648, a*2, a/2", " WHERE a=2147483647"),
        ("widen_bound_null", "a SMALLINT, b BIGINT", "a+b, a+1", " WHERE a IS NULL"),
    )
}

INTEGER_COMPARISONS = {
    name: f"CREATE TABLE t(a {left}, b {right}); CREATE VIEW v AS SELECT a FROM t AS i WHERE {predicate};"
    for name, left, right, predicate in (
        ("table_integer_range", "BIGINT", "INT", "1<a AND a<=8"),
        ("table_empty_range", "INT", "INT", "a>4 AND a<=4"),
        ("narrow_filter", "TINYINT", "BIGINT", "a > 1"),
        ("wide_filter", "BIGINT", "SMALLINT", "a > 1"),
        ("narrow_filter_equality", "TINYINT NOT NULL", "INT", "a = -2"),
        ("unrepresentable_filter_equality", "SMALLINT", "INT", "a = 45000"),
        ("wide_filter_literal", "INT NOT NULL", "INT", "a < 2147483648"),
        ("filter_column_widening", "INT NOT NULL", "SMALLINT NOT NULL", "a >= b"),
        ("filter_column_nullability", "TINYINT NOT NULL", "BIGINT", "a <> b"),
        ("filter_postfix_alias", "SMALLINT", "INT", "i.a > '0'::INT4"),
        ("filter_nested_postfix", "TINYINT", "INT", "i.a <= ('1'::TINYINT)"),
        ("filter_cast", "BIGINT", "INT", "a = CAST(' 2 ' AS INT2)"),
        ("filter_negative_cast", "SMALLINT", "INT", "a < -1::INT2"),
        ("filter_parentheses", "INT", "INT", "a <> ((-1))"),
    )
}

APPROXIMATE_LITERAL_CASES = {
    "approximate_literals": "CREATE VIEW v AS SELECT 2e0, 10.00e-1, -15.15e2, +010.50e1,"
                            " 10000000000000000000e0, 999999999999999999999999999999e0;",
    "approximate_extremes": "CREATE VIEW v AS SELECT 1e308, 1e-323, 1e-324, 0.000e13;",
    "approximate_rounding": "CREATE VIEW v AS SELECT ROUND(2.675e0,2), TRUNCATE(-2.675e0,1);",
}

TRIGONOMETRIC_CASES = {
    "exact_trigonometry": "CREATE VIEW v AS SELECT SIN(-0.5), TAN(1), COS(0), ACOS(-0.75),"
                          " ASIN(2), COT(0), ATAN(NULL), DEGREES(1), RADIANS(90);",
    "approximate_trigonometry": "/* 🦀 */ CREATE VIEW v AS SELECT ((cos(CAST(0.25 AS DOUBLE)))) AS x,"
                                " sin(CAST(-0.0 AS DOUBLE PRECISION)), atan(CAST(NULL AS DOUBLE));",
    "mixed_trigonometry": "CREATE VIEW v AS SELECT COS(CAST(1 AS FLOAT8)), SIN(1),"
                          " COS(NULL), COS(CAST(1 AS DOUBLE));",
    "double_literal_scale": "CREATE VIEW v AS SELECT TAN(CAST(10 AS DOUBLE)),"
                            " COS(CAST(-123 AS DOUBLE)), SIN(CAST(0.0001 AS DOUBLE));",
}

COLUMN_VALUE_CASES = {
    "column_defaults": "CREATE TABLE t(id INT NOT NULL DEFAULT 1 PRIMARY KEY, amount SMALLINT DEFAULT -3,"
                       " active BOOLEAN DEFAULT TRUE, date_added DATE DEFAULT DATE '2000-01-01',"
                       " note VARCHAR DEFAULT 'can''t', missing INT DEFAULT NULL);"
                       " CREATE VIEW v AS SELECT * FROM t;",
    "repeated_defaults": "-- 🦀\nCREATE TABLE t(x INT DEFAULT (+001), y INT DEFAULT 1);"
                         " CREATE TABLE u(z INT NOT NULL DEFAULT 1); CREATE VIEW v AS SELECT * FROM t;",
    "numeric_lateness": "CREATE TABLE t(k BIGINT DEFAULT (+1) LATENESS -2, v INT NOT NULL LATENESS 0,"
                        " amount DECIMAL(7,2) LATENESS 1.25); CREATE VIEW v AS SELECT * FROM t;",
    "interval_lateness": "CREATE TABLE t(ts TIMESTAMP LATENESS INTERVAL '2 03:04:05.001' DAY TO SECOND,"
                         " d DATE LATENESS INTERVAL '2-3' YEAR TO MONTH); CREATE VIEW v AS SELECT * FROM t;",
    "fractional_lateness": "CREATE TABLE t(a TIMESTAMP LATENESS INTERVAL -1.25 SECOND,"
                           " b TIMESTAMP LATENESS INTERVAL '3.0012' SECOND); CREATE VIEW v AS SELECT * FROM t;",
    "table_numeric_literals": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, 1.20, -0.40, 3E1, 4.5E0 FROM t;",
    "table_text_literals": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT 'ab', '', 'c''d', X'Fd33', X'' FROM t;",
    "table_unicode_literals": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT 'é', '😀', 'a😀b', i FROM t;",
    "table_temporal_literals": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, DATE '2020-02-29',"
                               " TIME '12:00:01.030', TIMESTAMP '2000-03-30 12:00:00.3' FROM t;",
    "table_uuid_literal": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i,"
                          " UUID 'ffffffff-0000-1234-5678-aabbccddeeff' FROM t;",
    "table_filtered_literals": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i, 'x' AS c, 1.20 AS n"
                               " FROM t WHERE i = 1;",
    "temporal_defaults": "CREATE TABLE t(a TIME NOT NULL DEFAULT TIME '12:34:00',"
                         " b TIMESTAMP DEFAULT TIMESTAMP '2017-01-02 00:00:00.333');"
                         " CREATE VIEW v AS SELECT * FROM t;",
}

def connector_sql(connectors, *, output=False, settings=""):
    prop = json.dumps(connectors, ensure_ascii=False, indent=2).replace("'", "''")
    if output:
        return ("CREATE TABLE t(i INT); CREATE VIEW v WITH ('connectors' = '"
                + prop + "') AS SELECT * FROM t;")
    return ("CREATE TABLE t(i INT) WITH ('connectors' = '" + prop + "'" + settings
            + "); CREATE VIEW v AS SELECT * FROM t;")


CONNECTOR_CASES = {
    "connectors_pg": connector_sql([{"name": "input", "transport": {"name": "postgres_input",
        "config": {"uri": "postgres://host", "query": "SELECT '🦀'"}}}]),
    "connectors_invalid_pg": connector_sql([{"name": "input", "transport": {
        "name": "postgres_input", "config": {"uri": "", "query": ""}}}]),
    "connectors_kafka_avro": connector_sql([{"name": "stream", "transport": {
        "name": "kafka_input", "config": {"topic": "events", "extra": [1, {}]}},
        "format": {"name": "avro", "config": {"schema": "fixed", "registry_urls": ["url"]}}}]),
    "connectors_iceberg": connector_sql([{"name": "lake", "transport": {
        "name": "iceberg_input", "config": {"snapshot_id": 2, "datetime": "today"}}}]),
    "connectors_missing_name": connector_sql([{}, {"transport": [], "format": {}}]),
    "connectors_skip_unused": connector_sql([{"name": "a", "transport": {"name": "datagen",
        "config": {"skip_unused_columns": True}}}, {"name": "b", "transport": {"name": "datagen",
        "config": {"skip_unused_columns": False}}}], settings=", 'skip_unused_columns' = 'false'"),
    "connectors_output": connector_sql([{"name": "out", "transport": {
        "name": "http_output", "config": {"backpressur": True}},
        "format": {"name": "avro", "config": {}}}], output=True),
    "connectors_preprocessor": connector_sql([{"name": "in", "preprocessor": [
        {"name": "read_msg", "message_oriented": True, "config": {"zone": "west"}}]}]),
    "connectors_postprocessor": connector_sql([{"name": "out", "postprocessor": [
        {"name": "write_msg", "config": {}}]}], output=True),
    "connectors_soft_delete": connector_sql([{"name": "in", "soft_delete": True}]),
    "connectors_send_snapshot": connector_sql([{"name": "out", "send_snapshot": True}], output=True)
        .replace("CREATE VIEW v", "CREATE MATERIALIZED VIEW v"),
    "connectors_csv": connector_sql([{"name": "csv", "format": {"name": "csv", "config": {
        "delimiter": "¿", "escape": 169, "trim": "fields", "comment": None}}}]),
    "connectors_json_input": connector_sql([{"name": "in", "format": {"name": "json", "config": {
        "array": "true", "lines": "single", "update_format": "raw"}}}]),
    "connectors_json_output": connector_sql([{"name": "out", "transport": {"name": "redis_output",
        "config": {"key_separator": ":", "connection_string": "local"}}, "format": {"name": "json",
        "config": {"key_fields": ["i"], "tombstones_on_delete": True}}}], output=True),
    "connectors_delta_source": connector_sql([{"name": "snap", "transport": {"name": "delta_table_input",
        "config": {"uri": "table", "mode": "follow", "snapshot_filter": "id > 0", "cdc_order_by": "seq"}}}]),
    "connectors_parquet_output": connector_sql([{"name": "out", "transport": {"name": "file_output",
        "config": {"path": "sink"}}, "format": {"name": "parquet", "config": {"buffer_size_records": 1500}}}], output=True),
    "connectors_raw_input": connector_sql([{"name": "in", "format": {"name": "raw", "config": {
        "mode": "lines", "column_name": "i"}}}]),
    "connectors_unknown_format": connector_sql([{"name": "in", "format": {"name": "xml", "config": {}}}]),
    "connectors_wrong_direction": connector_sql([{"name": "in", "transport": {
        "name": "kafka_output", "config": {"topic": "events"}}}]),
    "connectors_s3": connector_sql([{"name": "in", "transport": {
        "name": "s3_input", "config": {"bucket_name": "example", "region": "west", "key": "rows"}}}]),
    "connectors_s2_source": connector_sql([{"name": "in", "transport": {"name": "s2_input", "config": {
        "start_from": {"TailOffset": 2}, "basin": "test", "auth_token": "example", "stream": "s"}}}]),
    "connectors_s2_sink": connector_sql([{"name": "out", "transport": {
        "name": "s2_output", "config": {"basin": "test", "stream": "events"}}}], output=True),
    "connectors_kafka_sink": connector_sql([{"name": "out", "transport": {"name": "kafka_output",
        "config": {"topic": "changes", "headers": [{"key": "k"}], "initialization_timeout": "4s"}}}], output=True),
    "connectors_dynamodb": connector_sql([{"name": "out", "transport": {"name": "dynamodb_output",
        "config": {"table": "changes", "region": "west", "write_mode": "transactional",
                   "batch_size": 100, "max_buffer_size": "4MiB"}}}], output=True),
    "connectors_postgres_sink": connector_sql([{"name": "out", "transport": {"name": "postgres_output",
        "config": {"mode": "cdc", "cdc_ts_column": "ts", "cdc_op_column": "op",
                   "max_buffer_size_bytes": 1024}}}], output=True),
    "connectors_postgres_cdc": connector_sql([{"name": "in", "transport": {"name": "postgres_cdc_input",
        "config": {"uri": "postgres://example/db", "publication": "events", "source_table": "items",
                   "batch": {"memory_budget_ratio": 0.5, "max_size": "32Mi"},
                   "memory_backpressure": {"resume_threshold": 0.4, "activate_threshold": 0.8}}}}]),
    "connectors_nats": connector_sql([{"name": "in", "transport": {"name": "nats_input", "config": {
        "stream_name": "events", "connection_config": {"server_url": "nats://example",
        "auth": {"user_and_password": {"user": "example"}}, "request_timeout": "10s"},
        "consumer_config": {"deliver_policy": "all", "max_expiry": {"secs": 1, "nanos": 2}}}}}]),
    "connectors_clock": connector_sql([{"transport": {"name": "clock", "config": {
        "clock_resolution": "0.5ns"}}}]),
    "connectors_url": connector_sql([{"transport": {"name": "url_input", "config": {
        "path": "https://example.com/file", "pause_linger": "2m30s"}}}]),
    "connectors_pubsub": connector_sql([{"transport": {"name": "pub_sub_input", "config": {
        "subscription": "changes", "snapshot": "snapshot-1", "connect_timeout_seconds": 10}}}]),
    "connectors_file_source": connector_sql([{"transport": {"name": "file_input", "config": {
        "path": "rows.csv", "buffer_size": "1.5KiB"}}}]),
    "connectors_delta_sink": connector_sql([{"transport": {"name": "delta_table_output", "config": {
        "uri": "file:///tmp/delta", "log_retention_duration": "interval ۳ weeks"}}}], output=True),
    "connectors_empty_view": connector_sql([], output=True),
    "connectors_omitted_config": connector_sql([{"name": "events", "transport": {
        "name": "kafka_input"}, "format": {"name": "json"}}]),
}

WARNING_SETTING_CASES = {
    "suppress_connector_warning": CONNECTOR_CASES["connectors_invalid_pg"]
        + " SET FELDERA_IGNORE_WARNING_INVALID_CONFIGURATION = true;",
    "keep_connector_warning": "SET FELDERA_WARNINGS_ARE_ERRORS = false;"
        + CONNECTOR_CASES["connectors_invalid_pg"],
    "silence_before_promotion": "SET FELDERA_WARNINGS_ARE_ERRORS = true;"
        + CONNECTOR_CASES["connectors_invalid_pg"]
        + " SET FELDERA_IGNORE_WARNING_INVALID_CONFIGURATION = true;",
    "suppress_deprecated_connector_property": "SET FELDERA_IGNORE_WARNING_DEPRECATED_CONNECTOR_PROPERTY = true;"
        + CONNECTOR_CASES["connectors_skip_unused"],
}

SUBQUERY_CASES = {
    name: "CREATE TABLE t(x INT NOT NULL, y INT); CREATE VIEW v AS " + query + ";"
    for name, query in {
        "cte_rename": "WITH c(a) AS (SELECT x FROM t) SELECT a AS value FROM c",
        "cte_chain": "WITH c AS (SELECT y AS z,x FROM t), d AS (SELECT z,x FROM c AS q)"
                     " SELECT * FROM d AS r",
        "cte_project_filter": "WITH c AS (SELECT * FROM t WHERE y > 0) SELECT x FROM c",
        "cte_fixed_column": "WITH c AS (SELECT * FROM t WHERE x=1), d AS (SELECT * FROM c)"
                            " SELECT * FROM d",
        "cte_values": "WITH c(a,b) AS (VALUES (1,2),(3,4)) SELECT * FROM c",
        "cte_aggregate": "WITH c AS (SELECT x, COUNT(*) AS n FROM t GROUP BY x) SELECT * FROM c",
        "cte_distinct": "WITH c(a) AS (SELECT DISTINCT y FROM t) SELECT a FROM c",
        "derived_reorder": "SELECT y,x FROM (SELECT * FROM t) q",
        "derived_alias_columns": "SELECT * FROM (SELECT x,y FROM t) q(a,b)",
        "derived_quoted_alias": 'SELECT * FROM (SELECT x FROM t) AS "My Table"',
        "derived_anonymous_chain": "SELECT * FROM (SELECT * FROM (SELECT x FROM t WHERE (y>0)))",
        "derived_anonymous_views": "SELECT * FROM (SELECT x FROM t);"
                                   " CREATE VIEW w AS SELECT * FROM (SELECT y FROM t)",
        "derived_with": "SELECT * FROM (WITH c AS (SELECT * FROM (SELECT x FROM t)) SELECT * FROM c)",
    }.items()
}

COMPILER_SETTING_CASES = {
    "flat_variant_on": "SET feldera_flat_variant = 'on';"
                       " CREATE TABLE t(v VARIANT); CREATE VIEW q AS SELECT * FROM t;",
    "flat_variant_off": "SET feldera_flat_variant = 'off';"
                        " CREATE TABLE t(v VARIANT); CREATE VIEW q AS SELECT * FROM t;",
    "positive_inputs": "SET ENFORCE_POSITIVE_INPUTS = TRUE;"
                       " CREATE TABLE t(x INT); CREATE VIEW q AS SELECT * FROM t;",
    "mixed_settings": "SET FELDERA_AVOID_STAR_JOINS = ON; SET FELDERA_LAZY_UPSERT = OFF;"
                      " SET FELDERA_WINDOW_SHARING_THRESHOLD = 3;"
                      " CREATE TABLE t(id INT NOT NULL PRIMARY KEY); CREATE VIEW v AS SELECT * FROM t;",
    "disabled_optimizations": "SET FELDERA_DISABLE_OPTIMIZATIONS = 'CreateStarJoins';"
                              " CREATE VIEW v AS SELECT 1 AS x;",
    "string_warning_policy": "SET FELDERA_WARNINGS_ARE_ERRORS = 'oFf';"
                             + CONNECTOR_CASES["connectors_invalid_pg"],
    "numeric_warning_policy": "SET FELDERA_IGNORE_WARNING_INVALID_CONFIGURATION = 1;"
                              + CONNECTOR_CASES["connectors_invalid_pg"],
}

SPLIT_CASES = {
    "split_columns": "CREATE TABLE t(a CHAR(3) NOT NULL, b VARCHAR(10), c VARCHAR);"
                     " CREATE VIEW v AS SELECT SPLIT(a), SPLIT(b), SPLIT(a,b), SPLIT(b,a),"
                     " SPLIT(a, ' '), SPLIT('fixed',c), SPLIT(b,NULL), SPLIT(NULL,a) FROM t;",
    "split_view_column": "CREATE TABLE t(a VARCHAR NOT NULL); CREATE VIEW s AS SELECT a FROM t;"
                         " CREATE VIEW v AS SELECT SPLIT(a,a) AS x, SPLIT(a,a) AS y FROM s;",
    "split_parts": "CREATE VIEW v AS SELECT SPLIT('1||2||||', '||'), SPLIT('a,b'),"
                   " SPLIT('é', ''), SPLIT(CAST('x' AS CHAR(2)), ' ');",
    "split_empty": "CREATE VIEW v AS SELECT SPLIT(''), SPLIT('', ''), SPLIT('', '|');",
    "split_nullable": "CREATE VIEW v AS SELECT SPLIT(NULL, ','), SPLIT('a', CAST(NULL AS CHAR(1)));",
    "split_unicode": "/* 🦀 */ CREATE VIEW v AS SELECT (SPLIT('🍌x🍌', '🍌')), SPLIT('a', '🍌'),"
                     " SPLIT(NULL, '🍌'), SPLIT('🍌', NULL);",
}

STRING_CAST_CASES = {
    "escaped_encodings": r"CREATE VIEW v AS SELECT E'a\nb', U&'x!0027y' UESCAPE '!',"
                         r" E'\uD800\uDC00', CAST(E'aé' AS VARBINARY),"
                         r" CAST(U&'\0041' AS BINARY(3)), OCTET_LENGTH(E'猫'), OCTET_LENGTH('猫');",
    "escaped_columns": r"CREATE TABLE t(i INT, s VARCHAR DEFAULT E'a\nb');"
                       r" INSERT INTO t VALUES (1, U&'x\0027y');"
                       r" CREATE VIEW v AS SELECT i, E'abc', U&'\D83D\DC00' FROM t;",
    "escaped_array": r"CREATE VIEW v AS SELECT ARRAY[E'\x41', U&'bb'], E'x' LIKE U&'x';",
    "escaped_rows": r"CREATE VIEW v AS VALUES (E'a'), (U&'bb'), (NULL);",
    "escaped_comparisons": "CREATE VIEW v AS SELECT 'a' = 'a ', 'a' <> 'A', E'a' <= U&'a ',"
                           " E'aa' > E'a', E'é' >= E'z', NULL < E'z', 'a' <> NULL;",
    "concat_nulls": "CREATE VIEW v AS SELECT CONCAT('x', NULL), CONCAT(NULL, NULL),"
                    " CONCAT_WS(NULL, 'x', 'y'), CONCAT_WS('.', NULL, NULL),"
                    " CONCAT_WS('.', '', NULL, '', 'x', '');",
    "concat_widths": "CREATE VIEW v AS SELECT CONCAT(CAST('x' AS CHAR(3)), 'y'),"
                     " CONCAT_WS(CAST('|' AS VARCHAR(4)), 'a'),"
                     " CONCAT_WS('::', CAST(NULL AS CHAR(3)), 'a', 'b'),"
                     " CONCAT_WS('.', CAST('x' AS VARCHAR), 'y');",
    "concat_precision_limit": "CREATE VIEW v AS SELECT CONCAT(CAST('x' AS VARCHAR(65535)), 'y'),"
                              " CONCAT(CAST('x' AS VARCHAR(65536)), 'y'),"
                              " CONCAT(''), CONCAT_WS('', '', '');",
    "oversized_string_declarations": "CREATE TABLE t(a CHAR(65537), b VARCHAR(2147483647),"
                                     " c BINARY(65537), d VARBINARY(65537)); CREATE VIEW v AS SELECT * FROM t;",
    "oversized_string_casts": "CREATE VIEW v AS SELECT CAST('x' AS CHAR(65537)),"
                              " CAST(X'BB' AS BINARY(65537)), CAST(NULL AS VARBINARY(2147483647)),"
                              " CONCAT(CAST('a' AS VARCHAR(65537)));",
    "character_width": "CREATE VIEW v AS SELECT CAST('éabc' AS CHAR(2)), CAST('é' AS CHAR(3)),"
                       " 'abc'::VARCHAR(0), CAST(('a'::CHAR(3)) AS VARCHAR);",
    "binary_width": "CREATE VIEW v AS SELECT X'0123'::BINARY(1), CAST('é' AS BINARY(3)),"
                    " CAST(X'AB' AS VARBINARY(4)), CAST('è' AS BINARY(1));",
    "binary_hex_text": "CREATE VIEW v AS SELECT CAST(X'ABCDEF' AS VARCHAR(3)),"
                       " CAST(X'0A' AS CHAR(4)), CAST(X'FF' AS TEXT);",
    "unbounded_bytes": "CREATE VIEW v AS SELECT CAST('Б' AS VARBINARY), X'0102'::BYTEA;",
    "cast_preserves_array_position": "CREATE VIEW v AS SELECT ARRAY[1], CAST('xy' AS VARCHAR(4));",
    "cast_reduces_sibling_array": "CREATE VIEW v AS SELECT ARRAY[1], CAST('xy'::CHAR(4) AS VARCHAR);",
    "string_affixes": "CREATE VIEW v AS SELECT STARTSWITH('abc ', 'abc'), ENDSWITH('abc', 'C'),"
                      " STARTSWITH('', ''), ENDSWITH(CAST('ab' AS CHAR(3)), 'b ');",
    "byte_affixes": "CREATE VIEW v AS SELECT STARTSWITH(X'0001', X'00'), ENDSWITH(X'FF', X''),"
                    " STARTSWITH(X'' , X'01'), ENDSWITH(CAST(X'01' AS BINARY(3)), X'00');",
    "null_affixes": "CREATE VIEW v AS SELECT ENDSWITH(NULL, NULL), STARTSWITH(CAST(NULL AS VARCHAR), 'a'),"
                    " STARTSWITH(X'01', NULL), ENDSWITH(NULL, X'AB');",
}


TABLE_PROPERTY_CASES = {
    "property_bucket_order": "CREATE TABLE t(id INT NOT NULL PRIMARY KEY, n INT DEFAULT 3)"
                             " WITH ('skip_unused_columns'='false','materialized'='true',"
                             " 'expected_size'='2','append_only'='true');"
                             " CREATE VIEW v AS SELECT n FROM t;",
    "table_properties": "CREATE TABLE t (id INT NOT NULL PRIMARY KEY, extra VARCHAR) WITH ("
                        "'materialized' = 'TrUe', 'append_only' = 'true', 'expected_size' = '101',"
                        " 'skip_unused_columns' = 'false'); CREATE VIEW v AS SELECT id FROM t;",
    "table_property_ranges": "-- 🦀\nCREATE TABLE t (x INT, y INT) WITH (\n"
                             "'expected_size' = '+0001', 'connectors' = '[ ]',\n"
                             "'skip_unused_columns' = 'TRUE'); CREATE VIEW v AS SELECT y FROM t;",
    "table_property_limits": "CREATE TABLE t (x INT) WITH ('expected_size' = '-9223372036854775808',"
                             " 'materialized' = 'false', 'append_only' = 'FALSE');"
                             " CREATE VIEW v AS SELECT * FROM t;",
}

INTERVAL_VALUE_CASES = {
    "interval_signed_strings": "CREATE LOCAL VIEW v AS SELECT INTERVAL '-1' DAY,"
                               " INTERVAL -'10-5' YEAR TO MONTH, INTERVAL -'-1' DAY,"
                               " INTERVAL +'1' DAY, INTERVAL +'-2' DAY, INTERVAL -'+3' DAY;",
    "interval_leading_units": "CREATE LOCAL VIEW v AS SELECT INTERVAL 3 WEEK AS w,"
                              " INTERVAL '2' QUARTER AS q, INTERVAL '-3.456789' SECOND AS s;",
    "interval_values_widen": "CREATE LOCAL VIEW v AS VALUES (INTERVAL '1' YEAR),"
                             " (INTERVAL '3' MONTH), (INTERVAL -'2-3' YEAR TO MONTH);",
    "interval_nullable_day": "CREATE LOCAL VIEW v AS VALUES (INTERVAL '2' DAY), (NULL);",
    "interval_derived_values": "CREATE LOCAL VIEW v AS SELECT * FROM (VALUES"
                               " (INTERVAL '1 01:02:03.123456' DAY TO SECOND),"
                               " (INTERVAL '0' SECOND)) AS q(i);",
    "interval_day_time_union": "CREATE LOCAL VIEW v AS SELECT * FROM (VALUES"
                               " (INTERVAL 1 MINUTES), (INTERVAL 5 HOUR), (INTERVAL 10 DAY),"
                               " (INTERVAL -14 SECONDS), (INTERVAL '1 2:03:04' DAY TO SECOND));",
    "interval_year_month_union": "CREATE LOCAL VIEW v AS SELECT * FROM (VALUES"
                                 " (INTERVAL 34 YEAR), (INTERVAL 3 MONTHS), (INTERVAL 6 YEARS),"
                                 " (INTERVAL -5 MONTHS), (INTERVAL -'10-5' YEARS TO MONTHS));",
    "interval_qualified_precision": "CREATE LOCAL VIEW v AS SELECT INTERVAL '1 02:03:04.12' DAY(3) TO SECOND(2),"
                                    " INTERVAL '001' MONTH(4), INTERVAL '0.001' SECOND(3,4);",
    "interval_repeated_rows": "CREATE LOCAL VIEW v AS VALUES (INTERVAL 5 DAY), (INTERVAL 5 DAY), (NULL);",
}

INTERVAL_ARITHMETIC_CASES = {
    "interval_clock": "CREATE VIEW v AS SELECT TIME '23:59:59.123456789' + INTERVAL '0.9' SECOND AS t,"
                      " CAST('01:02:03.1' AS TIME(3)) - INTERVAL '1' MONTH AS u;",
    "interval_clock_chain": "CREATE VIEW v AS SELECT ('00:00:01'::TIME - INTERVAL '48:10' HOUR TO MINUTE)"
                            " + INTERVAL 1 DAY AS t, INTERVAL '-2' MINUTES + '12:00:00'::TIME AS u;",
    "interval_clock_positions": "CREATE VIEW v AS SELECT\n (INTERVAL '1' DAY + (TIME '00:00:00' -"
                                " (INTERVAL '01:02:03.4' HOUR(2) TO SECOND(1)))) AS t;",
    "interval_clock_casts": "CREATE VIEW v AS SELECT '01:02:03.120'::TIME(3) AS t,"
                            " CAST('01:02:03.1200' AS TIME(3)) AS u, E'23:59:59'::TIME AS w;",
    "interval_clock_runtime_cast": "CREATE VIEW v AS SELECT '😄'::TIME AS t,"
                                   " INTERVAL '1' HOUR + CAST('25:00:00' AS TIME) AS u;",
    "interval_clock_null": "CREATE VIEW v AS SELECT NULL::TIME(2) AS t,"
                           " (CAST(NULL AS TIME(2)) + INTERVAL '3' SECOND(2,4)) - INTERVAL 1 DAY AS u;",
    "interval_numeric_calendar": "CREATE VIEW v AS SELECT TIMESTAMP '2024-01-31 10:23:45' + INTERVAL -10 MONTHS,"
                                 " INTERVAL 1.5 QUARTER + DATE '2023-10-31' AS d;",
    "interval_numeric_units": "CREATE VIEW v AS SELECT INTERVAL 1.5 WEEK + DATE '2000-01-01',"
                              " DATE '2024-01-01' - INTERVAL -1.5 DAY(1);",
    "interval_numeric_second": "CREATE VIEW v AS SELECT TIMESTAMP '2000-01-01 00:00:00.123456' +"
                               " INTERVAL (-1.23456789) SECOND(2,1),"
                               " TIMESTAMP '1960-01-01 00:00:00' - INTERVAL +00001 HOUR;",
    "interval_calendar": "CREATE VIEW v AS SELECT DATE '2024-02-29' + INTERVAL '1' YEAR AS y,"
                         " DATE '2024-03-31' + INTERVAL '-1' MONTH AS m;",
    "interval_partial_day": "CREATE VIEW v AS SELECT DATE '2001-01-01' - INTERVAL '23' HOURS AS a,"
                            " DATE '2001-01-01' + INTERVAL '-25' HOUR AS b;",
    "interval_compound": "CREATE VIEW v AS SELECT TIMESTAMP '2024-02-29 23:59:59.123456' + "
                         "INTERVAL '-0 01:02:03.45' DAY(2) TO SECOND(2) AS t,"
                         " DATE '2023-01-31' + INTERVAL '0-1' YEAR(2) TO MONTH AS d;",
    "interval_precision": "CREATE VIEW v AS SELECT DATE '2020-01-01' + INTERVAL '+001' DAY(1),"
                          " TIMESTAMP '2020-01-01 00:00:00.123456' - INTERVAL '1.000000000' SECOND(2,9);",
    "interval_chain": "CREATE VIEW v AS SELECT INTERVAL '2' DAYS + DATE '2001-01-31' - INTERVAL '3' WEEKS AS d;",
    "interval_timestamp": "CREATE VIEW v AS SELECT TIMESTAMP '1969-12-31 23:59:59.99' + INTERVAL '1.2' SECOND AS t,"
                          " TIMESTAMP '2024-01-31 00:00:00.123456' - INTERVAL '0.123456' SECOND AS m;",
}

TEMPORAL_TRUNCATION_CASES = {
    "truncate_columns": "CREATE TABLE t(d DATE NOT NULL, ts TIMESTAMP, tm TIME);"
                        " CREATE VIEW v AS SELECT DATE_TRUNC(d, QUARTER), TIMESTAMP_TRUNC(ts, SECOND),"
                        " TIME_TRUNC(tm, MINUTE) FROM t;",
    "truncate_filtered_dates": "CREATE TABLE t(d DATE, ts TIMESTAMP);"
                               " CREATE VIEW v AS SELECT DATE_TRUNC(d, YEAR), DATE_TRUNC(ts, YEAR) FROM t WHERE d IS NULL;",
    "truncate_dates": "CREATE VIEW v AS SELECT DATE_TRUNC(DATE '2000-01-01', CENTURY),"
                      " DATE_TRUNC(DATE '2001-05-23', QUARTER), DATE_TRUNC(DATE '2017-01-01', ISOYEAR),"
                      " DATE_TRUNC(DATE '2000-01-01', WEEK), DATE_TRUNC(CAST(NULL AS DATE), DAY);",
    "truncate_before_year_one": "CREATE VIEW v AS SELECT DATE_TRUNC(DATE '0001-01-01', WEEK),"
                                " DATE_TRUNC(DATE '2020-01-01', YEAR), 1+2;",
    "truncate_clocks": "CREATE VIEW v AS SELECT DATE_TRUNC(TIMESTAMP '1999-12-31 23:59:59.123', MONTH),"
                       " TIME_TRUNC(TIME '12:34:56.123456', SECOND),"
                       " TIMESTAMP_TRUNC(TIMESTAMP '1999-12-31 23:59:59.9', MINUTE);",
    "truncate_null_clocks": "CREATE VIEW v AS SELECT DATE_TRUNC(CAST(NULL AS TIMESTAMP), WEEK),"
                            " TIME_TRUNC(CAST(NULL AS TIME), HOUR), TIMESTAMP_TRUNC(CAST(NULL AS DATE), YEAR);",
    "truncate_promoted_columns": "CREATE TABLE t(d DATE NOT NULL, n DATE); CREATE VIEW v AS SELECT TIMESTAMP_TRUNC(d, SECOND), TIMESTAMP_TRUNC(n, WEEK) FROM t;",
    "truncate_promoted_null_column": "CREATE TABLE t(d DATE); CREATE VIEW v AS SELECT TIMESTAMP_TRUNC(d, HOUR) FROM t WHERE d IS NULL;",
    "truncate_promoted_date": "CREATE VIEW v AS SELECT TIMESTAMP_TRUNC(DATE '1970-01-02', HOUR),"
                              " TIMESTAMP_TRUNC(DATE '2000-02-29', ISOYEAR);",
}

EXTRACT_CASES = {
    "extract_columns": "CREATE TABLE t(d DATE NOT NULL, ts TIMESTAMP, tm TIME);"
                       " CREATE VIEW v AS SELECT EXTRACT(DAYOFYEAR FROM t.d) AS day_number,"
                       " EXTRACT(YEAR FROM ts), EXTRACT(NANOSECOND FROM tm) FROM t;",
    "extract_filtered_column": "CREATE TABLE t(ts TIMESTAMP, k INT);"
                               " CREATE VIEW v AS SELECT EXTRACT(EPOCH FROM ts) FROM t WHERE k > 1;",
    "extract_null_column": "CREATE TABLE t(ts TIMESTAMP);"
                           " CREATE VIEW v AS SELECT EXTRACT(EPOCH FROM ts) FROM t WHERE ts IS NULL;",
    "extract_null_date_column": "CREATE TABLE t(d DATE);"
                                " CREATE VIEW v AS SELECT EXTRACT(YEAR FROM d) FROM t WHERE d IS NULL;",
    "extract_calendar": "CREATE VIEW v AS SELECT EXTRACT(ISOYEAR FROM DATE '2019-12-30'),"
                        " EXTRACT(WEEK FROM DATE '2019-12-30'), EXTRACT(DAYOFWEEK FROM DATE '0001-01-01'),"
                        " EXTRACT(DAYOFYEAR FROM DATE '2000-02-29'), EXTRACT(CENTURY FROM DATE '2000-01-01');",
    "extract_clock": "CREATE VIEW v AS SELECT EXTRACT(MICROSECOND FROM TIME '13:30:25.575401'),"
                     " (EXTRACT(NANOSECOND FROM TIME '12:34:56.123456789')),"
                     " EXTRACT(EPOCH FROM TIMESTAMP '1969-12-31 23:59:59.987654');",
    "extract_interval": "CREATE VIEW v AS SELECT EXTRACT(YEAR FROM INTERVAL '-123-05' YEAR TO MONTH),"
                        " EXTRACT(MILLISECOND FROM INTERVAL '-14 15:16:17.456789' DAY TO SECOND),"
                        " EXTRACT(MONTH FROM INTERVAL -12 MONTH);",
    "extract_numeric_interval": "CREATE VIEW v AS SELECT EXTRACT(DAY FROM INTERVAL 2 WEEK),"
                                " EXTRACT(MONTH FROM INTERVAL 3 QUARTER), EXTRACT(SECOND FROM INTERVAL 2.5 SECOND);",
    "extract_null": "CREATE VIEW v AS SELECT EXTRACT(DAY FROM CAST(NULL AS TIMESTAMP)),"
                    " EXTRACT(YEAR FROM CAST(NULL AS DATE)), EXTRACT(HOUR FROM CAST(NULL AS TIME));",
    "extract_mixed_reduction": "CREATE VIEW v AS SELECT EXTRACT(YEAR FROM DATE '2000-01-01'),"
                               " EXTRACT(SECOND FROM TIME '12:34:56.12'), 1+2;",
    "extract_unreduced": "CREATE VIEW v AS SELECT EXTRACT(YEAR FROM DATE '2000-01-01'), 3/0;",
}

INTEGER_MOD_CASES = {
    "mod_widths": "CREATE TABLE t(i INT NOT NULL, j SMALLINT, b BIGINT);"
                  " CREATE VIEW v AS SELECT MOD(i,3), b % 123, MOD(7,j), MOD(i,b), MOD(b,i) FROM t;",
    "mod_filters": "CREATE TABLE bid(auction BIGINT, price BIGINT);"
                   " CREATE VIEW q2 AS SELECT auction,price FROM bid WHERE MOD(auction,123)=0;",
    "mod_null": "CREATE TABLE t(i INT NOT NULL, b BIGINT); CREATE VIEW v AS SELECT"
                " MOD(NULL,i), MOD(i,NULL), MOD(i,CAST(NULL AS BIGINT)), MOD(NULL::SMALLINT,b) FROM t;",
    "mod_fixed_input": "CREATE TABLE t(i INT NOT NULL, b BIGINT);"
                       " CREATE VIEW v AS SELECT MOD(i,2) FROM t WHERE i=42;"
                       " CREATE VIEW w AS SELECT MOD(b,2) FROM t WHERE b IS NULL;",
    "mod_parentheses": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT"
                       " (i % 3), ((i) % (123)), (i % (123)) FROM t;",
    "mod_promoted_filter": "CREATE TABLE t(i INT, b BIGINT);"
                           " CREATE VIEW v AS SELECT i FROM t WHERE (i % 3) < b;"
                           " CREATE VIEW w AS SELECT i FROM t WHERE MOD(i,5) > b;",
    "mod_constant_cast": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i FROM t"
                         " WHERE MOD(i,CAST(3 AS BIGINT)) >= 4;",
    "mod_self_test": "CREATE TABLE t(i INT, b BIGINT);"
                     " CREATE VIEW v AS SELECT i FROM t WHERE MOD(b,i) >= b%i;"
                     " CREATE VIEW w AS SELECT i FROM t WHERE MOD(i,3) <> i%3;",
    "computed_self_test": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i FROM t WHERE i+4 = 4+i;"
                          " CREATE VIEW w AS SELECT i FROM t WHERE i+4 < i+4;",
    "mod_comparison": "CREATE TABLE t(i INT NOT NULL,b BIGINT); CREATE VIEW v AS SELECT b FROM t"
                      " WHERE MOD(i,2) > MOD(b,5);",
    "computed_integer_filter": "CREATE TABLE t(i INT,j INT NOT NULL); CREATE VIEW v AS SELECT j FROM t"
                               " WHERE i+3 >= j*4;",
}

DECIMAL_PROJECTION_CASES = {
    "decimal_price": "CREATE TABLE bid(price BIGINT);"
                     " CREATE VIEW v AS SELECT 0.908 * price AS price, price * 0.50 AS reversed FROM bid;",
    "decimal_arithmetic": "CREATE TABLE t(i INT NOT NULL, d DECIMAL(8,2), e DECIMAL(36,24));"
                          " CREATE VIEW v AS SELECT d*i, d*e, d+i, 1.20-d, d*d FROM t;",
    "decimal_required": "CREATE TABLE t(d DECIMAL(7,2) NOT NULL, i SMALLINT NOT NULL);"
                        " CREATE VIEW v AS SELECT i+d, d-12, d*0.00 FROM t;",
    "decimal_filter": "CREATE TABLE t(i BIGINT, d DECIMAL(4,2));"
                      " CREATE VIEW v AS SELECT 0.908*i, i+d FROM t WHERE i=12;"
                      " CREATE VIEW w AS SELECT 0.908*i FROM t WHERE i IS NULL;",
    "decimal_identities": "CREATE TABLE t(d DECIMAL(5,2) NOT NULL, i INT);"
                          " CREATE VIEW v AS SELECT d*1, 1.0*d, d+0.00, 0+d, d-0.00, d*0, i-0.0 FROM t;",
    "decimal_boundary": "CREATE TABLE t(d DECIMAL(38,38), e DECIMAL(38,0), u BIGINT UNSIGNED);"
                        " CREATE VIEW v AS SELECT d*d, d+e, e*9223372036854775807, u*0.1 FROM t;",
    "decimal_identity_precision": "CREATE TABLE t(d DECIMAL(38,0));"
                                  " CREATE VIEW v AS SELECT d+0, d+0.0, d*1 FROM t;",
}

ARRAYS_OVERLAP_CASES = {
    "overlap_nulls": "CREATE VIEW v AS SELECT ARRAYS_OVERLAP(NULL,NULL),"
                     " ARRAYS_OVERLAP(ARRAY[1,2],ARRAY[3,NULL]),"
                     " ARRAYS_OVERLAP(CAST(NULL AS INTEGER ARRAY),ARRAY[1]);",
    "overlap_element_types": "CREATE VIEW v AS SELECT ARRAYS_OVERLAP(ARRAY['AA','B'],ARRAY['B']),"
                             " ARRAYS_OVERLAP(ARRAY[1e0], ARRAY[1e0]), ARRAYS_OVERLAP(ARRAY[NULL],ARRAY[NULL]);",
    "overlap_columns": "CREATE TABLE t(a INTEGER ARRAY, b INTEGER ARRAY NOT NULL);"
                       " CREATE VIEW v AS SELECT ARRAYS_OVERLAP(a,b), ARRAYS_OVERLAP(a,ARRAY[1]),"
                       " ARRAYS_OVERLAP(CAST(NULL AS INTEGER ARRAY),b) FROM t;",
    "overlap_nested_columns": "CREATE TABLE t(a ROW(x INT, y REAL) ARRAY, b ROW(u INT,v REAL) ARRAY,"
                              " m MAP<INTEGER,CHAR(1)> ARRAY, n MAP<INTEGER,VARCHAR(4)> ARRAY);"
                              " CREATE VIEW v AS SELECT ARRAYS_OVERLAP(a,b), ARRAYS_OVERLAP(m,n) FROM t;",
    "overlap_row_schema": "CREATE TABLE t(a ROW(xs INT ARRAY, m MAP<INTEGER,CHAR(3)>, d DECIMAL(8,2)) ARRAY);"
                          " CREATE VIEW v AS SELECT ARRAYS_OVERLAP(a,a) FROM t;",
    "overlap_precisions": "CREATE TABLE t(a TIMESTAMP(1) ARRAY, b TIMESTAMP(6) ARRAY,"
                          " c BINARY(1) ARRAY, d BINARY(3) ARRAY);"
                          " CREATE VIEW v AS SELECT ARRAYS_OVERLAP(a,b), ARRAYS_OVERLAP(c,d) FROM t;",
    "overlap_parentheses": "CREATE TABLE t(a INTEGER ARRAY, b INTEGER ARRAY, i INT NOT NULL);"
                           " CREATE VIEW v AS SELECT ((ARRAYS_OVERLAP(a,b))), ((i)), ((i+1)), (42) FROM t;",
    "overlap_folded_sibling": "CREATE VIEW v AS SELECT 1+2, ARRAYS_OVERLAP(ARRAY[1],ARRAY[2]);",
}

FLOAT_PREDICATE_CASES = {
    "float_predicate_literals": "CREATE VIEW v AS SELECT IS_INF(NULL), IS_NAN(2.00), IS_INF(CAST(2 AS BIGINT)),"
                                " IS_NAN(1e0), IS_INF(CAST(NULL AS REAL));",
    "float_predicate_columns": "CREATE TABLE t(a REAL, b DOUBLE NOT NULL, c BIGINT, d DECIMAL(12,3));"
                               " CREATE VIEW v AS SELECT IS_INF(a), IS_NAN(b), IS_INF(c), IS_NAN(d) FROM t;",
    "float_predicate_filter": "CREATE TABLE t(i BIGINT, d DOUBLE);"
                              " CREATE VIEW v AS SELECT IS_INF(i) AS f FROM t WHERE i=1;"
                              " CREATE VIEW w AS SELECT IS_NAN(i) AS f FROM t WHERE i IS NULL;"
                              " CREATE VIEW x AS SELECT IS_INF(d) AS f FROM t WHERE d IS NULL;",
    "float_predicate_casts": "CREATE VIEW v AS SELECT IS_INF('-Infinity'::DOUBLE), IS_NAN(CAST('NaN' AS REAL)),"
                             " IS_INF(-1.7976931348623157e308::REAL);",
    "float_predicate_failed_cast": "CREATE VIEW v AS SELECT IS_NAN('nan'::DOUBLE), IS_INF('-Infinity'::DOUBLE),"
                                   " IS_INF(3);",
    "float_predicate_arithmetic": "CREATE VIEW v AS SELECT IS_INF(1e0/0e0), IS_NAN(0e0/0e0),"
                                  " IS_NAN(-0e0/0e0), IS_NAN(0e0/-0e0), IS_NAN(1e0+2e0);",
}

MAKE_DATE_CASES = {
    "make_date_literals": "CREATE VIEW v AS SELECT MAKE_DATE(2000, 2, 29), MAKE_DATE(1900, 2, 29),"
                          " MAKE_DATE(0, 2, 30), MAKE_DATE(-2, 2, 29);",
    "make_date_nullable_columns": "CREATE TABLE t(y INT, m TINYINT NOT NULL, d BIGINT);"
                                  " CREATE VIEW v AS SELECT MAKE_DATE(y,m,d) AS dt FROM t;",
    "make_date_mixed_columns": "CREATE TABLE t(y INT NOT NULL, m INT UNSIGNED);"
                               " CREATE VIEW v AS SELECT MAKE_DATE(y,1,1), MAKE_DATE(y,m,1) FROM t;",
    "make_date_unsigned_year": "CREATE VIEW v AS SELECT MAKE_DATE(CAST(2020 AS UNSIGNED),1,1),"
                               " MAKE_DATE(3::SMALLINT UNSIGNED,10,10);",
    "unsigned_literal_casts": "CREATE VIEW v AS SELECT (CAST((2020) AS INTEGER UNSIGNED)),"
                              " CAST(1 AS BIGINT UNSIGNED), CAST(123 AS TINYINT UNSIGNED);",
    "make_date_nulls": "CREATE VIEW v AS SELECT MAKE_DATE(CAST(1 AS SMALLINT), CAST(1 AS BIGINT), NULL),"
                       " MAKE_DATE(2020,1,CAST(NULL AS INTEGER));",
}

BLACKBOX_CASES = {
    "blackbox_literals": "CREATE VIEW v AS SELECT BLACKBOX('blah'), BLACKBOX(1), BLACKBOX(TRUE),"
                         " BLACKBOX(1e0), BLACKBOX(1.0);",
    "blackbox_columns": "CREATE TABLE t(a INT ARRAY, b VARCHAR, x INT, d DECIMAL(5,2));"
                        " CREATE VIEW v AS SELECT BLACKBOX(a), BLACKBOX(b), BLACKBOX(x), BLACKBOX(d) FROM t;",
    "blackbox_nested": "CREATE VIEW v AS SELECT BLACKBOX(ARRAY[2,3]), BLACKBOX(NULL),"
                       " BLACKBOX(BLACKBOX(1)), BLACKBOX(CAST(NULL AS INT));",
}

CLOCK_CONSTRUCTOR_CASES = {
    "make_time_seconds": "CREATE VIEW v AS SELECT MAKE_TIME(10,20,30), MAKE_TIME(10,20,30.25), MAKE_TIME(1,2,3.5e0);",
    "make_timestamp_literals": "CREATE VIEW v AS SELECT MAKE_TIMESTAMP(2024,2,29,1,2,3.5),"
                               " MAKE_TIMESTAMP(0,12,31,24,59,3.5e0);",
    "clock_constructor_columns": "CREATE TABLE t(y BIGINT, m TINYINT NOT NULL, d INT UNSIGNED, h INT, n INT NOT NULL, s REAL);"
                                 " CREATE VIEW v AS SELECT MAKE_TIME(h,n,s), MAKE_TIMESTAMP(y,m,d,h,n,s) FROM t;",
    "clock_constructor_nulls": "CREATE TABLE t(x BIGINT); CREATE VIEW v AS SELECT MAKE_TIME(x,1,NULL),"
                               " MAKE_TIME(1,CAST(NULL AS INTEGER),x), MAKE_TIMESTAMP(1,2,3,4,5,NULL),"
                               " MAKE_TIMESTAMP(NULL,2,3,4,5,x) FROM t;",
    "clock_constructor_decimal": "CREATE TABLE t(d DECIMAL(38,18));"
                                 " CREATE VIEW v AS SELECT MAKE_TIME(1,2,d), MAKE_TIMESTAMP(2024,2,29,1,2,d) FROM t;",
}

TIMESTAMP_DIFF_CASES = {
    **{f"datediff_{unit.lower()}": f"CREATE VIEW v AS SELECT DATEDIFF({unit}, DATE '2020-02-29', DATE '2019-03-01') AS d;"
       for unit in ("YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR",
                    "SQL_TSI_YEAR", "SQL_TSI_QUARTER", "SQL_TSI_MONTH", "SQL_TSI_WEEK", "SQL_TSI_DAY", "SQL_TSI_HOUR")},
    "timestampdiff_date": "CREATE VIEW v AS SELECT TIMESTAMPDIFF(MONTH, DATE '2001-02-02', DATE '2001-03-01') AS d;",
    "timestampdiff_scale": "CREATE VIEW v AS SELECT ((TIMESTAMPDIFF(SQL_TSI_WEEK, TIMESTAMP '2023-02-03',"
                           " TIMESTAMP '2022-02-03 01:02:03.000123'))) AS weeks;",
    "timestampdiff_mixed": "CREATE VIEW v AS SELECT TIMESTAMPDIFF(HOUR, TIME '12:00:00.123', DATE '2001-01-01');",
    "timestampdiff_nanos": "CREATE VIEW v AS SELECT TIMESTAMPDIFF(SQL_TSI_FRAC_SECOND,"
                           " TIME '00:00:00', TIME '00:00:01') AS ns;",
    "timestampdiff_units": "CREATE VIEW v AS SELECT TIMESTAMPDIFF(QUARTER, DATE '2001-01-01', DATE '2001-12-31'),"
                           " TIMESTAMPDIFF(YEAR, DATE '2001-01-01', DATE '2001-12-31');",
}

TEMPORAL_TEXT_CASES = {
    "format_columns": "CREATE TABLE t(d DATE, t TIME, z TIMESTAMP NOT NULL, f VARCHAR);"
                      " CREATE VIEW v AS SELECT FORMAT_TIMESTAMP('%Y', z), FORMAT_DATE(f, d),"
                      " FORMAT_TIME(f,t), FORMAT_TIMESTAMP(f,z) FROM t;",
    "format_known_null": "CREATE TABLE t(z TIMESTAMP, f VARCHAR); CREATE VIEW v AS SELECT"
                         " FORMAT_TIMESTAMP('%Y',z), FORMAT_TIMESTAMP(f,z) FROM t WHERE z IS NULL;",
    "format_column_warning": "CREATE TABLE t(d DATE, f VARCHAR); CREATE VIEW v AS SELECT"
                             " FORMAT_DATE('year',d), FORMAT_DATE(f, DATE '2025-01-02') FROM t;",
    "format_unicode_column": "CREATE TABLE t(z TIMESTAMP NOT NULL); CREATE VIEW v AS SELECT"
                             " FORMAT_TIMESTAMP('🍋%Y',z), FORMAT_TIMESTAMP('%M', z) FROM t;",
    "format_datetime": "CREATE VIEW v AS SELECT FORMAT_DATE('%F', DATE '2024-02-29'),"
                       " FORMAT_TIME('%T', TIME '13:05:09.123456'),"
                       " FORMAT_TIMESTAMP('%c', TIMESTAMP '2024-02-29 01:02:03');",
    "parse_datetime": "CREATE VIEW v AS SELECT PARSE_DATE('%F', '2024-02-29'),"
                      " PARSE_TIME('%T', 'noon'), PARSE_TIMESTAMP('%c', '');",
    "parse_nulls": "CREATE VIEW v AS SELECT PARSE_TIME('%T', NULL),"
                   " PARSE_DATE(NULL, 'tomorrow'), PARSE_TIMESTAMP('%F', CAST(NULL AS CHAR(4)));",
    "format_nulls": "CREATE VIEW v AS SELECT FORMAT_TIME(CAST(NULL AS VARCHAR(5)), TIME '12:34:56'),"
                    " FORMAT_TIMESTAMP('%T', NULL), FORMAT_DATE(NULL, CAST(NULL AS DATE));",
    "format_warnings": "CREATE VIEW v AS SELECT FORMAT_TIME('hour', TIME '13:05:09.123456'),"
                       " PARSE_TIMESTAMP('%F', '%Y'), PARSE_DATE('', '%');",
    "datetime_unicode": "CREATE VIEW v AS SELECT PARSE_DATE('🍋', 'never'),"
                        " PARSE_TIMESTAMP('%F', '🍋%'), '🍋' AS fruit;",
    "format_implicit_casts": "CREATE VIEW v AS SELECT FORMAT_DATE('%Y', '2024-02-29'),"
                             " FORMAT_TIME('%T', '13:05:09.123456'),"
                             " FORMAT_TIMESTAMP('%T', '2024-02-29 01:02:03.000125');",
    "format_coerced_null": "CREATE VIEW v AS SELECT FORMAT_DATE(NULL, '2024-02-29'),"
                           " FORMAT_TIME('%T', CAST(NULL AS CHAR(3)));",
    "format_cast_with_array": "CREATE VIEW v AS SELECT FORMAT_DATE('%F', '2020-02-29'), ARRAY[1];",
}

ROUNDING_CASES = {
    "floor_ceil_integers": "CREATE VIEW v AS SELECT FLOOR(3), CEILING(-2147483648),"
                           " FLOOR(2147483648), CEIL(CAST(12 AS TINYINT));",
    "floor_ceil_decimals": "CREATE VIEW v AS SELECT CEIL(999.99), FLOOR(-0.010),"
                           " CEILING(-0.99), FLOOR(1.01::DECIMAL(5,2)), CEIL(9.00);",
    "floor_ceil_floats": "CREATE VIEW v AS SELECT FLOOR(2.67e0), CEIL(3.005::REAL),"
                         " (CEILING(CAST(-1.22 AS DOUBLE))), FLOOR(-(1.5::DOUBLE));",
    "floor_ceil_nulls": "CREATE VIEW v AS SELECT CEILING(NULL), FLOOR(CAST(NULL AS REAL)),"
                        " CEIL(CAST(NULL AS DECIMAL(6,3))), FLOOR(CAST(NULL AS INTEGER));",
    "round_float_widths": "CREATE VIEW v AS SELECT ROUND(15.15::REAL), ROUND(-15.15::DOUBLE,1),"
                          " TRUNCATE(CAST(-2.675 AS REAL),2), TRUNCATE((-(2.675::DOUBLE)),2);",
    "round_float_nulls": "CREATE VIEW v AS SELECT ROUND(CAST(3 AS DOUBLE), NULL),"
                         " TRUNCATE(3::REAL,CAST(NULL AS INTEGER)), ROUND(NULL::REAL),"
                         " ROUND(CAST(NULL AS DOUBLE),1);",
    "round_signed_casts": "CREATE VIEW v AS SELECT ROUND(1.9::SMALLINT), TRUNCATE(123::TINYINT,-1),"
                          " ROUND(CAST(125 AS INTEGER),-1), ROUND(-15.5::BIGINT),"
                          " TRUNCATE(NULL::SMALLINT);",
    "round_exact_ties": "CREATE VIEW v AS SELECT ROUND(15.50), ROUND(-15.50),"
                        " TRUNCATE(-15.50), TRUNCATE(0.042, 2);",
    "round_negative_places": "CREATE VIEW v AS SELECT ROUND(125,-1), ROUND(-125,-1),"
                             " TRUNCATE(-125,-1), ROUND(0.00125,-38);",
    "round_integer_width": "CREATE VIEW v AS SELECT ROUND(2147483647,-1),"
                           " ROUND(-2147483648,-1), ROUND(9223372036854775807,-1);",
    "round_nulls": "CREATE VIEW v AS SELECT ROUND(NULL,NULL), ROUND(CAST(NULL AS BIGINT),2),"
                   " TRUNCATE(15.50,NULL), ROUND(3,CAST(NULL AS INTEGER));",
    "round_decimal_casts": "CREATE VIEW v AS SELECT ROUND(-1.555::DECIMAL(5,2),2),"
                           " TRUNCATE(CAST(1.555 AS DECIMAL(5,2)),1), ROUND(NULL::DECIMAL(6,3));",
    "round_array_projection": "CREATE VIEW v AS SELECT ARRAY[1,2], ROUND(1.555), TRUNCATE(19,-1);",
}

STRING_FUNCTION_CASES = {
    "split_part_index": "CREATE VIEW v AS SELECT SPLIT_PART('a~~b~~', '~~', -2), "
                       "SPLIT_PART('abc', '', 0), SPLIT_PART('abc', 'abc', 2);",
    "split_part_null": "CREATE VIEW v AS SELECT SPLIT_PART(NULL, 'x', 1), SPLIT_PART('x', NULL, 1), "
                      "SPLIT_PART('x', 'y', NULL), SPLIT_PART('x', 'y', CAST(NULL AS INTEGER));",
    "split_part_unicode": "CREATE VIEW v AS SELECT SPLIT_PART('猫🐍猫', '🐍', 2);",
    "string_length_aliases": "CREATE VIEW v AS SELECT LEN('é '), LENGTH(''), CHAR_LENGTH(NULL), "
                            "CHARACTER_LENGTH(CAST(NULL AS CHAR(7))), ASCII('猫'), ASCII('');",
    "string_case": "CREATE VIEW v AS SELECT REVERSE('é a'), UPPER('a-Z'), LOWER('ABC '), "
                   "INITCAP('99HELLO éWORLD'), REVERSE(CAST(NULL AS CHAR(2)));",
    "string_hash_bytes": "CREATE VIEW v AS SELECT MD5('Féldera'), MD5(X'FFAB'), MD5(NULL), "
                         "OCTET_LENGTH(X'00FF'), OCTET_LENGTH('é'), OCTET_LENGTH(CAST(NULL AS VARCHAR(4)));",
    "string_binary_coercion": "CREATE VIEW v AS SELECT LENGTH(X'01AB'), REVERSE(X'FF01'), "
                              "UPPER(X'9A'), ASCII(X'03');",
}

PATTERN_CASES = {
    "like_wildcards": "CREATE VIEW v AS SELECT 'indio' LIKE 'in__o', '' NOT LIKE '_%',"
                      " 'abc' NOT LIKE 'a%d', 'a''b' LIKE 'a''_';",
    "like_escapes": "CREATE VIEW v AS SELECT 'h%eye' LIKE 'h#%%' ESCAPE '#',"
                    " 'a_b' NOT LIKE 'a!_b' ESCAPE '!', '!!' LIKE '!!!!' ESCAPE '!';",
    "like_nulls": "CREATE VIEW v AS SELECT NULL LIKE NULL, 'x' NOT ILIKE NULL,"
                  " 'x' LIKE 'x' ESCAPE NULL, CAST(NULL AS VARCHAR) LIKE 'abc';",
    "like_case": "CREATE VIEW v AS SELECT '猫é' LIKE '_é', 'Hawkeye' ILIKE 'h%EYE',"
                 " 'ABC' NOT ILIKE '_z_' AS \"true\";",
}

STRING_SLICE_CASES = {
    "slice_unicode": "CREATE VIEW v AS SELECT LEFT('éhéllo', 2), RIGHT('éhéllo', 3),"
                     " SUBSTRING('éhéllo' FROM -1 FOR 4), SUBSTR('éhéllo', -2, 1);",
    "slice_binary": "CREATE VIEW v AS SELECT SUBSTRING(X'1234AB' FROM 2 FOR 2),"
                    " SUBSTR(X'1234AB', 0, 2), LEFT(X'FF', -1), RIGHT(X'0102', 8);",
    "slice_nullable": "CREATE VIEW v AS SELECT LEFT(CAST(NULL AS VARCHAR(3)), 1),"
                      " SUBSTRING(NULL, 3), SUBSTR('abc', CAST(NULL AS INT)), RIGHT('x', NULL);",
    "slice_negative_index": "CREATE VIEW v AS SELECT SUBSTR('abc', -4, 0), SUBSTR('abc', -3, 2),"
                            " SUBSTRING('abc' FROM 0 FOR 2), SUBSTR('abc', 1, -1);",
    "slice_nullable_length": "CREATE VIEW v AS SELECT SUBSTR('abc', -10, NULL),"
                             " SUBSTR(X'1234', -8, CAST(NULL AS INT)), ARRAY[1] AS a;",
    "slice_projected_literals": "CREATE VIEW v AS SELECT ARRAY[1] AS a, SUBSTRING('hello', 2) AS s,"
                                " RIGHT(X'FFAB', 1) AS b, 3.100 AS n, CAST(NULL AS BIGINT) AS i;",
}

LITERAL_ARRAY_CASES = {
    "quoted_array_projection": "CREATE VIEW v AS SELECT ARRAY '{1,-2,+3}' AS a,"
                               " ARRAY '{NULL,UNKNOWN}' AS b, UNKNOWN AS c;",
    "quoted_array_insert": "CREATE TABLE t(a INT ARRAY);\nINSERT INTO t VALUES (ARRAY '{1,2}');",
    "quoted_array_positions": "CREATE TABLE t(i INT);\nCREATE VIEW v AS SELECT"
                              " ((ARRAY '  {  -2,3}')) AS a, ARRAY '\t{1,\n2}' AS b;",
    "unknown_values": "CREATE VIEW v AS SELECT * FROM (VALUES (TRUE),(UNKNOWN)) AS t(b);",
    "array_slice_values": "CREATE VIEW v AS SELECT ARRAY_SLICE(ARRAY['a',NULL,'abc'], -2, 1) AS a,"
                          " ARRAY_SLICE(CAST(NULL AS INT ARRAY), 1, 2) AS b;",
    "array_slice_empty": "CREATE VIEW v AS SELECT ARRAY_SLICE(CAST(ARRAY() AS INT ARRAY), 1, 2);",
    "array_slice_indices": "CREATE TABLE t(a INTEGER ARRAY, s BIGINT NOT NULL, l SMALLINT);"
                           " CREATE VIEW v AS SELECT ARRAY_SLICE(a,s,l) AS r FROM t;",
    "array_reverse_shared_literal": "CREATE VIEW v AS SELECT ARRAY_SLICE(ARRAY[1,2],1,1) AS a,"
                                    " ARRAY_REVERSE(ARRAY[1,2]) AS b;",
    "array_slice_folded_sibling": "CREATE VIEW v AS SELECT ARRAY_SLICE(ARRAY[1,2],1,1) AS a,"
                                  " ARRAY_REVERSE(ARRAY[3,4]) AS b;",
    "array_reverse_values": "CREATE VIEW v AS SELECT ARRAY_REVERSE(ARRAY[3, NULL, -1, 3]),"
                            " ARRAY_REVERSE(ARRAY[X'01', X'AB']);",
    "array_distinct_values": "CREATE VIEW v AS SELECT ARRAY_DISTINCT(ARRAY[1.0, 2.00, 1.00]),"
                             " ARRAY_DISTINCT(ARRAY['zzz','a','zzz',NULL,NULL]);",
    "array_compact_values": "CREATE VIEW v AS SELECT ARRAY_COMPACT(ARRAY[NULL,1,2,NULL]),"
                            " ARRAY_COMPACT(ARRAY[TRUE, FALSE]);",
    "array_transform_nulls": "CREATE VIEW v AS SELECT ARRAY_REVERSE(CAST(NULL AS INTEGER ARRAY)),"
                             " ARRAY_DISTINCT(NULL), ARRAY_COMPACT(CAST(NULL AS INTEGER ARRAY));",
    "array_retained_temporal": "CREATE VIEW v AS SELECT ARRAY_REVERSE(ARRAY[TIMESTAMP '2020-01-01 00:00:00',NULL]),"
                               " ARRAY_DISTINCT(ARRAY[TIME '12:34:56', NULL]),"
                               " ARRAY_COMPACT(ARRAY[TIMESTAMP '2020-02-02 12:00:00']);",
    "array_retained_nulls": "CREATE VIEW v AS SELECT ARRAY_COMPACT(ARRAY[CAST(NULL AS INTEGER), NULL]),"
                            " ARRAY_COMPACT(\nARRAY[NULL, NULL]);",
    "array_retained_float": "CREATE VIEW v AS SELECT ARRAY_DISTINCT(ARRAY[1e0, 2e0, 1e0]),"
                            " ARRAY_REVERSE(ARRAY[1e0, NULL]);",
    "array_retained_after_division": "CREATE VIEW v AS SELECT 3 / 0, ARRAY_REVERSE(ARRAY[1,2]),"
                              " ARRAY_DISTINCT(ARRAY[2,2]), ARRAY_COMPACT(ARRAY[NULL,2]);",
    "array_column_nullable": "CREATE TABLE t(a INT ARRAY, b INT ARRAY NOT NULL);"
                             " CREATE VIEW v AS SELECT ARRAY_COMPACT(a), ARRAY_DISTINCT(b), ARRAY_REVERSE(a),"
                             " ARRAY_COMPACT(b), ARRAY_DISTINCT(a), ARRAY_REVERSE(b) FROM t;",
    "array_column_nested": "CREATE TABLE t(a DOUBLE ARRAY ARRAY NOT NULL, b VARCHAR ARRAY);"
                           " CREATE VIEW v AS SELECT ARRAY_DISTINCT(a), ARRAY_COMPACT(b) FROM t;",
    "array_column_identity": "CREATE VIEW t AS SELECT ARRAY[1,2,3] AS a;"
                             " CREATE VIEW v AS SELECT ARRAY_COMPACT(a) FROM t;",
    "array_column_null_elements": "CREATE VIEW t AS SELECT ARRAY[NULL, NULL] AS a;"
                                  " CREATE VIEW v AS SELECT ARRAY_COMPACT(a) FROM t;",
    "array_column_warning_ordinal": "CREATE VIEW t AS SELECT 1 AS id, ARRAY[2,3] AS a;"
                                    " CREATE VIEW v AS SELECT ARRAY_COMPACT(a) AS compacted FROM t;",
    "array_numeric_coercion": "CREATE VIEW v AS SELECT ARRAY[1.25, NULL, 3000000000] AS a;",
    "array_string_widths": "CREATE VIEW v AS SELECT ARRAY['a', 'hello', NULL] AS a;",
    "array_all_null": "CREATE VIEW v AS SELECT ARRAY[NULL, NULL] AS a;",
    "array_temporal": "CREATE VIEW v AS SELECT ARRAY[TIME '12:34:56.1234', NULL] AS a;",
    "array_folded_sibling": "CREATE VIEW v AS SELECT ((ARRAY[1, 2])) AS a, CARDINALITY(ARRAY[1, NULL]) AS n;",
    "array_length_temporal": "CREATE VIEW v AS SELECT ARRAY_LENGTH(ARRAY[TIME '12:34:56.1234']) AS n;",
    "trig_failed_reduction": "CREATE VIEW v AS SELECT 3 / 0, SIN(1.50), TAN((CAST(-1 AS DOUBLE))), SIN(NULL);",
    "array_failed_reduction": "CREATE VIEW v AS SELECT 3 / 0 AS quotient, ARRAY_SIZE(ARRAY[1, 2]) AS n;",
}


VALUES_CASES = {
    "values_aliased_duplicates": "CREATE VIEW v(i, s) AS VALUES (1,'aa'), (2,'bb'), (1,'aa');",
    "values_nullable_weights": "CREATE VIEW v AS VALUES (1), (NULL), (1), (NULL);",
    "values_unequal_widths": "CREATE VIEW v AS VALUES ('a',X'AB'), ('abc',X'AB12');",
    "values_time_precision": "CREATE VIEW v AS VALUES (TIME '12:34:56'), (TIME '12:34:56.123');",
    "values_uuid_null": "CREATE VIEW v AS VALUES (UUID 'abcdef01-0000-0000-0000-000000000000'), (NULL);",
    "values_after_table": "CREATE TABLE t(i INT); CREATE VIEW v AS VALUES (1), (3000000000);",
}

DERIVED_VALUES_CASES = {
    "derived_values_anonymous": "CREATE VIEW v AS SELECT * FROM (VALUES (1,2), (3,4));",
    "derived_values_single_alias": "CREATE VIEW v AS SELECT * FROM (VALUES (1), (NULL)) t;",
    "derived_values_projection": "CREATE VIEW v AS SELECT t.y, t.x AS i, t.y FROM"
                                  " (VALUES (1,'aa'), (NULL,'b'), (1,'aa')) t(x,y);",
    "derived_values_quoted": 'CREATE VIEW v AS SELECT * FROM (VALUES (1,2)) AS "T" ("A", "b");',
    "derived_values_drop_cast": "CREATE TABLE t(i INT); CREATE VIEW v AS SELECT b FROM"
                                 " (VALUES (CAST(NULL AS INT),1.20), (2,3.456)) r(a,b);",
    "derived_values_wildcard": "CREATE VIEW v AS SELECT ALL x, r.* FROM (VALUES 1, 1, 2) r(x);",
}

REGEX_CASES = {
    "regex_predicates": "CREATE VIEW v AS SELECT ('ab') RLIKE 'a',"
                        " (('ab' NOT RLIKE ('b'))) AS miss, 1 / 0;",
    "regex_predicate_nulls": "CREATE VIEW v AS SELECT NULL NOT RLIKE 'x',"
                             " 'ab' RLIKE NULL, '😀' NOT RLIKE NULL,"
                             " RLIKE('ab', NULL), 'x' RLIKE CAST(NULL AS VARCHAR),"
                             " ((CAST(NULL AS CHAR(2))) NOT RLIKE (CAST(NULL AS VARCHAR(8))));",
    "regex_predicate_warnings": "/* 🦀 */ CREATE VIEW v AS SELECT '😀' NOT RLIKE '(?=a)',"
                                " 'abc' RLIKE '😀(?=a)';",
    "regex_replace": r"CREATE VIEW v AS SELECT REGEXP_REPLACE('aab', 'a'),"
                     r" REGEXP_REPLACE('aab', '(a+)(b)', '$2$1');",
    "regex_match": "/* 🦀 */ CREATE VIEW v AS SELECT RLIKE('😀ab', '(?:😀|a)+'),"
                   " ((RLIKE('abc', 'b')));",
    "regex_null_arguments": "CREATE VIEW v AS SELECT REGEXP_REPLACE(NULL, 'x', 'y'),"
                            " REGEXP_REPLACE('foo', NULL), REGEXP_REPLACE('foo', 'o', NULL),"
                            " RLIKE(NULL, NULL);",
    "regex_typed_null": "CREATE VIEW v AS SELECT REGEXP_REPLACE(CAST(NULL AS VARCHAR), 'x'),"
                        " REGEXP_REPLACE('a', CAST(NULL AS VARCHAR), 'b'),"
                        " REGEXP_REPLACE('a', 'a', CAST(NULL AS VARCHAR)),"
                        " RLIKE('a', CAST(NULL AS VARCHAR)), RLIKE(CAST(NULL AS VARCHAR), 'a');",
    "regex_warnings": r"CREATE VIEW v AS SELECT RLIKE('a', '(?=a)'),"
                      r" REGEXP_REPLACE('a', '(a)\1'), RLIKE('x', 'a{3,1}'),"
                      r" RLIKE('x', '[(]'), RLIKE('x', '(?x) (?=a)'), RLIKE('x', '😀(?=a)');",
}

WILDCARD_CASES = {
    "qualified_exclusions": "CREATE TABLE t(a INT, b INT, c INT);"
                            ' CREATE VIEW v AS SELECT q.* EXCEPT (q.b, "c", q.b) FROM t AS q;',
    "simultaneous_replacements": "CREATE TABLE t(a INT, b INT, c INT);"
                                 " CREATE VIEW v AS SELECT * REPLACE (b AS a, a AS b) FROM t;",
    "replaced_name_collision": "CREATE TABLE t(a INT, b INT, c INT);"
                               " CREATE VIEW v AS SELECT b, * REPLACE (a AS b) FROM t;",
    "computed_replacements": "CREATE TABLE t(a INT, b INT, c INT);"
                             " CREATE VIEW v AS SELECT * REPLACE (a+b AS b, ABS(c) AS a) FROM t;",
    "literal_replacements": "CREATE TABLE t(a INT, b INT, c INT);"
                            " CREATE VIEW v AS SELECT * REPLACE (TRUE AS a, NULL AS b, 2 AS c) FROM t;",
    "values_exclusions": "CREATE VIEW v AS SELECT q.* EXCLUDE (b) FROM (VALUES (1,2),(3,4)) q(a,b);",
}

VALUES_SET_CASES = {
    "values_set_" + name: f"CREATE VIEW v AS SELECT * FROM (VALUES {left}) t(x)"
                          f" {op} SELECT * FROM (VALUES {right}) r(x);"
    for name, left, op, right in (
        ("union", "(1),(1)", "UNION", "(1),(3)"),
        ("union_all_shared", "(1),(2),(1)", "UNION ALL", "(1),(2),(1)"),
        ("union_shared_unique", "(1),(2)", "UNION", "(1),(2)"),
        ("except_shared", "(CAST(NULL AS INT)),(1)", "EXCEPT", "(CAST(NULL AS INT)),(1)"),
        ("except_all_shared", "(1),(2),(1)", "EXCEPT ALL", "(1),(2),(1)"),
        ("intersect_shared_duplicates", "(1),(1),(2)", "INTERSECT", "(1),(1),(2)"),
        ("intersect_all_shared", "(NULL),(2),(NULL)", "INTERSECT ALL", "(NULL),(2),(NULL)"),
        ("union_widens_nullability", "(1),(1)", "UNION", "(CAST(NULL AS INT)),(1)"),
        ("except_filters_nulls", "(1),(2)", "EXCEPT ALL", "(CAST(NULL AS INT)),(1)"),
        ("except_nullable_left", "(NULL),(2)", "EXCEPT", "(1),(2)"),
        ("intersect_nullable_left", "(NULL),(1)", "INTERSECT ALL", "(1),(2)"),
        ("time_precision", "(TIME '12:00:00'),(TIME '12:00:00.123')", "UNION ALL",
         "(TIME '12:00:00.12'),(TIME '12:00:00.456')"),
    )
}

VALUES_SET_CASES.update({
    "set_widens_signed_integer": "CREATE TABLE l(a SMALLINT NOT NULL, b INT);"
                                 " CREATE TABLE r(x BIGINT, y BIGINT NOT NULL); CREATE VIEW v AS"
                                 " SELECT t.* FROM l AS t EXCEPT ALL SELECT x,y FROM r;",
    "set_widens_successive_inputs": "CREATE TABLE l(a SMALLINT); CREATE TABLE r(x INT);"
                                    " CREATE TABLE s(y BIGINT); CREATE VIEW v AS"
                                    " SELECT a FROM l UNION ALL SELECT x FROM r UNION ALL SELECT y FROM s;",
    "set_widens_grouping_key": "CREATE TABLE l(a INT); CREATE TABLE r(x BIGINT); CREATE VIEW v AS"
                               " SELECT a FROM l GROUP BY a INTERSECT ALL SELECT x FROM r;",
    "set_multiple_nullable_fields": "CREATE TABLE l(a INT NOT NULL, b VARCHAR NOT NULL, c BIGINT NOT NULL);"
                                    " CREATE TABLE r(x INT, y VARCHAR, z BIGINT);"
                                    " CREATE VIEW v AS SELECT * FROM l EXCEPT SELECT * FROM r;",
    "set_multiple_input_casts": "CREATE TABLE l(a INT NOT NULL); CREATE TABLE r(x INT);"
                                " CREATE TABLE s(y INT NOT NULL); CREATE VIEW v AS"
                                " SELECT * FROM l UNION ALL SELECT * FROM r UNION ALL SELECT * FROM s;",
    "set_mixed_nullability": "CREATE TABLE l(a INT NOT NULL, b VARCHAR);"
                             " CREATE TABLE r(x INT, y VARCHAR NOT NULL); CREATE VIEW v AS"
                             " SELECT a AS n, b FROM l INTERSECT ALL SELECT x,y FROM r;",
})

VALUES_SET_CASES["values_set_shared_chain"] = (
    "CREATE VIEW v AS SELECT * FROM (VALUES (1),(2)) a(x)"
    " INTERSECT ALL SELECT * FROM (VALUES (3),(1)) b(x)"
    " INTERSECT ALL SELECT * FROM (VALUES (1),(2)) c(x);"
)

GROUPING_CASES = {
    "distinct_constants": "CREATE VIEW v AS SELECT DISTINCT SIN(1), SIN(2) AS x, 1+2 AS y;",
    "select_all": "CREATE TABLE t(a INT); CREATE VIEW v AS SELECT ALL a, a FROM t;",
    "group_after_inserts": "CREATE TABLE t(a INT, b INT); CREATE TABLE u(x INT);"
                          " INSERT INTO u VALUES (0); CREATE VIEW v AS SELECT DISTINCT b FROM t;"
                          " CREATE VIEW w AS SELECT a FROM t GROUP BY a;",
    "group_hidden_expression": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a FROM t GROUP BY a,ABS(b);",
    "group_computed_output": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT b AS x, a+b AS s FROM t GROUP BY b,a;",
    "distinct_over_group": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT DISTINCT a+b AS x,a+b AS y FROM t GROUP BY b,a;",
    "distinct_computed": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT DISTINCT a+b AS n FROM t;",
    "distinct_repeated": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT DISTINCT b AS x, b AS y FROM t;",
    "group_omitted": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT b AS y FROM t GROUP BY b,a;",
    "group_reordered": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT b,a FROM t GROUP BY a,b;",
    "group_filtered": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a FROM t WHERE b>1 GROUP BY a;",
    "group_fixed_computed_key": "CREATE TABLE t(a INT, b INT NOT NULL);"
                                " CREATE VIEW v AS SELECT ABS(b) AS k FROM t WHERE a=1 GROUP BY ABS(b), b, a+b;",
    "distinct_fixed_output": "CREATE TABLE t(a INT, b INT NOT NULL);"
                             " CREATE VIEW v AS SELECT DISTINCT ABS(b), b, ABS(b) FROM t WHERE b=1 GROUP BY a,ABS(b),b;",
    "group_synthetic_alias": 'CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a+b AS "$f0" FROM t GROUP BY ABS(b),a+b;',
    "filter_fixed_integer": "CREATE TABLE t(a SMALLINT, b SMALLINT NOT NULL);"
                            " CREATE VIEW v AS SELECT ABS(a),a+b,b/a,a*a FROM t WHERE a=-3;",
    "filter_identity_cast": "CREATE TABLE t(a INT, b INT NOT NULL); CREATE VIEW v AS SELECT a+b, b-a FROM t WHERE a=0;",
    "filter_batch_overflow": "CREATE TABLE t(a SMALLINT NOT NULL,b SMALLINT);"
                             " CREATE VIEW v AS SELECT a/a,a+a,a+b,ABS(a) FROM t WHERE a=32767;",
    "group_known_value": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a AS x,b AS y FROM t WHERE a=1 GROUP BY a,b;",
    "group_empty": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a,a FROM t WHERE FALSE GROUP BY a,b;",
    "distinct_strings": "CREATE TABLE t(a VARCHAR, b VARBINARY); CREATE VIEW v AS SELECT DISTINCT * FROM t;",
    "group_float_alias": "CREATE TABLE t(a REAL, b DOUBLE); CREATE VIEW v AS SELECT ABS(b) AS k FROM t GROUP BY k;",
    "distinct_nested": "CREATE TABLE t(a INT ARRAY, b ROW(x REAL, y VARCHAR)); CREATE VIEW v AS SELECT DISTINCT * FROM t;",
}

NULL_AND_COMPARISON_CASES = {
    "four_text_choices": "CREATE TABLE t(s VARCHAR NOT NULL); CREATE VIEW v AS SELECT s FROM t "
                         "WHERE s='y' OR s='a' OR s='b' OR s='x' OR s='a';",
    "literal_left": "CREATE TABLE t(a SMALLINT, b INT);"
                    " CREATE VIEW v AS SELECT b FROM t WHERE /* threshold */ ('5'::BIGINT) <= a;",
    "constant_filters": "CREATE TABLE t(a INT); CREATE VIEW v AS SELECT a FROM t WHERE 1 < 2;"
                        " CREATE VIEW w AS SELECT a FROM t WHERE 2 = 1;",
    "self_comparison": "CREATE TABLE t(a INT, b INT NOT NULL);"
                       " CREATE VIEW v AS SELECT a FROM t WHERE a = a;"
                       " CREATE VIEW w AS SELECT b FROM t WHERE b <> b;",
    "known_null": "CREATE TABLE t(a INT, b INT);"
                  " CREATE VIEW v AS SELECT ABS(a) AS x, b, a+b AS y FROM t WHERE a IS NULL;",
    "required_null_test": "CREATE TABLE t(a INT NOT NULL, b BOOLEAN);"
                          " CREATE VIEW v AS SELECT * FROM t WHERE a IS NULL;"
                          " CREATE VIEW w AS SELECT a FROM t WHERE ((t.b)) IS NOT NULL;",
    "nullable_row_casts": "CREATE VIEW v AS SELECT CAST(NULL AS ROW(x INT NOT NULL) ARRAY) AS a,"
                          " CAST(NULL AS MAP<INT, ROW(x INT NOT NULL)>) AS m;",
    "nested_nullable_cast": "CREATE VIEW v AS SELECT CAST(NULL AS ROW(a ROW(k INT) NULL) ARRAY) AS a;",
    "nullable_record_alias": "CREATE TYPE r AS (v VARCHAR NOT NULL); CREATE TYPE s AS (a r);"
                             " CREATE LOCAL VIEW v AS SELECT NULL::s AS result;",
    "named_null_casts": "CREATE TYPE r AS (x INT NOT NULL); CREATE TYPE s AS (a r NOT NULL);"
                        " CREATE VIEW v AS SELECT CAST(NULL AS s) AS u, CAST(NULL AS s ARRAY) AS v,"
                        " CAST(NULL AS MAP<INT, r>) AS w;",
}

CASES = {
    **JOIN_CASES,
    **NULL_AND_COMPARISON_CASES,
    "aggregate_known_null": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT SUM(a) AS s FROM t WHERE a IS NULL;",
    **GROUPING_CASES,
    **VALUES_CASES,
    **DERIVED_VALUES_CASES,
    **WILDCARD_CASES,
    **VALUES_SET_CASES,
    **STRING_FUNCTION_CASES,
    **PATTERN_CASES,
    **REGEX_CASES,
    **STRING_SLICE_CASES,
    **ROUNDING_CASES,
    **TEMPORAL_TEXT_CASES,
    **LITERAL_ARRAY_CASES,
    **ARRAYS_OVERLAP_CASES,
    **DECIMAL_PROJECTION_CASES,
    **INTEGER_MOD_CASES,
    **FLOAT_PREDICATE_CASES,
    **MAKE_DATE_CASES,
    **CLOCK_CONSTRUCTOR_CASES,
    **BLACKBOX_CASES,
    **TIMESTAMP_DIFF_CASES,
    **EXTRACT_CASES,
    **TEMPORAL_TRUNCATION_CASES,
    **INTERVAL_ARITHMETIC_CASES,
    **INTERVAL_VALUE_CASES,
    **TABLE_PROPERTY_CASES,
    **CONNECTOR_CASES,
    **SPLIT_CASES,
    **STRING_CAST_CASES,
    **WARNING_SETTING_CASES,
    **COMPILER_SETTING_CASES,
    **SUBQUERY_CASES,
    **COLUMN_VALUE_CASES,
    "runtime_integer_divide": "CREATE VIEW v AS SELECT 1 / 0, 2 / (1 / 0), (3 / 0) / 2;",
    **COLUMN_CAST_CASES,
    **TEMPORAL_COLUMN_CAST_CASES,
    **SAFE_COLUMN_CAST_CASES,
    **SAFE_LITERAL_CAST_CASES,
    **NUMERIC_COLUMN_CASES,
    **INTEGER_PROJECTION_CASES,
    **INTEGER_COMPARISONS,
    **TRIGONOMETRIC_CASES,
    **APPROXIMATE_LITERAL_CASES,
    "array_insert_permutation": "CREATE TABLE t(a BIGINT ARRAY,b INT);"
                                " INSERT INTO t(b,a) VALUES(5, ARRAY[(-3),-2,0]);"
                                " INSERT INTO t VALUES(ARRAY[9223372036854775807], 4);"
                                " CREATE VIEW v AS SELECT * FROM t;",
    "array_insert_elements": "CREATE TABLE t(a VARCHAR ARRAY, b DATE ARRAY);"
                             " INSERT INTO t VALUES(ARRAY['a','b'], ARRAY[DATE '1999-01-01',DATE '2000-02-29']);",
    "array_insert_decimal": "CREATE TABLE t(a DECIMAL(7,2) ARRAY,i INT NOT NULL);"
                            " INSERT INTO t VALUES(ARRAY[1.25,2.50],6);",
    "array_insert_multiline": "/* 🙂 */ CREATE TABLE t(a INT ARRAY, b BOOLEAN ARRAY);"
                              " INSERT INTO t VALUES(ARRAY[1,2],\n ARRAY [TRUE, FALSE]);"
                              " CREATE VIEW v AS SELECT b,a FROM t;",
    "qualified_wildcard": "CREATE TABLE t(a INT, b INT);"
                          " CREATE VIEW v AS SELECT q.*, a + b FROM t AS q;",
    "overlapping_wildcards": "CREATE TABLE t(a INT, a0 INT);"
                             " CREATE VIEW v AS SELECT a, q.*, a, q.* FROM t AS q;",
    "duplicate_constant_names": "CREATE VIEW v AS SELECT 1 AS a, 2 AS a, 3 AS a0;",
    "empty_duplicate_names": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a, a FROM t WHERE FALSE;",
    "duplicate_set_names": "CREATE TABLE t(a INT, b INT); CREATE TABLE u(a INT, b INT);"
                           " CREATE VIEW v AS SELECT a,a FROM t UNION ALL SELECT b,b FROM u;",
    "quoted_wildcard_names": 'CREATE TABLE t(a INT, b INT);'
                             ' CREATE VIEW c AS SELECT a AS "a""b", b AS "Mi`XeD" FROM t;'
                             ' CREATE VIEW v AS SELECT c.*, c.* FROM c;',
    "cast_null_scalars": "CREATE VIEW v AS SELECT CAST(NULL AS INT UNSIGNED) AS u,"
                         " CAST(NULL AS VARCHAR(3)) AS s, CAST(NULL AS CHAR) AS c,"
                         " CAST(NULL AS BINARY(2)) AS b, CAST(NULL AS DECIMAL(12,2)) AS d,"
                         " CAST(NULL AS REAL) AS r, CAST(NULL AS DOUBLE PRECISION) AS f,"
                         " CAST(NULL AS VARIANT) AS v;",
    "cast_null_temporal": "CREATE VIEW a AS SELECT CAST(NULL AS TIME(3)) AS t, CAST(NULL AS UUID) AS u;"
                          " CREATE VIEW b AS SELECT CAST(NULL AS TIMESTAMP) AS ts, CAST(NULL AS DATE) AS d,"
                          " CAST(NULL AS TIME) AS t, CAST(NULL AS UUID) AS u;",
    "cast_null_aliases": "CREATE VIEW v AS SELECT CAST((NULL) AS INT2) AS i,"
                         " CAST(NULL AS TEXT) AS s, CAST(NULL AS BYTEA) AS b, UNKNOWN AS flag;",
    "postfix_null": "CREATE VIEW v AS SELECT (NULL)::INT2 AS i, NULL::DECIMAL(12,2) AS n,"
                    " NULL::DATE AS d, NULL::VARCHAR(4) AS s, NULL::INT ARRAY AS a;",
    "postfix_null_slice": "CREATE VIEW v AS SELECT"
                          " ARRAY_SLICE(ARRAY[1,2], CAST(1 AS SMALLINT), NULL::BIGINT) AS a;",
    "postfix_null_values": "CREATE VIEW v(i, s) AS VALUES (NULL::BIGINT, 'a'), (2, NULL::VARCHAR(3));",
    "postfix_null_insert": "CREATE TABLE t(i BIGINT, s VARCHAR(12));"
                           " INSERT INTO t VALUES (1, NULL::VARCHAR(2)), (NULL::SMALLINT, 'b');",
    "cast_null_insert": "CREATE TABLE t(k BIGINT, s VARCHAR(12), b BOOLEAN);"
                        " INSERT INTO t VALUES (1, 'x', TRUE), (CAST(NULL AS SMALLINT), 'abc', UNKNOWN),"
                        " (2147483648, CAST(NULL AS VARCHAR(8)), NULL); CREATE VIEW v AS SELECT * FROM t;",
    "cast_null_precision": "CREATE TABLE t(b VARBINARY(8), n DECIMAL(6,2), t TIME);"
                           " INSERT INTO t VALUES (X'AB', 1.25, TIME '10:00:00.1'),"
                           " (X'1234', CAST(NULL AS DECIMAL(6,2)), TIME '11:00:00.123');",
    "unknown_insert": "CREATE TABLE t(b BOOLEAN, s VARCHAR);"
                      " INSERT INTO t VALUES (UNKNOWN, 'a'), (TRUE, 'abc'), (NULL, NULL);",
    "cast_null_numeric_widths": "CREATE TABLE t(a INT, b BIGINT, c DECIMAL(9,2)); INSERT INTO t VALUES"
                                " (1, CAST(NULL AS TINYINT UNSIGNED), CAST(NULL AS SMALLINT)),"
                                " (CAST(NULL AS INT UNSIGNED), CAST(NULL AS SMALLINT), 0.25);",
    "unicode_origins": "/* 😀 é */ CREATE TABLE t(a INT, b INT); /* 🦀 */"
                      " CREATE VIEW v AS SELECT a FROM t WHERE b > 1;",
    "unicode_identifiers": "CREATE TABLE Über(Á INT); CREATE VIEW Ä AS SELECT ÜBER.Á FROM über;",
    "unicode_record": '/*é*/ CREATE TYPE "😀" AS ("É" INTEGER); CREATE TABLE t(v "😀");',
    "unicode_alias": 'CREATE VIEW v AS SELECT 2 AS "Ž😀", 1 AS "É";',
    "unicode_literals": "CREATE VIEW v AS SELECT 'éé' AS a, (('🤖')) AS b, '🐕' AS c;",
    "unicode_insert": "CREATE TABLE t(a VARCHAR, b VARCHAR); INSERT INTO t(b,a) VALUES ('🤝', '👋👋');"
                      " INSERT INTO t VALUES ('é', '😀'); CREATE VIEW v AS SELECT * FROM t;",
    "unicode_assignment": "CREATE TABLE t(a INT, b BOOLEAN); INSERT INTO t VALUES ('🙂', '🙂');"
                          " INSERT INTO t VALUES ('bad', '🐆');",
    "unicode_null": "CREATE TABLE t(a INT, b VARCHAR); INSERT INTO t VALUES (NULL, '👋');",
    "unicode_tab": "\t/*😀*/ CREATE TABLE t(x INT, y INT);\tCREATE VIEW v AS SELECT y,x FROM t;",
    "set_union": SET_TABLES + "SELECT * FROM a UNION SELECT * FROM b;",
    "set_union_all": SET_TABLES + "SELECT * FROM a UNION ALL SELECT * FROM b;",
    "set_intersect_all": SET_TABLES + "SELECT * FROM a INTERSECT ALL SELECT * FROM b;",
    "set_minus": SET_TABLES + "SELECT x AS k FROM a EXCEPT SELECT p FROM b;",
    "set_minus_all": SET_TABLES + "SELECT * FROM a EXCEPT ALL SELECT * FROM b;",
    "set_except_chain": SET_TABLES + "SELECT x FROM a EXCEPT SELECT p FROM b EXCEPT SELECT n FROM c;",
    "set_intersect_chain": SET_TABLES + "SELECT * FROM a INTERSECT SELECT * FROM b INTERSECT SELECT * FROM c;",
    "set_chain": SET_TABLES + "SELECT x FROM a UNION ALL SELECT p FROM b UNION ALL SELECT n FROM c;",
    "set_mixed": SET_TABLES + "SELECT x FROM a UNION SELECT p FROM b INTERSECT SELECT n FROM c;",
    "set_filter": SET_TABLES + "SELECT y AS z FROM a WHERE x > 1 UNION ALL SELECT q FROM b;",
    "set_identity_names": "CREATE TABLE a(x INT); CREATE TABLE b(y INT);"
                          " CREATE VIEW v AS SELECT x AS n FROM a UNION DISTINCT SELECT y AS n FROM b;",
    "scalar_assignment_float": "CREATE TABLE t(x REAL, y DOUBLE); INSERT INTO t VALUES"
                               " ('NaN', 'what'), ('1e999', '-2e23'), ('', 'inf');",
    "scalar_assignment_text": "CREATE TABLE t(x CHAR(2), y VARCHAR, z VARCHAR(1));"
                              " INSERT INTO t VALUES (123, -42.5, TRUE), (2, 3.20, FALSE);",
    "scalar_assignment_bool": "CREATE TABLE t(x BOOLEAN); INSERT INTO t VALUES"
                              " (' True '), ('1'), ('YES'), ('False'), (NULL), ('1');",
    "scalar_assignment_numeric": "CREATE TABLE t(i INTEGER, r REAL, a BOOLEAN, b BOOLEAN);"
                                 " INSERT INTO t VALUES (TRUE,FALSE,2,-2.25),(FALSE,TRUE,0,0.00);",
    "scalar_assignment_narrow": "CREATE TABLE t(i TINYINT, u TINYINT UNSIGNED);"
                                " INSERT INTO t VALUES (128,-1), (-129,256);",
    "scalar_assignment_date_text": "CREATE TABLE t(x VARCHAR, y CHAR(5));"
                                   " INSERT INTO t VALUES (DATE '2024-01-01', TIME '23:59:59');",
    "scalar_assignment_binary_text": "CREATE TABLE t(x VARCHAR); INSERT INTO t VALUES (X'CAFE'), (X'');",
    "record_declaration": "CREATE TYPE pair AS (x INT NULL, y VARCHAR NOT NULL, z INT2);",
    "record_fields": 'CREATE TYPE pair AS (x INT, "Y" VARCHAR(12) NOT NULL);'
                     ' CREATE TABLE t(a pair, b pair NOT NULL, c pair ARRAY); CREATE VIEW v AS SELECT c, b, a FROM t;',
    "record_nested": "CREATE TYPE p AS (a INT);"
                     " CREATE TYPE q AS (foo p NOT NULL, bar p, baz p ARRAY, qux MAP<INT, p>); CREATE TABLE t(col q);",
    "record_temporal": "CREATE TYPE ticks AS (d TIME(2), t TIMESTAMP(3), a TIME(9) ARRAY);"
                       " CREATE TABLE input_rows(sample ticks);",
    "record_nominal": "CREATE TYPE p AS (a REAL, b BOOL, c DOUBLE); CREATE TYPE q AS (a p, b p, c p NOT NULL);"
                      " CREATE TABLE t(data q); CREATE VIEW v AS SELECT * FROM t;",
    "record_quoted": 'CREATE TYPE "Typ" AS ("a" BIGINT, "B" BIGINT, "T K" BOOLEAN);'
                     ' CREATE TABLE s(t "Typ"); CREATE VIEW v AS SELECT * FROM s;',
    "record_forward": "CREATE TABLE t(a foo_struct ARRAY); CREATE TYPE foo_struct AS (id BIGINT NOT NULL);",
    "record_warnings": "CREATE TYPE s AS (x DECIMAL, y NUMERIC); CREATE TYPE empty_alias AS VARCHAR;",
    "record_inline": "CREATE TABLE t(a ROW(x INTEGER, y VARCHAR), b ROW(p INTEGER NOT NULL),"
                     " c ROW(m REAL NULL, n VARCHAR ARRAY) ARRAY); CREATE VIEW v AS SELECT * FROM t;",
    "uuid_variant_columns": "CREATE TABLE t(a UUID, b VARIANT, c UUID NOT NULL, d VARIANT NOT NULL,"
                            " e UUID ARRAY, f MAP<INT, VARIANT>); CREATE VIEW v AS SELECT d, c, b, a FROM t;",
    "uuid_literal": "CREATE VIEW v AS SELECT UUID '11223344-AABB-1122-EEFF-FFEEDDCCBBAA' AS x,"
                    " UUID '00000000-0001-0002-0003-000000000004' AS y;",
    "uuid_insert": "CREATE TABLE t(a UUID); INSERT INTO t VALUES"
                   " (UUID '00112233-AaBb-0000-0000-000000000000'), (NULL);"
                   " INSERT INTO t VALUES ('invalid'), ('{00112233aabb00000000000000000000}'), ('invalid');",
    "variant_assignments": "CREATE TABLE t(a VARIANT); INSERT INTO t VALUES (1), (NULL);"
                           " INSERT INTO t VALUES ('test'); INSERT INTO t VALUES (1.25); INSERT INTO t VALUES (true);",
    "alias_forward_use": "CREATE TABLE t(a scores); CREATE TYPE scores AS INTEGER;"
                         " CREATE VIEW v AS SELECT * FROM t;",
    "alias_chain": "CREATE TYPE weights AS DECIMAL(12,3); CREATE TYPE rate AS weights;"
                   " CREATE TABLE t(a rate, b rate NOT NULL); CREATE VIEW v AS SELECT b FROM t;",
    "alias_collections": "CREATE TYPE a AS INT2; CREATE TYPE m AS MAP<STRING, a ARRAY>;"
                         " CREATE TABLE t(c m); CREATE VIEW v AS SELECT * FROM t;",
    "alias_warnings": "CREATE TABLE t(a NUMERIC); CREATE TYPE deca AS DECIMAL; CREATE TYPE nums AS INT ARRAY;"
                      " CREATE TABLE s(b DEC, c nums, d deca);",
    "alias_quoted": 'CREATE TYPE "MyTy" AS BIGINT; CREATE TABLE t(c "MyTy");',
    "alias_only": "CREATE TYPE a AS BOOLEAN; CREATE TYPE tm AS TIMESTAMP(2);",
    "temporal_fraction": "CREATE VIEW v AS SELECT TIME '23:59:59.123456789' AS t,"
                         " TIMESTAMP '1969-12-31 23:59:59.125000' AS ts, TIME '12:34:56.120' AS u;",
    "temporal_calendar": "CREATE VIEW v AS SELECT TIMESTAMP '1-1-1 0:0:0.000001' AS a,"
                         " TIMESTAMP '2020-02-29' AS b, TIME '1:2:3.' AS c, DATE '24-2-1' AS d;",
    "temporal_precision_cap": "CREATE VIEW v AS SELECT TIME '12:00:00.12345678908' AS a,"
                              " TIMESTAMP '2020-01-01 01:02:03.12345678901' AS b;",
    "temporal_insert": "CREATE TABLE t(t TIME, d TIMESTAMP); INSERT INTO t VALUES"
                       " (TIME '01:02:03.1', TIMESTAMP '0001-01-01 01:00:01'),"
                       " (TIME '12:34:56.700', TIMESTAMP '1969-12-31 23:59:59.000001'), (NULL, NULL);",
    "type_unspecified_decimal": "CREATE TABLE t(a DECIMAL, b DEC, c NUMERIC, d DECIMAL ARRAY, e MAP<NUMERIC,DECIMAL>);"
                                "\nINSERT INTO t VALUES (NULL, NULL, NULL, NULL, NULL);"
                                "\nCREATE TABLE s(d NUMERIC, e TIMESTAMP(2)); CREATE VIEW v AS SELECT * FROM s;",
    "type_aliases": "CREATE TABLE t(s TEXT, x STRING, b BYTEA, i INT2, j INT4, k INT8,"
                    " l INT64, m SIGNED, q BOOL, f FLOAT4, g FLOAT32, h FLOAT8, z FLOAT64, n NUMBER);"
                    "\nCREATE VIEW v AS SELECT b, i, q, f, z, n FROM t;",
    "type_alias_collections": "CREATE TABLE t(x INT2 ARRAY, d MAP<TEXT, FLOAT8 ARRAY>);"
                              "\nCREATE VIEW v AS SELECT d, x FROM t;",
    "type_standard_spellings": "CREATE TABLE t(x NUMERIC(38,10), y DECIMAL(8), z DEC(5,1),"
                               " d DOUBLE PRECISION, a TIME(2) WITHOUT TIME ZONE, b TIMESTAMP(0) WITHOUT TIME ZONE);",
    "decimal_projection": "CREATE VIEW v AS SELECT 1.00 AS a, .1 AS b, 000.0040 AS c,"
                          " -.00000012 AS d, -0.00 AS e, 2147483648. AS f;",
    "decimal_strings": "CREATE VIEW v AS SELECT DECIMAL '-001.00' AS a, DECIMAL '.00120' AS b,"
                       " DECIMAL '1E2' AS c, DECIMAL '00.0000000' AS z;",
    "decimal_widening": "CREATE TABLE t(d DECIMAL(13,3)); INSERT INTO t VALUES (1.23), (2.5), (42), (NULL), (-0.001);",
    "decimal_bigint": "CREATE TABLE t(d DOUBLE); INSERT INTO t VALUES (3), (2.0), (2147483648);",
    "decimal_precision_cap": "CREATE TABLE t(d DECIMAL(38,0)); INSERT INTO t VALUES"
                             " (12345678901234567890123456789012345678), (.99), (-.99), (.5), (-.501);",
    "decimal_assignment": "CREATE TABLE t(i INT, n DECIMAL(3,1)); INSERT INTO t VALUES"
                          " (123456789000.1, 2322.345), (-19.2, -100.55), (1.19, -9.999);",
    "assignment_numeric": "CREATE TABLE t(d DATE, i BIGINT, n DECIMAL(7,2), c CHAR(4), f REAL, g DOUBLE);"
                          "\nINSERT INTO t VALUES ('2020-02-29', '+123', -124, 'abcdef', 1, 9),"
                          " ('2000-01-01', '-2', 5, 'x', 0, 2);",
    "assignment_warnings": "CREATE TABLE t(i SMALLINT, d DATE, n DECIMAL(3,2));"
                           "\nINSERT INTO t VALUES ('-32769', '2020-02-30', 55),"
                           " ('hello', 'Bob''s', 42), ('hello', 'Bob''s', 42);"
                           "\nINSERT INTO t VALUES ('hello', 'Bob''s', 42);",
    "assignment_warning_order": "CREATE TABLE t(a INT, b INT); INSERT INTO t(b, a) VALUES ('one', 'two'), ('three', 'two');",
    "assignment_unsigned": "CREATE TABLE t(u INT UNSIGNED, i INT);"
                           "\nINSERT INTO t VALUES ('-0', '  +0002 '), ('4000000000', '03');",
    "assignment_dates": "CREATE TABLE t(d DATE); INSERT INTO t VALUES (DATE '2020-01-31'),"
                        " (DATE '1969-01-01'), (NULL); CREATE VIEW v AS SELECT * FROM t;",
    "assignment_decimal_strings": "CREATE TABLE t(d DECIMAL(4,2), i INT);"
                                  " INSERT INTO t(i, d) VALUES (1, ' 1.245 '), (2, '-99.995'),"
                                  " (3, ' bad '), (4, '1e2'), (5, '٩'), (6, '01.275'), (7, '1e-10');"
                                  " CREATE VIEW v AS SELECT * FROM t;",
    "assignment_decimal_precision": "CREATE TABLE t(d DECIMAL(38,10));"
                                    " INSERT INTO t VALUES ('1234567890123456789012345678.00000000005'),"
                                    " ('-.00000000005'), ('12345678901234567890123456789.0123456789');",
    "assignment_clock_strings": "CREATE TABLE t(i INT, tm TIME, ts TIMESTAMP);"
                                " INSERT INTO t VALUES (1, ' 23:59:59.12500 ', '2020-02-30 00:00:00'),"
                                " (2, '00:00:00.000000000001', '0097-02-16 17:32:01.000001');",
    "assignment_invalid_clocks": "CREATE TABLE t(tm TIME, ts TIMESTAMP);"
                                 " INSERT INTO t VALUES ('24:00:00', 'bad'), ('23:59:60', 'x.1234567'),"
                                 " ('08:09:10.', 'bad.٢٢٢٢٢٢٢'), ('12:30', '2020-01-01T00:00:00');",
    "assignment_date_bounds": "CREATE VIEW v AS SELECT DATE '0001-01-01' AS first_day,"
                              " DATE '9999-12-31' AS last_day, DATE '2024-02-29' AS leap_day;",
    "collection_identity": "CREATE TABLE t(a INT ARRAY); CREATE VIEW v AS SELECT * FROM t;",
    "collection_nested": "CREATE TABLE t(a INT ARRAY NOT NULL, b VARCHAR(4) ARRAY ARRAY NOT NULL, c INT ARRAY NOT NULL);",
    "collection_project": "CREATE TABLE t(m MAP<VARCHAR, INT> NOT NULL, n MAP<INT, VARCHAR ARRAY>);"
                          "\nCREATE VIEW v AS SELECT n, m FROM t;",
    "collection_shared": "CREATE TABLE t(a DOUBLE ARRAY, b MAP<INT, DOUBLE ARRAY>);"
                         "\nCREATE LOCAL VIEW intermediate AS SELECT b, a FROM t;"
                         "\nCREATE VIEW v AS SELECT a, a AS again FROM intermediate;",
    "collection_precision": "CREATE TABLE t(a TIME(2) ARRAY, b MAP<TIMESTAMP(3), TIME(2)>);",
    "constant_after_insert": "CREATE TABLE t(x INT); INSERT INTO t VALUES (3);"
                             "\nCREATE VIEW v AS SELECT 1 AS x, 1 + 1 AS y;",
    "constant_fields": "CREATE VIEW v AS SELECT 1 AS a, 2 AS b, TRUE AS c, 'Bob''s' AS d;",
    "constant_literal_types": "CREATE VIEW v AS SELECT NULL AS n, X'0f' AS b, 2147483648 AS i;",
    "constant_folded_fields": "CREATE VIEW v AS SELECT 1 + 2 AS x, TAN(1) AS t, -4 AS d;",
    "constant_field_names": 'CREATE VIEW v AS SELECT TRUE AS "True", FALSE AS "lower", 1, 1;',
    "constant_field_list": "CREATE VIEW v(a, b) AS SELECT 1, 'abc';",
    "insert_values": "CREATE TABLE t(a INT); INSERT INTO t VALUES (1), (-2), (NULL), (1);"
                     "\nCREATE VIEW v AS SELECT * FROM t;",
    "insert_permutation": "CREATE TABLE t(a INT, b INT); INSERT INTO t(b, a) VALUES (5, 2), (9, 3);"
                          "\nINSERT INTO t VALUES (3, 4);",
    "insert_heterogeneous_permutation": "CREATE TABLE t(i SMALLINT NOT NULL, d DATE, n DECIMAL(3,2));\n"
                                        "INSERT INTO t(d, n, i) VALUES (DATE '2020-01-02', 1.23, 1), (NULL, 3.45, 2);\n"
                                        "CREATE VIEW v AS SELECT i, d, n FROM t;",
    "insert_widths": "CREATE TABLE t(id BIGINT NOT NULL, flag BOOLEAN, s VARCHAR(20), b VARBINARY(4));"
                     "\nINSERT INTO t VALUES (1, TRUE, 'Bob''s', X'ABCD'), (2147483648, NULL, 'a', X'12');",
    "insert_null": "CREATE TABLE t(a INT); INSERT INTO t VALUES (NULL), (NULL);",
    "explicit_view_columns": "CREATE TABLE readings(x INT, y INT);\n"
                             "CREATE LOCAL VIEW swapped(a, b) AS SELECT y, x FROM readings;\n"
                             "CREATE MATERIALIZED VIEW stored AS SELECT b FROM swapped;",
    "named_constant": "CREATE VIEW v(answer) AS SELECT 42;",
    "inline_key": "CREATE TABLE readings(id BIGINT NOT NULL PRIMARY KEY, v INT);\n"
                  "CREATE VIEW output_rows AS SELECT * FROM readings;",
    "composite_key": "CREATE TABLE readings(a INT NOT NULL, b BIGINT NOT NULL, PRIMARY KEY (b, a));",
    "interleaved_key": "CREATE TABLE readings(a INT NOT NULL, PRIMARY KEY (a, b), b BIGINT NOT NULL);",
    "local_constant": "CREATE LOCAL VIEW one AS SELECT 5 AS five;",
    "materialized_constant": "CREATE MATERIALIZED VIEW one AS SELECT 5 AS five;",
    "view_kinds": "CREATE TABLE readings(x INT, y BIGINT);\n"
                  "CREATE LOCAL VIEW selected AS SELECT y FROM readings WHERE x > 2;\n"
                  "CREATE MATERIALIZED VIEW stored AS SELECT x, y FROM readings;",
    "view_chain": "CREATE TABLE readings(x INT NULL, y INT);\n"
                  "CREATE LOCAL VIEW selected AS SELECT * FROM readings;\n"
                  "CREATE MATERIALIZED VIEW stored AS SELECT * FROM selected;\n"
                  "CREATE VIEW reordered AS SELECT y, x FROM selected WHERE y > 5;\n"
                  "CREATE VIEW public_copy AS SELECT * FROM stored;",
    "constant_view_input": "CREATE LOCAL VIEW seed AS SELECT 1 AS n;\n"
                           "CREATE VIEW result AS SELECT n FROM seed;",
    "scalar_widths": "CREATE TABLE readings(t TIME, ts TIMESTAMP(6), f REAL NOT NULL, g REAL, "
                     "i TINYINT UNSIGNED, j SMALLINT UNSIGNED, k BIGINT UNSIGNED, "
                     "a BINARY, b VARBINARY, c BINARY(4), d VARBINARY(10));\n"
                     "CREATE VIEW samples AS SELECT d, c, b, a, k, j, i, g, f, ts, t FROM readings;",
    "temporal_precision": "CREATE TABLE times(t TIME(2), ts TIMESTAMP(3), full_time TIME(12), "
                          "full_timestamp TIMESTAMP(9));\n"
                          "CREATE TABLE more_times(t TIME(2) NOT NULL, ts TIMESTAMP(0));\n"
                          "CREATE VIEW repeated AS SELECT t, ts FROM times;",
    "character_date": "CREATE TABLE records(id INT NOT NULL, day DATE, label VARCHAR(24), tag CHAR(3));\n"
                      "CREATE VIEW result AS SELECT label, day, tag FROM records WHERE id > 2;",
    "string_projection": "CREATE TABLE names(id INT, name VARCHAR, prefix CHAR);\n"
                         "CREATE VIEW labels AS SELECT prefix, name FROM names;",
    "repeated_column": "CREATE TABLE sensors(id INT NOT NULL, y BIGINT);\n"
                       "CREATE VIEW visible AS SELECT id, id AS another FROM sensors;",
    "sum": METERS + "SELECT SUM(reading) AS total FROM meters;",
    "temporal_range_join": (
        "CREATE TABLE auctions(id BIGINT, opens TIMESTAMP NOT NULL, closes TIMESTAMP); "
        "CREATE TABLE bids(auction BIGINT, placed TIMESTAMP NOT NULL, price BIGINT); "
        "CREATE VIEW v AS SELECT a.id, b.price FROM auctions a, bids b "
        "WHERE a.id = b.auction AND b.placed BETWEEN a.opens AND a.closes;"
    ),
    "nested_auction_aggregates": (
        "CREATE TABLE a(k BIGINT, c BIGINT, opens TIMESTAMP NOT NULL, closes TIMESTAMP); "
        "CREATE TABLE b(k BIGINT, x BIGINT, placed TIMESTAMP NOT NULL); "
        "CREATE VIEW v AS SELECT q.c, AVG(q.final) FROM (SELECT MAX(b.x) AS final, a.c "
        "FROM a, b WHERE a.k = b.k AND b.placed BETWEEN a.opens AND a.closes "
        "GROUP BY a.k, a.c) q GROUP BY q.c;"
    ),
    "json_document_literals": (
        "CREATE VIEW j AS SELECT TO_JSON(PARSE_JSON(42)) AS encoded_number, "
        "TO_JSON(TRY_PARSE_JSON('invalid')) AS invalid, PARSE_JSON(NULL) AS missing, "
        "PARSE_JSON('null') AS json_null;"
    ),
    "json_document_columns": (
        "CREATE TABLE t(doc VARCHAR NOT NULL, opt VARCHAR, v VARIANT); "
        "CREATE VIEW j AS SELECT PARSE_JSON(doc) AS parsed, "
        "TO_JSON(TRY_PARSE_JSON(opt)) AS round_trip, TO_JSON(v) AS encoded FROM t;"
    ),
    "json_argument_coercions": (
        "CREATE TABLE t(x DECIMAL(8,3), flag BOOLEAN NOT NULL); "
        "CREATE VIEW j AS SELECT PARSE_JSON(x), TO_JSON(TRY_PARSE_JSON(flag)), "
        "PARSE_JSON(4), TRY_PARSE_JSON(TRUE), PARSE_JSON(CAST(NULL AS INT)) FROM t;"
    ),
    "json_unicode_projection": (
        "CREATE TABLE t(x INT, y INT, doc VARCHAR); "
        "CREATE VIEW j AS SELECT * REPLACE (x AS y), "
        "x + t.y AS total, TO_JSON(TRY_PARSE_JSON('😀')) AS encoded FROM t WHERE x > 0;"
    ),
    "merge_json_documents": (
        "CREATE TABLE docs(id BIGINT NOT NULL, initial_doc VARCHAR, patch_doc VARCHAR); "
        "CREATE VIEW merged_docs AS SELECT id, "
        "TO_JSON(VARIANT_MERGE(TRY_PARSE_JSON(initial_doc), "
        "TRY_PARSE_JSON(patch_doc))) AS merged FROM docs;"
    ),
    "legacy_json_documents": (
        "SET feldera_flat_variant = 'off'; CREATE TABLE t(doc VARCHAR, v VARIANT NOT NULL); "
        "CREATE VIEW j AS SELECT PARSE_JSON(doc) AS parsed, TRY_PARSE_JSON(doc) AS recovered, "
        "TO_JSON(v) AS encoded FROM t;"
    ),
    "hidden_self_join_group_keys": (
        "CREATE TABLE t(k INT, x BIGINT); CREATE VIEW v AS SELECT SUM(l.x), COUNT(r.x) "
        "FROM t l JOIN t r ON l.k = r.k GROUP BY l.k, r.k;"
    ),
    "hidden_group_key": (
        "CREATE TABLE t(k INT, category INT, price BIGINT); "
        "CREATE VIEW v AS SELECT MAX(price) AS final, category FROM t GROUP BY k, category;"
    ),
    "reordered_aggregate_outputs": (
        "CREATE TABLE t(x INT, ts TIMESTAMP); "
        "CREATE VIEW v AS SELECT AVG(x) AS a, CAST(ts AS DATE) AS d, AVG(x) AS b "
        "FROM t GROUP BY 2, x;"
    ),
    "aggregate_alias_matches_group_key": (
        "CREATE TABLE t(k INT, k_0 INT); "
        "CREATE VIEW v AS SELECT COUNT(*) AS k, MAX(k_0) AS k_0 FROM t GROUP BY k, k_0;"
    ),
    "distinct_aggregate_with_hidden_key": (
        "CREATE TABLE t(k INT, category INT); "
        "CREATE VIEW v AS SELECT DISTINCT COUNT(*) AS n, k, COUNT(*) AS copy "
        "FROM t WHERE k = 5 GROUP BY k, category;"
    ),
    "literal_group_key": (
        "CREATE TABLE t(k INT); CREATE VIEW v AS SELECT COUNT(*), 'abc' FROM t GROUP BY 'abc';"
    ),
    "daily_bid_statistics": (
        "CREATE TABLE bid(auction BIGINT, ts TIMESTAMP, price BIGINT); "
        "CREATE VIEW v AS SELECT auction, CAST(ts AS DATE) AS 'day', COUNT(*) AS n, "
        "COUNT(*) FILTER (WHERE price >= 10 AND price < 20) AS mid, "
        "MIN(price), MAX(price), AVG(price), SUM(price) FROM bid GROUP BY auction, CAST(ts AS DATE);"
    ),
    "filtered_average_key": (
        "CREATE TABLE t(k BOOLEAN, n DECIMAL(6,2)); "
        "CREATE VIEW v AS SELECT k, AVG(n) FILTER (WHERE k), COUNT(k) FROM t GROUP BY k;"
    ),
    "aliased_aggregate_key": (
        "CREATE TABLE t(k INT, ts TIMESTAMP); "
        "CREATE VIEW v AS SELECT CAST(ts AS DATE) AS k, AVG(k) FROM t GROUP BY 1;"
    ),
    "count": METERS + "SELECT COUNT(reading) AS samples FROM meters;",
    "count_star": METERS + "SELECT COUNT(*) AS samples FROM meters;",
    "filtered_count_star": METERS + "SELECT COUNT(*) AS samples FROM meters WHERE reading > 0;",
    "grouped": METERS + "SELECT sensor, SUM(reading) AS total FROM meters GROUP BY sensor;",
    "distinct": METERS + "SELECT COUNT(DISTINCT reading) AS samples FROM meters;",
    "filter": "CREATE TABLE readings (sensor INTEGER NOT NULL, temperature INTEGER NOT NULL);\n"
              "CREATE VIEW hot AS SELECT sensor FROM readings WHERE temperature > 20;",
    "reordered": "CREATE TABLE sensors (x INT NOT NULL, y INT NOT NULL);\n"
                 "CREATE VIEW high AS SELECT y, x FROM sensors WHERE x <= 13;",
    "multiline_constant": "-- one constant view\nCREATE VIEW one AS\nSELECT 3 + 4 AS seven;",
    "constant": "CREATE VIEW one AS SELECT 5 AS five;",
    "multiple_tables": "CREATE TABLE north (n INT NOT NULL);\n"
                       "CREATE VIEW northern AS SELECT n FROM north;\n"
                       "CREATE TABLE south (s BIGINT);\n"
                       "CREATE VIEW southern AS SELECT s FROM south WHERE s > 4;",
    "table_only": "CREATE TABLE empty_input (id INT NOT NULL);",
    "empty_filter": "CREATE TABLE meters (n INT);\n"
                    "CREATE VIEW never AS SELECT n FROM meters WHERE FALSE;",
    "two_views": "CREATE TABLE meters (id INT NOT NULL, level INT);\n"
                 "CREATE VIEW high AS SELECT id FROM meters WHERE level > 99;\n"
                 "CREATE VIEW low AS SELECT level, id FROM meters WHERE level <= 1;",
}


def validate(output, compiler, comparator, classpath):
    output.mkdir()
    catalog = Path(__file__).resolve().parents[1] / "sql-binder/src/system_catalog.json"
    options = json.loads(catalog.read_text())["context"]["options"]
    options["ioOptions"]["inputCircuit"] = False
    inputs = output / "inputs.jsonl"
    programs = output / "bound.jsonl"
    with inputs.open("x") as inputs_file, programs.open("x") as bound_file:
        for name, sql in CASES.items():
            filename = output / (name + ".sql")
            filename.write_text(sql)
            result = subprocess.run([compiler, "--emit-s1", filename], check=True, capture_output=True)
            program = json.loads(result.stdout)
            if program["id"] != str(filename):
                raise ValueError(f"{name}: unexpected bound program identity")
            inputs_file.write(json.dumps({
                "id": str(filename), "options": options, "program": sql,
                "submissions": [{"sql": sql, "many": True, "batch": 0}],
                "input_sha256": hashlib.sha256(sql.encode()).hexdigest(),
            }) + "\n")
            bound_file.write(json.dumps(program) + "\n")
    for side, flags in (("direct", ["capture"]), ("bound", ["replay-s1", programs])):
        subprocess.run(["java", "-ea", "-Xmx1g", "-Dfeldera.determinism.seamArtifacts=true",
                        "-Dfeldera.determinism.producer=binder-validation",
                        "-Dfeldera.determinism.runtime=binder-validation",
                        "-cp", classpath, "org.dbsp.sqlCompiler.compiler.sql.tools.CorpusDeterminism",
                        inputs, output / side, comparator, output / (side + "-artifacts"), *flags],
                       check=True)
    def records(side):
        with (output / side / "cases.jsonl").open() as source:
            return [json.loads(line) for line in source]
    expected, actual = records("direct"), records("bound")
    if len(expected) != len(CASES) or len(actual) != len(expected):
        raise ValueError("Incomplete downstream comparison")
    for left, right in zip(expected, actual):
        differences = [k for k in left.keys() | right.keys() if left.get(k) != right.get(k)]
        if differences:
            raise ValueError(f"{left['id']}: downstream difference in {sorted(differences)}")
    for name in CASES:
        filename = output / (name + ".sql")
        preview = subprocess.run([compiler, "--schema", filename], check=True, capture_output=True)
        direct = next(record for record in expected if record["id"] == str(filename))
        expected_schema = direct["schema"]
        for relation in expected_schema["inputs"] + expected_schema["outputs"]:
            for column in relation["fields"]:
                for key in ("unused", "default", "lateness"):
                    column.pop(key, None)
        if json.loads(preview.stdout) != expected_schema:
            raise ValueError(f"{name}: Rust schema preview differs from direct Java")
        golden = output / (name + "-java")
        golden.mkdir()
        plan = golden / "plan.json"
        subprocess.run(["java", "-ea", "-cp", classpath, "org.dbsp.sqlCompiler.CompilerMain",
                        "--gen2", "--je", "--errors", golden / "diagnostics.json", "--plan", plan, "--js", golden / "schema.json",
                        "--dataflow", golden / "dataflow.json", "-o", golden / "circuit.json",
                        filename], check=True)
        mixed = output / (name + "-mixed")
        compile_program(filename, mixed, compiler, classpath, "binder-validation")
        compare(golden, mixed, comparator)
        rust_plan = subprocess.run([compiler, "--emit-plan", filename], check=True, capture_output=True)
        if json.loads(rust_plan.stdout) != json.loads(plan.read_bytes()):
            raise ValueError(f"{name}: relational plan differs from direct Java")
    (output / "complete.json").write_text(json.dumps({"cases": list(CASES), "equal": True}) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compiler", required=True, type=Path)
    parser.add_argument("--comparator", required=True, type=Path)
    parser.add_argument("--classpath", required=True)
    args = parser.parse_args()
    validate(args.output, args.compiler, args.comparator, args.classpath)
