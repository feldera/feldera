"""Differential fixtures for SQL connector declarations and configuration decoding."""

import itertools
import json

BASES = {
    "PostgresReaderConfig": {"uri": "postgres://example/db", "query": "SELECT 1"},
    "KafkaInputConfig": {"topic": "events"},
    "IcebergReaderConfig": {
        "mode": "snapshot",
        "metadata_location": "s3://bucket/meta",
    },
    "AvroParserConfig": {},
    "AvroEncoderConfig": {},
    "HttpOutputConfig": {},
}


def add_config(records, name, label, config, *, pretty=False):
    document = [{"name": "probe 🦀", "transport": {"config": config}}]
    records.append(
        {
            "id": f"{name}/{label}",
            "config_class": name,
            "json": json.dumps(
                document, ensure_ascii=False, indent=2 if pretty else None
            ),
            "pointer": "/0/transport/config",
        }
    )


def field_cases(inventory, bases):
    records = []
    values = [
        None,
        False,
        True,
        -1,
        0,
        1,
        2,
        2147483647,
        2147483648,
        -2147483649,
        9223372036854775807,
        9223372036854775808,
        18446744073709551615,
        1.5,
        -0.5,
        "",
        " ",
        "0",
        "1",
        "-1",
        "1.5",
        "true",
        "TRUE",
        "false",
        "null",
        "bad",
        "🦀",
        [],
        [None],
        [1, "x"],
        {},
        {"a": None},
        {"a": []},
        {"a/b~🦀": {}},
        "\u2003",
        "\u00a0",
        "O'Reilly",
        "line\n\tvalue",
        1.0,
        0.0,
        2147483647.5,
        -2147483648.5,
        1e20,
        1e-20,
        " 1 ",
        "+1",
        "01",
        "True",
        "False",
        "TrUe",
        "NULL",
        " raw ",
        "\u001c",
        {"a": [None]},
        [1, {}],
    ]
    for schema in inventory["classes"]:
        name = schema["class"]
        if name not in bases:
            continue
        base = bases[name]
        add_config(records, name, "empty", {})
        add_config(records, name, "valid", base)
        for field in schema["fields"]:
            key = field["name"]
            for index, value in enumerate(values + field.get("enum_values", [])):
                add_config(
                    records,
                    name,
                    f"{key}/{index}",
                    base | {key: value},
                    pretty=index % 2 == 0,
                )
            add_config(
                records,
                name,
                f"missing/{key}",
                {k: v for k, v in base.items() if k != key},
            )
        for key in ["unknown", "a/b~c", "🦀", "registry"]:
            for index, value in enumerate(values):
                add_config(records, name, f"unknown/{key}/{index}", base | {key: value})
        # First deserialization error follows input order, not sorted field order.
        add_config(
            records, name, "two-errors", {"first_unknown": 1, **base, "last_unknown": 2}
        )

    return records


def cases(inventory):
    """Select every case before running either implementation; never filter failures."""
    records = field_cases(inventory, BASES)
    for topic, topics in itertools.product(
        [None, "", " ", "events"], [None, [], ["a"], ["a", "b"], [None]]
    ):
        add_config(
            records,
            "KafkaInputConfig",
            f"topics/{len(records)}",
            {"topic": topic, "topics": topics},
        )
    for name in ["AvroParserConfig", "AvroEncoderConfig"]:
        for schema, urls, token, user in itertools.product(
            [None, "schema"], [None, [], ["url"]], [None, "token"], [None, "user"]
        ):
            add_config(
                records,
                name,
                f"registry/{len(records)}",
                {
                    "schema": schema,
                    "registry_urls": urls,
                    "registry_authorization_token": token,
                    "registry_username": user,
                },
            )
        for update, cdc in itertools.product(
            [None, "raw", "debezium", "confluent_jdbc"], [None, "op"]
        ):
            if name == "AvroEncoderConfig":
                add_config(
                    records,
                    name,
                    f"cdc/{len(records)}",
                    {"update_format": update, "cdc_field": cdc},
                )
    for catalog, metadata, table in itertools.product(
        [None, "glue", "rest", "s3tables"], [None, "meta"], [None, "table"]
    ):
        for props in [
            {},
            {"glue.warehouse": "w", "rest.uri": "u", "s3tables.table-bucket-arn": "a"},
        ]:
            add_config(
                records,
                "IcebergReaderConfig",
                f"catalog/{len(records)}",
                {
                    "mode": "snapshot",
                    "catalog_type": catalog,
                    "metadata_location": metadata,
                    "table_name": table,
                    "snapshot_id": 1,
                    "datetime": "date",
                    **props,
                },
                pretty=True,
            )
    durations = [
        None,
        0,
        1.0,
        1.5,
        -1,
        18446744073709551615,
        18446744073709551616,
        "0",
        "+0",
        "",
        "+",
        "-1s",
        "1s0",
        "1h30m",
        "0.5ns",
        "1μs",
        "1µs",
        "1..5s",
        ".5s",
        "5.s",
        "s",
        "forever",
        "1 s",
        "1e3s",
        "1S",
        "18446744073709551615s999999999ns",
        "18446744073709551616s",
        [],
        {},
    ]
    for name, current, legacy in [
        ("KafkaInputConfig", "group_join_timeout", "group_join_timeout_secs"),
        ("AvroParserConfig", "registry_timeout", "registry_timeout_secs"),
        ("AvroEncoderConfig", "registry_timeout", "registry_timeout_secs"),
    ]:
        for field, value in itertools.product([current, legacy], durations):
            add_config(
                records, name, f"duration/{len(records)}", BASES[name] | {field: value}
            )
        for left, right in itertools.product([None, 1, "1s"], repeat=2):
            add_config(
                records,
                name,
                f"aliases/{len(records)}",
                BASES[name] | {current: left, legacy: right},
            )
    return records


def sql_cases(records):
    """Run every selected input through SQL with all four SET policy combinations."""
    modes = {
        "PostgresReaderConfig": ("transport", "postgres_input", True),
        "KafkaInputConfig": ("transport", "kafka_input", True),
        "IcebergReaderConfig": ("transport", "iceberg_input", True),
        "AvroParserConfig": ("format", "avro", True),
        "AvroEncoderConfig": ("format", "avro", False),
        "HttpOutputConfig": ("transport", "http_output", False),
        "CsvParserConfig": ("format", "csv", True),
        "CsvEncoderConfig": ("format", "csv", False),
        "JsonParserConfig": ("format", "json", True),
        "JsonEncoderConfig": ("format", "json", False),
        "RawParserConfig": ("format", "raw", True),
        "ParquetParserConfig": ("format", "parquet", True),
        "ParquetEncoderConfig": ("format", "parquet", False),
        "FileOutputConfig": ("transport", "file_output", False),
        "RedisOutputConfig": ("transport", "redis_output", False),
        "DeltaTableReaderConfig": ("transport", "delta_table_input", True),
        "PostgresCdcReaderConfig": ("transport", "postgres_cdc_input", True),
        "NatsInputConfig": ("transport", "nats_input", True),
        "KafkaOutputConfig": ("transport", "kafka_output", False),
        "S2InputConfig": ("transport", "s2_input", True),
        "S2OutputConfig": ("transport", "s2_output", False),
        "S3InputConfig": ("transport", "s3_input", True),
        "DynamoDBWriterConfig": ("transport", "dynamodb_output", False),
        "PostgresWriterConfig": ("transport", "postgres_output", False),
        "ClockConfig": ("transport", "clock", True),
        "UrlInputConfig": ("transport", "url_input", True),
        "PubSubInputConfig": ("transport", "pub_sub_input", True),
        "FileInputConfig": ("transport", "file_input", True),
        "DeltaTableWriterConfig": ("transport", "delta_table_output", False),
    }
    policies = {
        "enabled": "",
        "suppressed": "SET FELDERA_IGNORE_WARNING_INVALID_CONFIGURATION = true;\n",
        "promoted": "SET FELDERA_WARNINGS_ARE_ERRORS = true;\n",
        "suppressed_and_promoted": "SET FELDERA_IGNORE_WARNING_INVALID_CONFIGURATION = true;\nSET FELDERA_WARNINGS_ARE_ERRORS = true;\n",
    }
    for record in records:
        kind, name, is_input = modes[record["config_class"]]
        config = json.loads(record["json"])[0]["transport"]["config"]
        raw = json.dumps(
            [{"name": "probe 🦀", kind: {"name": name, "config": config}}],
            ensure_ascii=False,
            indent=2 if "\n" in record["json"] else None,
        )
        for policy, statements in policies.items():
            prefix = statements + (
                "CREATE TABLE t(x INT) WITH (\n  'connectors' = '"
                if is_input
                else "CREATE TABLE t(x INT);\nCREATE VIEW v WITH (\n  'connectors' = '"
            )
            suffix = (
                "');\nCREATE VIEW v AS SELECT * FROM t;\n"
                if is_input
                else "') AS SELECT * FROM t;\n"
            )
            yield {
                "id": record["id"] + "/" + policy,
                "config_class": record["config_class"],
                "json": raw,
                "pointer": f"/0/{kind}/config",
                "source": {
                    "program": prefix + raw.replace("'", "''") + suffix,
                    "line": prefix.count("\n") + 1,
                    "column": len(prefix.rsplit("\n", 1)[-1].encode("utf-16-le")) // 2,
                    "policy": policy,
                },
            }


def extended_sql_cases(inventory):
    bases = {
        name: {}
        for name in (
            "CsvParserConfig",
            "CsvEncoderConfig",
            "JsonParserConfig",
            "JsonEncoderConfig",
            "RawParserConfig",
            "ParquetParserConfig",
            "ParquetEncoderConfig",
            "FileOutputConfig",
            "RedisOutputConfig",
        )
    }
    bases["DeltaTableReaderConfig"] = {"mode": "snapshot", "uri": "file:///tmp/delta"}
    bases.update({
        "PostgresCdcReaderConfig": {"uri": "postgres://example/db", "publication": "events", "source_table": "items"},
        "NatsInputConfig": {"stream_name": "events", "connection_config": {"server_url": "nats://example"},
                            "consumer_config": {"deliver_policy": "all"}},
        "KafkaOutputConfig": {"topic": "test"},
        "S2InputConfig": {"basin": "basin", "stream": "my-stream", "auth_token": "example"},
        "S2OutputConfig": {"basin": "basin", "stream": "my-stream", "auth_token": "example"},
        "S3InputConfig": {"bucket_name": "test", "region": "test"},
        "DynamoDBWriterConfig": {"table": "changes", "region": "test"},
        "PostgresWriterConfig": {"uri": "postgres://example/db", "table": "changes"},
        "ClockConfig": {},
        "UrlInputConfig": {"path": "https://example.com/data"},
        "PubSubInputConfig": {"subscription": "events"},
        "FileInputConfig": {"path": "data.csv"},
        "DeltaTableWriterConfig": {"uri": "file:///tmp/delta"},
    })
    records = field_cases(inventory, bases)
    for schema, field, legacy, values in [
        ("ClockConfig", "clock_resolution", "clock_resolution_usecs",
         ["0ns", "0.499ns", "0.5ns", "1m5s", "0.5ns0.5ns"]),
        ("UrlInputConfig", "pause_linger", "pause_timeout", ["1.5s", "1μs", "1us"]),
        ("PubSubInputConfig", "timeout", "timeout_seconds", ["1s", "1ms"]),
        ("PubSubInputConfig", "connect_timeout", "connect_timeout_seconds", ["2h"]),
        ("FileInputConfig", "buffer_size", "buffer_size_bytes",
         ["1B", "+1.5KiB", ".5k", "4.K", "1KB", "1ki", "1Mi2Ki", "16Ei",
          "18446744073709551615.49B", "18446744073709551615.5B"]),
    ]:
        for key, value in itertools.product([field, legacy], values):
            add_config(records, schema, f"{key}/quantity/{value}", bases[schema] | {key: value})
        for a, b in itertools.product([None, 1, "1s"], repeat=2):
            add_config(records, schema, f"{field}/aliases/{a}/{b}",
                       bases[schema] | {field: a, legacy: b})
    for index, interval in enumerate([
        "interval 1 day", "interval +001 days", "interval -0 seconds", "interval ۳ weeks",
        "interval 𝟛 hours", "interval 9223372036854775808 days", "interval -1 day",
        "interval 1 dayss", "interval  1\vday", "\u2002interval 1 hour\u2003",
        "\u00a0interval 1 hour", "interval\u20021 hours",
    ]):
        add_config(records, "DeltaTableWriterConfig", f"interval/{index}",
                   {"log_retention_duration": interval})
    add_config(records, "PubSubInputConfig", "conflicting-start",
               {"timeout": -1, "connect_timeout": -1, "snapshot": "s", "timestamp": "t"})
    for index, value in enumerate(["Beginning", "Tail", {"SeqNum": 0}, {"TailOffset": -1},
                                   {"Timestamp": 2**63}, {"SeqNum": 1.0}, {"SeqNum": 1, "Timestamp": 2}]):
        add_config(records, "S2InputConfig", f"start-position/{index}", bases["S2InputConfig"] | {"start_from": value})
    for mode, size in itertools.product(["transactional", "batch"], [-1, 0, 1, 25, 26, 100, 101]):
        add_config(records, "DynamoDBWriterConfig", f"batch/{mode}/{size}",
                   bases["DynamoDBWriterConfig"] | {"write_mode": mode, "batch_size": size})
    for mode, op, stamp in itertools.product(["cdc", "materialized"], ["", "x", "ß"], ["", "t", "🐘"]):
        add_config(records, "PostgresWriterConfig", f"cdc/{mode}/{op}/{stamp}",
                   {"mode": mode, "cdc_op_column": op, "cdc_ts_column": stamp, "on_conflict_do_nothing": True})
    for name in ["PostgresWriterConfig", "DynamoDBWriterConfig"]:
        for i, size in enumerate(["0", "0.49B", "0.5B", "1MiB", None]):
            add_config(records, name, f"buffer/{i}", bases[name] | {"max_buffer_size": size})
        add_config(records, name, "both-buffers", bases[name] | {"max_buffer_size": None, "max_buffer_size_bytes": 1})
    for name, path, nested in [
        ("PostgresCdcReaderConfig", ["batch"], "PostgresCdcBatchConfig"),
        ("PostgresCdcReaderConfig", ["memory_backpressure"], "PostgresCdcMemoryBackpressureConfig"),
        ("NatsInputConfig", ["connection_config"], "NatsConnectOptionsConfig"),
        ("NatsInputConfig", ["connection_config", "auth"], "NatsAuthConfig"),
        ("NatsInputConfig", ["connection_config", "auth", "user_and_password"], "NatsUserAndPasswordConfig"),
        ("NatsInputConfig", ["consumer_config"], "NatsConsumerConfig"),
    ]:
        base = bases[name]
        for key in path:
            base = base.get(key, {})
        for case in field_cases({"classes": inventory["nested_classes"]}, {nested: base}):
            wrapped = json.loads(case["json"])[0]["transport"]["config"]
            config = json.loads(json.dumps(bases[name]))
            parent = config
            for key in path[:-1]:
                parent = parent.setdefault(key, {})
            parent[path[-1]] = wrapped
            add_config(records, name, case["id"], config, pretty="\n" in case["json"])
    for i, expiry in enumerate([{}, 1, "1s", {"secs": 0}, {"nanos": 2**32 - 1},
                                {"secs": 2**64}, {"nanos": 2**32}, {"secs": 1, "nanos": 2},
                                {"secs": 1.0}, {"secs": 1, "extra": 0}]):
        add_config(records, "NatsInputConfig", f"expiry/{i}", bases["NatsInputConfig"] |
                   {"consumer_config": {"deliver_policy": "all", "max_expiry": expiry}})
    for i, ratio in enumerate(["NaN", "-NaN", "+NaN", "nan", "Infinity", "-INF", "+INF", "1D",
                               ".5", "1.1f", "+0x1.8p-1", "0x1p-1075", "-0", "0x1p+0F",
                               "0x-1p3", "1e9999", "1e-999", "NaNf"]):
        add_config(records, "PostgresCdcReaderConfig", f"ratio-spelling/{i}",
                   bases["PostgresCdcReaderConfig"] | {"batch": {"memory_budget_ratio": ratio}})
    return sql_cases(records)


def declaration_cases():
    """Exercise connector declaration checks independently of format and transport decoding."""
    samples = [
        [],
        {},
        None,
        "",
        False,
        3,
        [{}],
        [{"name": 4}],
        [{"name": "a"}, {"name": "a"}],
        [{}, {"name": 2}],
    ]
    for key in ("soft_delete", "send_snapshot"):
        for value in (
            None,
            True,
            False,
            1,
            -1,
            0,
            1.2,
            " true ",
            "TRUE",
            "false",
            [],
            {},
            2**64,
        ):
            samples.append([{"name": "a", key: value}])
    for key in ("preprocessor", "postprocessor"):
        valid = {"name": "_X", "config": {}, "message_oriented": False}
        for value in (
            None,
            {},
            [],
            [{}, {}],
            [None],
            [{}],
            [{"name": 3}],
            [{"name": "1st"}],
            [{"name": "東京٢"}],
            [{"name": "valid"}],
            [{"name": "ok", "message_oriented": 3}],
            [{"name": "ok", "message_oriented": True}],
            [valid | {"config": 0}],
            [valid],
            [valid | {"name": "mod"}],
        ):
            samples.append([{"name": "a", key: value}])

    for target in ("table", "key", "view", "materialized", "local"):
        for index, sample in enumerate(samples):
            raw = json.dumps(sample, ensure_ascii=False, indent=2).replace("'", "''")
            prop = f" WITH ('connectors' = '{raw}')"
            if target in ("table", "key"):
                columns = "i INT" if target == "table" else "i INT NOT NULL PRIMARY KEY"
                sql = f"CREATE TABLE t({columns}){prop}; CREATE VIEW v AS SELECT * FROM t;"
            else:
                kind = {"view": "", "materialized": "MATERIALIZED ", "local": "LOCAL "}[
                    target
                ]
                sql = (
                    f"CREATE TABLE t(i INT); CREATE {kind}VIEW w{prop} AS SELECT * FROM t;"
                    " CREATE VIEW v AS SELECT * FROM w;"
                )
            for policy, setting in (
                ("enabled", ""),
                ("promoted", "SET FELDERA_WARNINGS_ARE_ERRORS = true;\n"),
            ):
                yield {
                    "id": f"declaration/{target}/{index}/{policy}",
                    "source": {"program": setting + sql, "policy": policy},
                }


def all_sql_cases(inventory):
    """Exercise the original probe classes, all remaining validators and outer declarations."""
    return itertools.chain(sql_cases(cases(inventory)), extended_sql_cases(inventory), declaration_cases())


if __name__ == "__main__":
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("output", type=Path)
    variant = parser.add_mutually_exclusive_group()
    variant.add_argument("--all-sql", action="store_true", help="emit the full SQL connector corpus")
    variant.add_argument(
        "--declarations", action="store_true", help="emit SQL declaration fixtures"
    )
    variant.add_argument(
        "--extended", action="store_true", help="emit format and transport SQL fixtures"
    )
    args = parser.parse_args()
    inventory = json.loads(args.inventory.read_text())
    if args.all_sql:
        records = all_sql_cases(inventory)
    elif args.declarations:
        records = declaration_cases()
    elif args.extended:
        records = extended_sql_cases(inventory)
    else:
        records = cases(inventory)
    with args.output.open("x") as output:
        for case in records:
            output.write(json.dumps(case, ensure_ascii=False) + "\n")
