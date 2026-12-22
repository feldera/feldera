# Script used to create a table that matches the defintion of TestStruct2

from decimal import Decimal
import random
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType, UUIDType

from test_table_schema import (
    ARROW_FIELDS,
    SCHEMA_FIELDS,
    ndjson_to_pandas,
    test_struct,
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import DayTransform
from datetime import time, timedelta

import datetime
import uuid
import pyarrow as pa
import pandas as pd
import numpy as np
import argparse
import os

parser = argparse.ArgumentParser(
    description="Create an Iceberg table populated with random data"
)

parser.add_argument(
    "--catalog",
    choices=["glue", "rest", "sql"],
    default="sql",
    help="Catalog type (default: sql)",
)
parser.add_argument(
    "--warehouse-path",
    default="/tmp/warehouse",
    help="Location to create the warehouse; only used in conjunction with '--catalog=sql' in (default: /tmp/warehouse)",
)
parser.add_argument(
    "--append",
    action="store_true",
    help="Append to the existing table, making a second snapshot, "
    "instead of recreating it",
)

parser.add_argument(
    "--rows",
    type=int,
    default=1000000,
    help="Number of rows to generate (default: 1000000)",
)
parser.add_argument("--json-file", help="JSON file to load data from")
parser.add_argument(
    "--extra-columns",
    action="store_true",
    help="Add columns that the Feldera SQL test schemas do not declare "
    "(a 'uuid' and a string column), which the connector must not read",
)
parser.add_argument(
    "--appends",
    type=int,
    default=1,
    help="Write the data in this many appends of equal size, each one or "
    "more data files of its own (default: 1)",
)
parser.add_argument(
    "--add-files",
    action="store_true",
    help="Write the data as a Parquet file without field ids and register it "
    "with add_files, as a migrated table has; all rows must fall on one day",
)


args = parser.parse_args()


if args.catalog == "glue":
    from pyiceberg.catalog.glue import GlueCatalog

    print("Connecting to Glue catalog")
    catalog = GlueCatalog(
        "glue",
        **{
            "glue.region": "us-west-1",
            "s3.region": "us-west-1",
        },
    )
    location = "s3://feldera-ci-iceberg/test_table_v3"
elif args.catalog == "rest":
    print("REST catalog not yet supported")
    exit(1)
else:
    warehouse_path = args.warehouse_path
    location = f"{warehouse_path}/test_table_v3"

    print(f"Creating SQL catalog at {warehouse_path}")

    catalog = SqlCatalog(
        "sql",
        **{
            "uri": f"sqlite:///{warehouse_path}/pyiceberg_catalog.db",
            "warehouse": f"file://{warehouse_path}",
        },
    )

    try:
        catalog.create_namespace("iceberg_test")
    except:
        pass


schema_fields = list(SCHEMA_FIELDS)
arrow_fields = list(ARROW_FIELDS)

# Columns that the Feldera SQL test schemas do not declare; the connector
# must never select them. `uuid` exercises an extension-typed column.
if args.extra_columns:
    schema_fields += [
        NestedField(19, "uuid", UUIDType(), required=False),
        NestedField(20, "extra_s", StringType(), required=False),
    ]
    arrow_fields += [
        pa.field("uuid", pa.uuid(), nullable=True),
        pa.field("extra_s", pa.string(), nullable=True),
    ]

schema = Schema(*schema_fields)
arrow_schema = pa.schema(arrow_fields)

partition_spec = PartitionSpec(
    PartitionField(source_id=9, field_id=1000, transform=DayTransform(), name="date")
)

if args.append:
    table = catalog.load_table("iceberg_test.test_table_v3")
else:
    try:
        print("Deleting existing table, if any")
        catalog.drop_table("iceberg_test.test_table_v3")
    except:
        pass

    print("Creating Iceberg table")

    table = catalog.create_table(
        "iceberg_test.test_table_v3",
        schema,
        location=location,
        partition_spec=partition_spec,
    )

# Number of records
num_records = args.rows

print(f"Generating {num_records} rows")

# Generate random data
if args.json_file:
    with open(args.json_file, "r") as file:
        for i, line in enumerate(file):
            print(line)
            if i == 4:
                break

    pandas_df = ndjson_to_pandas(args.json_file)

else:
    # Generate a range of dates between 2024-01-01 and 2024-12-31
    date_range = pd.date_range(start="2024-01-01", end="2024-12-31")

    data = {
        "b": np.random.choice([True, False], size=num_records),  # Boolean
        "i": np.arange(1, num_records + 1, dtype=np.int32),
        "l": np.random.randint(
            np.iinfo(np.int64).min,
            np.iinfo(np.int64).max,
            size=num_records,
            dtype=np.int64,
        ),  # int64
        "r": np.random.uniform(-1e6, 1e6, size=num_records).astype(
            np.float32
        ),  # float32
        "d": np.random.uniform(-1e12, 1e12, size=num_records).astype(
            np.float64
        ),  # float64
        "dec": [
            Decimal(random.uniform(-1e5, 1e5)).quantize(Decimal("0.001"))
            for _ in range(num_records)
        ],
        # "dt": pd.date_range(start="2000-01-01", periods=num_records, freq="D").date,  # date32
        "dt": [date_range[i % len(date_range)] for i in range(num_records)],
        "tm": [
            time(
                random.randint(0, 23),
                random.randint(0, 59),
                random.randint(0, 59),
                random.randint(0, 999999),
            )
            for _ in range(num_records)
        ],
        "ts": [
            datetime.datetime(2023, 1, 1) + datetime.timedelta(seconds=i)
            for i in range(num_records)
        ],
        "tstz": [
            datetime.datetime(2023, 1, 1, tzinfo=datetime.timezone.utc)
            + datetime.timedelta(seconds=i)
            for i in range(num_records)
        ],
        "s": [f"string_{i}" for i in range(num_records)],  # string
        # "uuid": [uuid.uuid4().bytes for _ in range(num_records)],  # binary(16) - UUID
        "fixed": [np.random.bytes(5) for _ in range(num_records)],  # fixed binary(5)
        "varbin": [
            np.random.bytes(np.random.randint(1, 20)) for _ in range(num_records)
        ],  # variable-length binary
        "string_array": [[f"a{i}", f"b{i}"] for i in range(num_records)],
        "struct1": [test_struct(i) for i in range(num_records)],
        "struct_array": [[test_struct(i)] for i in range(num_records)],
        "string_string_map": [[(f"k{i}", f"v{i}")] for i in range(num_records)],
        "string_struct_map": [[(f"k{i}", test_struct(i))] for i in range(num_records)],
    }

    # Create the DataFrame
    pandas_df = pd.DataFrame(data)

    # print(pandas_df.head())

if args.extra_columns:
    print("Adding extra columns not declared in the Feldera SQL test schemas")
    pandas_df["uuid"] = [uuid.uuid4().bytes for _ in range(len(pandas_df))]
    pandas_df["extra_s"] = [f"extra_{i}" for i in range(len(pandas_df))]

print("Generating Pandas dataframe")

# pyiceberg does not support nanosecond timestamps
pandas_df["ts"] = pandas_df["ts"].astype("datetime64[us]")
pandas_df["tstz"] = pandas_df["tstz"].astype("datetime64[us, UTC]")

print("Converting Pandas dataframe to Arrow")

arrow_table = pa.Table.from_pandas(pandas_df, schema=arrow_schema)

print("Writing data to Iceberg table")

if args.add_files:
    import pyarrow.parquet as pq

    data_file = f"{location}/data/added.parquet"
    os.makedirs(os.path.dirname(data_file), exist_ok=True)
    # Small pages with a page index, so that filters can prune pages.
    pq.write_table(
        arrow_table,
        data_file,
        write_page_index=True,
        data_page_size=512,
        write_batch_size=64,
    )
    # add_files also sets the default name mapping, since the file has no field ids.
    table.add_files([data_file])
elif args.appends == 1:
    table.append(arrow_table)
else:
    rows_per_append = max(1, -(-arrow_table.num_rows // args.appends))
    for offset in range(0, arrow_table.num_rows, rows_per_append):
        table.append(arrow_table.slice(offset, rows_per_append))

# Extract and print metadata location.
print(table.inspect.metadata_log_entries().column("file")[-1].as_py())
