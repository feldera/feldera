# Parquet Format

Feldera can ingest and output data in the [Parquet format](https://parquet.apache.org/).

- via [`ingress` and `egress` REST endpoints](/tutorials/basics/part2) by specifying `?format=parquet` in the URL
- as a payload received from or sent to a connector

We document the Parquet format and how it interacts with different SQL types in this page.

## Types

The parquet file is expected to be a valid parquet file with a schema. The schema
(row name and type) must match the table definition in the Feldera pipeline program. We
use [Arrow](https://arrow.apache.org/) to specify the data-types in parquet. The following table
shows the mapping between Feldera SQL types
and [Arrow types](https://docs.rs/arrow/latest/arrow/datatypes/enum.DataType.html).

| Feldera SQL Type                                                | Apache Arrow Type                                                          |
|-----------------------------------------------------------------|----------------------------------------------------------------------------|
| `BOOLEAN`                                                       | `Boolean`                                                                  |
| `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`                      | `Int8`, `Int16`, `Int32`, `Int64`                                          |
| `TINYINT UNSIGNED`, `SMALLINT UNSIGNED`, `INTEGER UNSIGNED`, `BIGINT UNSIGNED` | `UInt8`, `UInt16`, `UInt32`, `UInt64`                       |
| `REAL`, `DOUBLE`                                                | `Float32`, `Float64`                                                       |
| `DECIMAL(P,S)`                                                  | `Decimal128(P,S)`                                                          |
| `VARCHAR`, `CHAR`, `STRING`                                     | `Utf8`                                                                     |
| `BINARY`, `VARBINARY`                                           | `LargeBinary`                                                              |
| `UUID`                                                          | `Utf8`                                                                     |
| `TIME`                                                          | `Time64(Nanosecond)`                                                       |
| `TIMESTAMP`                                                     | `Timestamp(Microsecond, None)`                                             |
| `TIMESTAMP WITH TIME ZONE`                                      | `Timestamp(Microsecond, "UTC")`                                            |
| `DATE`                                                          | `Date32` (days since unix epoch)                                           |
| `INTERVAL` (year, month)                                        | `Interval(YearMonth)`                                                      |
| `INTERVAL` (all other units)                                    | `Interval(DayTime)`                                                        |
| `ARRAY`                                                         | `LargeList`                                                                |
| `ROW` and user-defined types                                    | `Struct`                                                                   |
| `MAP`                                                           | `Map`                                                                      |
| `VARIANT`                                                       | `Utf8` (JSON-encoded string, see [VARIANT documentation](/sql/json))       |

The input format reads an `INT96` timestamp, which Spark writes, as `Timestamp(Microsecond, None)`.

## Output configuration

- `buffer_size_records`: Maximum number of records to batch into a single output Parquet file (output connectors only). When this threshold is reached, the encoder flushes the buffer to the transport. The default is `100000`.

The encoder also ends a file when the values of its records take about 128 MiB, so a file of large records can hold fewer than `buffer_size_records` records. This limit is the size of the values in memory, before Parquet encodes and compresses them, so the file itself is usually smaller. You cannot change it.

## Example

In this example, we configure a table to load data from a Parquet file.

```sql
CREATE TABLE parts (
  part BIGINT NOT NULL,
  vendor BIGINT NOT NULL,
  price BIGINT NOT NULL
) WITH ('connectors' = '[{
  "transport": {
    "name": "url_input",
    "config": { "path": "https://feldera-basics-tutorial.s3.amazonaws.com/parts.parquet" }
  },
  "format": {
    "name": "parquet",
    "config": {}
  }
}]');
```

For reference, the following python script was used to generate the `parts.parquet` file:

```python
import pyarrow as pa
import pyarrow.parquet as pq

data = {
    'PART': [1, 2, 3],
    'VENDOR': [2, 1, 3],
    'PRICE': [10000, 15000, 9000]
}
table = pa.Table.from_pydict(data)
pq.write_table(table, 'parts.parquet')
```
