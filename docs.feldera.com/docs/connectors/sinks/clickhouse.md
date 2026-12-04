# ClickHouse output connector

:::caution Experimental feature
ClickHouse support is an experimental feature of Feldera.
:::

The ClickHouse output connector writes the changes to a SQL view to a
ClickHouse table. It sends rows with `INSERT ... FORMAT ArrowStream` (or
`JSONEachRow`) through the ClickHouse
[HTTP interface](https://clickhouse.com/docs/interfaces/http).

:::important
Only SQL views with [Uniqueness Constraints](/connectors/unique_keys) can output
data to a ClickHouse table.
:::

## How the connector writes changes

ClickHouse does not update or delete rows in place. The connector writes each
change as a new row, and a
[`ReplacingMergeTree`](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree)
table keeps the latest row for each key.

| Change in the view | Row that the connector writes | `_version`     | `_is_deleted` |
| ------------------ | ----------------------------- | -------------- | ------------- |
| Insert             | The new row                   | Batch version  | `0`           |
| Update             | The new row                   | Batch version  | `0`           |
| Delete             | The old row                   | Batch version  | `1`           |

All rows of one output batch have the same version. Each batch has a higher
version than the batch before it. The version is the time of the batch in
nanoseconds since the Unix epoch.

ClickHouse merges the rows of a key in the background. A query sees the merged
result only with the
[`FINAL`](https://clickhouse.com/docs/sql-reference/statements/select/from#final-modifier)
modifier:

```sql
SELECT * FROM orders FINAL;
```

## Create the ClickHouse table

Create the table before you start the pipeline. The table must have:

| Requirement      | Description                                                                                                  |
| ---------------- | ------------------------------------------------------------------------------------------------------------ |
| Columns          | One column for each column of the view, with the same name. The table can have more columns with defaults.  |
| Version column   | A `UInt64` column, named `_version` by default (`version_column`).                                           |
| Delete column    | A `UInt8` column, named `_is_deleted` by default (`is_deleted_column`).                                      |
| Engine           | `ReplacingMergeTree(_version, _is_deleted)`, or a replicated or shared version of it.                       |
| `ORDER BY`       | The columns of the view's unique key.                                                                        |

When the pipeline starts, the connector makes sure that the table exists and
that it has these columns. If it does not, the pipeline does not start. If the
engine is not a `ReplacingMergeTree`, the connector logs a warning.

## ClickHouse output configuration

| Property                | Type    | Default       | Description                                                                                                                                                                          |
| ----------------------- | ------- | ------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `url`\*                 | string  |               | URL of the ClickHouse HTTP interface, e.g. `http://localhost:8123` or `https://abc.clickhouse.cloud:8443`.                                                                           |
| `table`\*               | string  |               | Name of the ClickHouse table.                                                                                                                                                        |
| `database`              | string  | `default`     | ClickHouse database that contains the table.                                                                                                                                        |
| `user`                  | string  | `default`     | ClickHouse user.                                                                                                                                                                     |
| `password`              | string  |               | Password of the ClickHouse user. Use a [secret reference](/connectors/secret-references) to keep it out of the SQL program.                                                       |
| `version_column`        | string  | `_version`    | Name of the `UInt64` version column.                                                                                                                                                 |
| `is_deleted_column`     | string  | `_is_deleted` | Name of the `UInt8` delete flag column.                                                                                                                                              |
| `format`                | string  | `arrow`       | Format of the INSERT body: `arrow` (`ArrowStream`, the fastest for ClickHouse to parse) or `json` (`JSONEachRow`).                                                                  |
| `max_rows_per_insert`   | integer | `100000`      | Maximum number of rows in one INSERT. The connector writes a larger output batch with more than one INSERT.                                                                         |
| `max_buffer_size_bytes` | integer | `16777216`    | Maximum size in bytes of one `json` INSERT.                                                                                                                                         |
| `max_concurrent_inserts`| integer | `4`           | Maximum number of INSERTs of one output batch that run at the same time on each thread. The connector encodes the next INSERT while earlier ones run, and waits for all of them before the batch ends. |
| `threads`               | integer | `1`           | Number of threads that encode an output batch. The connector splits a batch into up to this many ranges of keys, with at least `max_rows_per_insert` rows each, and each thread encodes one range and runs its own INSERTs. More threads write a large batch, such as the output of a [transaction](/pipelines/transactions), faster. |
| `max_retries`           | integer | `10`          | Maximum number of retries for an INSERT that fails because of a network error or an HTTP 5xx response. The wait between retries increases up to 10 seconds. Set to `null` to retry until ClickHouse recovers. |
| `settings`              | object  | `{}`          | [ClickHouse settings](https://clickhouse.com/docs/operations/settings/settings) for each INSERT, as a map of strings, e.g. `{"async_insert": "1"}`.                              |

[*]: Required fields

An INSERT that fails with an HTTP 4xx response, for example because a value
does not fit its column, is not retried. The connector reports the error, and
the rows of that INSERT are not written.

## Fewer, larger INSERTs

Each output batch of the pipeline becomes at least one INSERT, and each INSERT
creates a part in ClickHouse. A pipeline that processes small input changes
often makes many small INSERTs, which ClickHouse merges at a cost. Two ways to
make fewer, larger INSERTs:

| Option | Where | Effect |
| ------ | ----- | ------ |
| [Output buffer](/connectors#configuring-the-output-buffer): `"enable_output_buffer": true, "max_output_buffer_time": "1s"` | Connector, next to `transport` | Feldera holds the changes for up to the time, and consolidates them: several changes to one key become one row |
| `"settings": {"async_insert": "1", "wait_for_async_insert": "1"}` | `transport.config` | ClickHouse buffers INSERTs on the server. This merges INSERTs from many writers only: one connector waits for each INSERT, so each flush holds one INSERT |

Both add up to the buffer time to the latency of a change. Do not set
`wait_for_async_insert` to `0`: ClickHouse then acknowledges an INSERT before
it writes the rows, so a ClickHouse failure loses them, and the connector does
not see INSERT errors.

## Data types

Use these ClickHouse types for the columns. With `"format": "json"`, the
connector writes rows in the [default Feldera JSON format](/formats/json#types).

| Feldera SQL type                     | ClickHouse type                          |
| ------------------------------------ | ---------------------------------------- |
| `BOOLEAN`                            | `Bool`                                   |
| `TINYINT` to `BIGINT`                | `Int8` to `Int64`                        |
| `DECIMAL(p, s)`                      | `Decimal(p, s)`                          |
| `REAL`, `DOUBLE`                     | `Float32`, `Float64`                     |
| `VARCHAR`, `CHAR`                    | `String`                                 |
| `BINARY`, `VARBINARY`                | `String` (`arrow`), `Array(UInt8)` (`json`) |
| `DATE`                               | `Date` or `Date32`                       |
| `TIME`                               | `String`                                 |
| `TIMESTAMP`                          | `DateTime64(6)`                          |
| `UUID`                               | `UUID`                                   |
| `ARRAY`                              | `Array(...)`                             |
| `MAP`                                | `Map(...)`                               |
| `ROW`                                | `Tuple(...)` with named elements         |
| `VARIANT`                            | `String`: JSON text (`arrow`); a JSON string variant loses its quotes (`json`) |
| A nullable column                    | `Nullable(...)`                          |

## Example

Create the table in ClickHouse:

```sql
CREATE TABLE orders
(
    order_id    Int64,
    customer    String,
    amount      Decimal(10, 2),
    status      String,
    _version    UInt64,
    _is_deleted UInt8
)
ENGINE = ReplacingMergeTree(_version, _is_deleted)
ORDER BY order_id;
```

Create the view in Feldera, with an index on its unique key:

```sql
CREATE TABLE orders_in (
    order_id BIGINT NOT NULL PRIMARY KEY,
    customer VARCHAR NOT NULL,
    amount   DECIMAL(10, 2) NOT NULL,
    status   VARCHAR NOT NULL
);

CREATE MATERIALIZED VIEW orders_out
WITH (
    'connectors' = '[{
        "index": "orders_out_idx",
        "transport": {
            "name": "clickhouse_output",
            "config": {
                "url": "http://clickhouse:8123",
                "user": "default",
                "password": "${secret:kubernetes:clickhouse/password}",
                "table": "orders"
            }
        }
    }]'
)
AS SELECT * FROM orders_in;

CREATE INDEX orders_out_idx ON orders_out(order_id);
```

## Limitations

- The connector does not support [fault tolerance](/pipelines/fault-tolerance).
  After a restart, a batch that ClickHouse received before the restart can be
  written again. The repeated rows have a higher version and the same values,
  so the result does not change.
- The version comes from the clock of the pipeline. If the clock goes back
  between two runs of the pipeline, rows of the new run can have a lower version
  than rows of the old run for the same key.
- A query without `FINAL` can see more than one row for a key, and deleted rows,
  until ClickHouse merges them.
