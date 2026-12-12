# ClickHouse input connector

:::caution Experimental feature
ClickHouse support is an experimental feature of Feldera.
:::

The ClickHouse input connector reads a snapshot of a ClickHouse table into a
Feldera table once, and then ends its input. It reads the rows with
`SELECT ... FORMAT ArrowStream` through the ClickHouse
[HTTP interface](https://clickhouse.com/docs/interfaces/http).

Use it to load the history of a table that is already in ClickHouse. To keep
the Feldera table up to date after that, add a second connector that reads the
changes, for example from Kafka, and start it after the snapshot with
[`start_after`](/connectors/orchestration#configuring-the-order-of-connector-activation-using-start_after).

## How the connector reads a table

| Step | What the connector does |
| ---- | ----------------------- |
| Query | `SELECT <columns> FROM <database>.<table> [WHERE <filter>] FORMAT ArrowStream`, with one column for each column of the Feldera table, by name. Other columns of the ClickHouse table are ignored. |
| Types | Converts the ClickHouse types that Arrow cannot carry (`Date`, `DateTime`, `UUID`) in the query, and each Arrow column to the type of its Feldera column. |
| Parse | `num_parsers` threads parse the Arrow batches into the table, in parallel. |
| End   | After the last row, the connector ends its input. Connectors with `start_after` set to one of its labels start then. |

The connector reads when the pipeline runs, and waits while the pipeline is
paused, for example while the pipeline works through the rows it already
read.

The connector supports [fault tolerance](/pipelines/fault-tolerance) (at
least once). A checkpoint waits until the connector has read the whole table.
A pipeline that resumes from a checkpoint after that does not read the table
again. A pipeline that stops before that checkpoint reads the whole table
again when it starts.

### ClickHouse server settings

While the pipeline is busy, the connector stops reading the response, and
ClickHouse cannot send more rows. ClickHouse ends the query if it cannot send
for `http_send_timeout` seconds, 30 by default, and the connector then fails.
A large table can hold back the connector for longer than that. Set a larger
`http_send_timeout` in the settings profile of the ClickHouse user, for
example in `/etc/clickhouse-server/users.d/`:

```xml
<clickhouse>
    <profiles>
        <default>
            <http_send_timeout>86400</http_send_timeout>
        </default>
    </profiles>
</clickhouse>
```

The `settings` of the connector cannot change it: ClickHouse sets the timeout
of an HTTP connection from the user's profile, before it reads the query's
settings.

## ClickHouse input configuration

| Property      | Type    | Default   | Description |
| ------------- | ------- | --------- | ----------- |
| `url`\*       | string  |           | URL of the ClickHouse HTTP interface, e.g. `http://localhost:8123` or `https://abc.clickhouse.cloud:8443`. |
| `table`\*     | string  |           | Name of the ClickHouse table. |
| `database`    | string  | `default` | ClickHouse database that contains the table. |
| `user`        | string  | `default` | ClickHouse user. |
| `password`    | string  |           | Password of the ClickHouse user. Use a [secret reference](/connectors/secret-references) to keep it out of the SQL program. |
| `filter`      | string  |           | A ClickHouse boolean expression for the `WHERE` clause of the query, e.g. `sold_date >= '2024-01-01'`. |
| `num_parsers` | integer | `4`       | Number of threads that parse the Arrow batches into the table. |
| `settings`    | object  | `{}`      | [ClickHouse settings](https://clickhouse.com/docs/operations/settings/settings) for the query, as a map of strings, e.g. `{"max_threads": "8"}`. |
| `transaction` | boolean | `false`   | Read the table in one [transaction](/pipelines/transactions), which commits after the last row. See [Transactions](#transactions). |

[*]: Required fields

## Transactions

With `"transaction": true`, the connector starts a
[transaction](/pipelines/transactions) before the first row, and commits it
after the last row. The pipeline indexes the rows as they arrive, and
computes the views once, at the commit, so the views do not show partial
results.

A snapshot only inserts rows, so the views take about the same work either
way. Without a transaction, the pipeline computes the views and writes its
outputs while it reads the table, which usually finishes sooner.

Snapshot connectors of several tables that all set `transaction` join one
transaction, which commits after the last of them. Until the commit, the
pipeline produces no output and takes no checkpoints.

## Data types

The ClickHouse column must hold values of the type of the Feldera column:

| Feldera SQL type          | ClickHouse type                    |
| ------------------------- | ---------------------------------- |
| `BOOLEAN`                 | `Bool`                             |
| `TINYINT` to `BIGINT`     | `Int8` to `Int64`                  |
| `DECIMAL(p, s)`           | `Decimal(p, s)`                    |
| `REAL`, `DOUBLE`          | `Float32`, `Float64`               |
| `VARCHAR`, `CHAR`         | `String`, `LowCardinality(String)` |
| `BINARY`, `VARBINARY`     | `String`                           |
| `DATE`                    | `Date`, `Date32`                   |
| `TIMESTAMP`               | `DateTime`, `DateTime64`           |
| `UUID`                    | `UUID`                             |
| `ARRAY`                   | `Array(...)`                       |
| `MAP`                     | `Map(...)`                         |
| `ROW`                     | `Tuple(...)` with named elements   |
| `VARIANT`                 | `String` with JSON text            |
| A nullable column         | `Nullable(...)`                    |

A `NULL` in a column that is `NOT NULL` in Feldera, or a `String` that is not
UTF-8 in a `VARCHAR` column, is an error for its batch of rows.

## Example

Load the history of `orders` from ClickHouse, then follow the changes from a
Debezium topic in Kafka:

```sql
CREATE TABLE orders (
    order_id BIGINT NOT NULL PRIMARY KEY,
    customer VARCHAR,
    amount   DECIMAL(10, 2)
) WITH (
  'connectors' = '[
    {
      "labels": ["snapshot"],
      "transport": {
        "name": "clickhouse_input",
        "config": {
          "url": "http://clickhouse:8123",
          "database": "shop",
          "table": "orders",
          "password": "${secret:kubernetes:clickhouse/password}"
        }
      }
    },
    {
      "start_after": ["snapshot"],
      "transport": {
        "name": "kafka_input",
        "config": {
          "bootstrap.servers": "kafka:9092",
          "topic": "shop.public.orders"
        }
      },
      "format": {
        "name": "json",
        "config": {"update_format": "debezium"}
      }
    }
  ]'
);
```

The snapshot and the change stream must meet: the changes from Kafka must
start no later than the snapshot. A table with a `PRIMARY KEY` applies a
change that the snapshot already holds again, with the same result, so the
two may overlap.
