# PostgreSQL output connector

Feldera allows you to output data from a SQL view to a PostgreSQL database.
These outputs are made as a series of transactions.

:::important
Only SQL views with [Uniqueness Constraints](/connectors/unique_keys) can output
data to a PostgreSQL table.

It is recommended that these unique keys in Feldera be defined as PRIMARY KEYs
in the PostgreSQL table.
:::

## PostgreSQL output configuration

| Property                         | Type    | Default        | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| -------------------------------- | ------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `uri`\*                          | string  |                | A PostgreSQL connection URL, e.g., `"postgresql://postgres:1234@127.0.0.1:7373/postgres"` (see the tokio-postgres [Config](https://docs.rs/tokio-postgres/0.7.12/tokio_postgres/config/struct.Config.html) struct for a detailed list of options).                                                                                                                                                                                                                                                                                                                          |
| `table`\*                        | string  |                | The PostgreSQL table to write the outputs to. The schema of this table should be compatible with the schema of the output view.                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `mode`                           | string  | `materialized` | [Mode](#write-modes) to run the connector in (`materialized` or `"cdc"`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `cdc_op_column`                  | string  | `__feldera_op` | Name of the operation metadata column in CDC mode. This column in the output row will contain `"i"` (insert), `"u"` (upsert), or `"d"` (delete). Only used when `mode = "cdc"`. This column must exist in the PostgreSQL target table and store character values.                                                                                                                                                                                                                                                                                                           |
| `cdc_ts_column`                  | string  | `__feldera_ts` | Name of the timestamp metadata column in CDC mode. Contains timestamp when the record was output. Only used when `mode = "cdc"`. This column must exist in the PostgreSQL target table, and store **timestamp in microseconds**.                                                                                                                                                                                                                                                                                                                                            |
| `ssl_ca_pem`                     | string  |                | A sequence of CA certificates in PEM format. Required for TLS, and takes precedence over `ssl_ca_location`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `ssl_ca_location`                | string  |                | Path to a file containing a sequence of CA certificates in PEM format. Required for TLS, takes lower precedence than `ssl_ca_pem`.                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `ssl_client_pem`                 | string  |                | The client certificate in PEM format. Takes precedence over `ssl_client_location`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `ssl_client_location`            | string  |                | The path to the client certificate file in PEM format. Takes lower precedence than `ssl_client_pem`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `ssl_client_key`                 | string  |                | The client certificate key in PEM format. Takes precedence over `ssl_client_key_location`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `ssl_client_key_location`        | string  |                | The path to the client certificate key file in PEM format. Takes lower precedence than `ssl_client_key`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `ssl_certificate_chain_location` | string  |                | The path to the certificate chain file. The file must contain a sequence of PEM-formatted certificates, the first being the leaf certificate, and the remainder forming the chain of certificates up to and including the trusted root certificate.                                                                                                                                                                                                                                                                                                                         |
| `verify_hostname`                | boolean | `true`         | True to enable hostname verification when using TLS. True by default.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `max_records_in_buffer`          | integer |                | The maximum number of records in a single buffer. If not specified, there is no explicit limit on the number of records, but the buffer may still be constrained by `max_buffer_size`.                                                                                                                                                                                                                                                                                                                                                                                |
| `max_buffer_size`                | string  | `"1Mi"`        | The maximum buffer size for a single operation, such as `"1Mi"`. `max_buffer_size_bytes`, a number of bytes, is a deprecated alias. Buffers for `INSERT`, `UPDATE`, and `DELETE` queries are maintained separately. Default is 1 MiB (`1048576` bytes).                                                                                                                                                                                                                                                                                                                                                                                              |
| `on_conflict_do_nothing`         | bool    | `false`        | Specifies how the connector handles conflicts when executing an `INSERT` into a table with a primary key. By default, an existing row with the same key is overwritten. Setting this flag to `true` preserves the existing row and ignores the new insert. <p> This setting does not affect `UPDATE` statements, which always replace the value associated with the key.</p><p>**This setting has no effect when `mode = "cdc"`, since all operations are performed as append-only `INSERT`s into the target table. Any conflict in CDC mode will result in an error.**</p> |
| `threads`                        | integer | `1`            | Number of parallel worker threads used to write to PostgreSQL. Each worker opens its own connection and handles a disjoint partition of the data. Increasing this value can improve throughput for large batches. Must be at least 1.                                                                                                                                                                                                                                                                                                                                       |
| `max_retries`                    | integer | no limit       | The number of times a worker thread writes a batch again after a failure that can go away, such as a lost connection or a read-only server. When not set, the connector writes the batch again until it succeeds. When `0`, it drops the batch at the first failure. See [connection loss and connection poolers](#connection-loss-and-connection-poolers).                                                                                                                                                                                                                 |
| `lock_timeout`                   | string  | `"30s"`        | How long a statement of a batch waits for a lock that another session holds, such as `"30s"`. The connector sets it with `SET LOCAL lock_timeout` after it begins the transaction of each batch, which replaces any value from the server, a role, the database, or the `options` of the URI. When the wait ends, the connector writes the batch again. `"0s"` sends no setting, so the value of the session applies. See [a pipeline that stops with a transaction open](#a-pipeline-that-stops-with-a-transaction-open). |
| `idle_in_transaction_timeout`    | string  | `"5m"`         | How long the server lets the connection of a worker thread stay idle inside an open transaction before it ends the session, such as `"5m"`. The connector sets it with `SET LOCAL idle_in_transaction_session_timeout` after it begins the transaction of each batch. `"0s"` sends no setting, so the value of the session applies. See [a pipeline that stops with a transaction open](#a-pipeline-that-stops-with-a-transaction-open). |
| `extra_columns`                  | array of strings or objects | `[]` | The PostgreSQL columns that the Feldera view does not write. A string names a column into which the connector writes the value last set by the `set_extra_columns` command. An object, such as `{"name": "updated_at", "on_update": "default"}`, names a column that PostgreSQL populates from the column's default. See [Extra columns](#extra-columns). |
| `response_timeout`               | string  | `"5m"`         | How long the connector waits for PostgreSQL to respond to a login or a statement, for example `"5m"`. When a statement times out, the connector cancels it, closes the connection, and writes the batch again through a new connection. `"0s"` disables the limit. See [Calls that hang](#calls-that-hang). |

[*]: Required fields

The schema of the PostgreSQL table should match the schema of the Feldera view, as outlined in the table below, with the following exceptions:

- Narrower Feldera types such as `INT2` and `FLOAT4` can be stored in wider PostgreSQL column types like `INT8` and `FLOAT8` respectively.
- Columns in the PostgreSQL table that are **nullable** or have **default** values may be omitted from the Feldera view.

### Extra columns

A PostgreSQL table may have more columns than the Feldera view that writes to
it, e.g., a batch label or the time of the last write. The value of
`extra_columns` is the list of these columns. Each entry takes one of two
forms, and one connector can mix them:

```json
{
  "extra_columns": [
    "batch_label",
    "loaded_by",
    {"name": "updated_at", "on_update": "default"}
  ]
}
```

- A string names a column whose value you
  [supply at runtime](#values-supplied-at-runtime).
- An object names a column that PostgreSQL populates from the
  [column's default](#postgresql-defaults-on-update).

Each name must match the PostgreSQL column name exactly, including case, and
can appear only once. A name cannot match a column of the view.

#### Values supplied at runtime

For columns listed as strings, use the `set_extra_columns` connector command
to change their values while the pipeline runs:

```bash
curl -X POST \
  "http://127.0.0.1:8080/v0/pipelines/{pipeline_name}/views/{view_name}/connectors/{connector_name}/command" \
  -H "Content-Type: application/json" \
  -d '{"set_extra_columns": {"batch_label": "2026-01-17-morning", "loaded_by": "nightly-job"}}'
```

The command can set any subset of the columns listed as strings. It rejects
other names and lists the permitted ones. A `null` value writes SQL NULL.
The response echoes the values of all columns set by the command so far.

The connector reads the extra column values once when it starts encoding a
batch. All writer threads use those values, even if they write or retry their
part after another `set_extra_columns` command. The new values apply to
batches that start encoding after the command.

Values set this way are not part of the pipeline's checkpointed state, so a
pipeline that restarts writes NULL into these columns until the command is
issued again. Each column listed as a string must therefore be nullable; a column default
does not help, because the connector always names the column in its `INSERT`
and so writes an explicit NULL rather than letting PostgreSQL apply the default.

#### PostgreSQL defaults on update

Use `"on_update": "default"` to have PostgreSQL evaluate a column's default
again on update. For example, `updated_at` below records the last time the
connector wrote the row, not the last time a value changed:

```sql
CREATE TABLE account_features (
    id         BIGINT PRIMARY KEY,
    failures   BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

```json
{"extra_columns": [{"name": "updated_at", "on_update": "default"}]}
```

The view writes neither timestamp. The connector omits both columns from every
insert, so PostgreSQL initializes both. Every update sets
`updated_at = DEFAULT` and leaves `created_at` unchanged. This approach keeps
`NOW()` out of the view, where it would force Feldera to recompute the view
and rewrite every row as the clock advances.

An object has the following fields:

| Field       | Value       | Description                                                                                                         |
|-------------|-------------|---------------------------------------------------------------------------------------------------------------------|
| `name`*     | string      | The name of the PostgreSQL column.                                                                                   |
| `on_insert` | `"default"` | The connector omits the column from the `INSERT`, so that PostgreSQL evaluates the default. This is the only value. |
| `on_update` | `"default"` | The connector sets the column to `DEFAULT`. If omitted, the connector leaves the column unchanged on update.         |

An entry must have an effect. For example, both `{"name": "t"}` and
`{"name": "t", "on_insert": "default"}` are invalid: PostgreSQL already
applies the default on insert when the view omits the column.

Note the following behavior:

- **The column must declare a default.** Without one, `SET column = DEFAULT`
  writes `NULL`, and the update fails if the column is `NOT NULL`.
- **A replayed update also resets the column.** With `DEFAULT now()`,
  PostgreSQL uses the start time of the transaction. A retry can give the
  row a new timestamp even if none of the view values changed.
- **An insert that overwrites a row counts as an update.** When the connector
  inserts a row whose key is already in the table, it overwrites the row and
  resets the column, even if the view columns do not change. For example, a
  pipeline that restarts and writes its output again resets the column in
  every row that it rewrites.
- **An ignored insert changes nothing.** With `on_conflict_do_nothing`, an
  insert of a row whose key is already in the table leaves the column
  unchanged. Updates still reset it.
- **A row that is deleted and inserted again starts over.** PostgreSQL
  initializes every omitted column, including `created_at` in the example
  above.
- **CDC mode does not support objects**, because it only appends rows.
  `extra_columns` accepts only strings when `mode = "cdc"`.

### Write modes

The PostgreSQL connector supports two write modes:

#### Materialized mode (default)

In materialized mode (`"mode": "materialized"`), the connector performs direct `INSERT`, `UPDATE`, and `DELETE` operations on the target table. This mode:

- Maintains the target table as a materialized snapshot of the view
- Updates existing records in-place and removes deleted records

The connector writes an update in one statement: an `UPDATE` of the rows
that are in the table, and an `INSERT ... ON CONFLICT (key) DO UPDATE` of
the rows that are not, for example a row that is missing because an earlier
batch failed to write. This repairs a missing row only when its key gets an
update: other missing rows stay missing. An update of an existing row changes
only the view columns and any configured `extra_columns`.
It leaves other columns alone. A default that calls `nextval()` consumes a
sequence value each time PostgreSQL evaluates it.
An update of a missing row is an insert: it fires
`INSERT` triggers, and fails if the table has a `NOT NULL` column with no
default that the view does not write. With `on_conflict_do_nothing`, the
connector writes an update as an `UPDATE` only, which does not change the
table when the row is not there.

#### CDC mode

In CDC mode (`"mode": "cdc"`), the connector writes all operations as `INSERT` operations into an append-only event log. This mode:

- Preserves a complete history of all changes
- Adds metadata columns to track operation type and timestamp

When using CDC mode, you must ensure your PostgreSQL table includes the metadata columns:

- Operation column (default: `__feldera_op`): Contains `"i"` (insert), `"u"` (upsert), or `"d"` (delete)
- Timestamp column (default: `__feldera_ts`): Contains timestamp when the record was output; in microseconds since January 1, 1970 UTC

You can customize the names of these columns using the `cdc_op_column` and `cdc_ts_column` configuration options.

### Connecting with TLS / SSL

Feldera supports connecting to PostgreSQL over TLS / SSL.
To enable a secure connection, you **must** provide the following field:

- `ssl_ca_pem`: The CA certificate in PEM format, used to verify the server certificate.

You can optionally provide the following fields:

- `ssl_client_pem`: The client certificate in PEM format (if the server requires client authentication).
- `ssl_client_key`: The private key corresponding to the client certificate.
- `verify_hostname`: Set to `false` to disable hostname verification (not recommended). Defaults to `true`.

If `ssl_ca_pem` is not specified, the connection will default to **plaintext**.

Example:

```sql
CREATE MATERIALIZED VIEW v1 WITH (
    'connectors' = '[{
        "index": "v1_idx",
        "transport": {
            "name": "postgres_output",
            "config": {
                "uri": "postgres://postgres:secret@db.badhostname.feldera.com:5432/postgres",
                "table": "feldera_out",
                "ssl_client_key": "[REDACTED]",
                "ssl_client_pem": "[REDACTED]",
                "ssl_ca_pem": "[REDACTED]",
                "verify_hostname": false
            }
        }
    }]'
) AS SELECT * FROM t0;
CREATE INDEX v1_idx ON v1(id);
```

### Connection loss and connection poolers

Each worker thread writes its part of a batch of changes in one transaction.
If the thread loses the connection to PostgreSQL before the commit, PostgreSQL
rolls the transaction back. The thread then connects again and writes its part
of the batch again from the start. The thread does the same when a statement
fails for a cause that is usually on the server side and not in the statement
or its rows.

| Event | What the connector does |
|---|---|
| The connection drops, or the server restarts or is not reachable. | Connects again. The wait between attempts grows to a maximum of 60 seconds. Then writes the batch again. |
| A connection pooler, such as PgBouncer, reports an error and ends the session. An example is a pooler that cannot log in to the server. | The same. |
| The server cannot write through this session. An example is a session that a pooler holds on the old primary after a failover (SQLSTATE `25006`). | Opens a new connection and writes the batch again. From the third attempt, waits before each attempt: 1 second, then 1 second more each time, to a maximum of 60 seconds. |
| The server cancels a statement, cannot get a lock in time, has a deadlock or a serialization failure, has no disk space or memory, or reports a system error or an internal error (SQLSTATE `55P03` and classes `40`, `53`, `57`, `58`, `XX`). | The same. This also applies when the server answers and does not prepare the statements of the connector after a new connection. |
| PostgreSQL does not respond to a statement within `response_timeout`. An example is a pooler that has lost its connection to the server while a `COMMIT` is in flight. | Cancels the statement, opens a new connection, and writes the batch again. See [Calls that hang](#calls-that-hang). |
| A worker fails to write the same batch in `max_retries` + 1 attempts. | Reports an error and drops the batch. Without `max_retries`, the connector writes the batch again until it succeeds. |
| The server rejects the login at pipeline start. Examples include invalid credentials, a missing database, or a role without access. | The pipeline fails to start and reports the cause. |
| The server rejects the login after the pipeline starts. | The connector waits for access and reports itself as unhealthy with the cause. |
| The server rejects a statement, for example because of a constraint. Or, after a new connection, the server does not prepare the statements of the connector for a cause that cannot go away, for example because the table changed. | Reports an error and drops the batch. A new connection cannot correct this failure. |
| The connector cannot encode a row of the batch. | Reports an error. The writer thread that had the row rolls back its part of the batch. With more than one thread, the other threads commit their parts. |

The wait for a connection has no limit. A failed login or a failed `BEGIN`
uses no attempt. After a transaction starts, a temporary failure during a write
or commit uses one attempt. A temporary prepare error after a reconnect also
uses one attempt if the server keeps the session open.
After a long failure, the next attempt can come up to 60 seconds after the
server is back because the wait between attempts grows to 60 seconds.

If the server rejects a login, restore access for the role on the server. If
the credentials changed, restart the pipeline. It reads its secrets at startup.
After a restart, the pipeline writes the rows of the batch in progress again
only if it resumes from a checkpoint or reads that input again. In `cdc` mode,
it can then write the same batch twice. If a TLS certificate or key file
changed or disappeared, restore the file.

While a worker retries a failure, the connector reports itself as unhealthy in
its [status](/api/#operation/get_pipeline_output_connector_status) and gives the cause. It also reports
itself as unhealthy when a database call takes 30 seconds without an answer
or an error. When the call returns, the connector reports itself as healthy
again if no worker still has a failure or a slow call. `response_timeout`
ends a call that hangs. A failure that the
connector retries loses no rows, so it is not an error. When the connector
drops a batch, it reports an error, because the rows of the batch are lost.
At the end of each batch, dropped or not, no worker retries, so the connector
reports itself as healthy.

A pipeline that starts while the server or the pooler is unavailable fails at
startup.

Some errors recur on every attempt. A statement can exceed the server's
statement timeout each time. A role can have read-only access. A trigger or
an extension can reject one row with an internal error (SQLSTATE `XX000`).
Without `max_retries`, that batch holds up all later batches until the cause
clears. Once the output buffer fills, the pipeline stops taking input and its
other outputs stop too. While the connector cannot write, no checkpoint
completes and a request to suspend the pipeline waits. A checkpoint needs all
output from before it to reach the sink. Set `max_retries` to limit the write
attempts and drop the batch when it reaches the limit.

#### A pipeline that stops with a transaction open

If a pipeline pod dies during a network partition, PostgreSQL does not see the
connection close. The session of the dead pod stays `idle in transaction` and
keeps its row locks until the server notices that the client is gone, which
can take 15 minutes or more. A restarted pipeline that writes the same keys
waits for those locks.

The connector limits this with two settings that it sends after `BEGIN` in
each batch transaction, in one extra round trip:

- `idle_in_transaction_timeout` (default `5m`) sets
  `idle_in_transaction_session_timeout`. The server ends the session of a dead
  pod after this time, and its locks go with it.
- `lock_timeout` (default `30s`) sets `lock_timeout`. A statement that waits
  for a lock longer than this fails with SQLSTATE `55P03`, and the connector
  writes the batch again, so the wait appears in the connector status.

Both use `SET LOCAL`, so they end with the transaction and work through
PgBouncer in transaction mode. A positive value rounds up to the next
millisecond, and the server accepts at most about 24.8 days, so the connector
caps longer values at that. Both replace values from `ALTER ROLE`,
`ALTER DATABASE`, the server configuration, and the `options` of the URI.

Set a field to `"0s"` to send no setting for it. The value of the session
then applies: the one from the `options` of the URI, from `ALTER ROLE`, or
from the server configuration. When both fields are `"0s"`, the connector
sends no statement after `BEGIN`. Use `"0s"` for `idle_in_transaction_timeout`
on a server that does not know `idle_in_transaction_session_timeout`, such as
a PostgreSQL before 9.6 or some PostgreSQL-compatible databases.

The idle limit must be longer than the time a worker thread takes to encode
rows between two flushes. A thread that exceeds it loses its transaction, and
the connector writes the batch again. While retries are left, this costs a
retry and loses no rows. With `max_retries` set to `0`, the worker drops its
part of the batch, and other workers may already have committed theirs. If a
`SET` fails after `BEGIN` worked, the connector counts that as an attempt of
`max_retries`.

A lock timeout also uses one attempt of `max_retries`. With a finite
`max_retries`, a restarted pipeline can use all its attempts and drop the batch
before the server ends the session of the dead pod. To prevent this, keep
`(max_retries + 1) × lock_timeout` longer than `idle_in_transaction_timeout`.
With the default timeouts, that means a `max_retries` of 10 or more. For a
lower `max_retries`, set a shorter `idle_in_transaction_timeout` or a longer
`lock_timeout`. Without `max_retries`, the connector writes the batch again
until it succeeds.

The server has similar settings that apply to every client: the server
setting `idle_in_transaction_session_timeout`, the `tcp_keepalives_*` settings,
and `idle_transaction_timeout` in PgBouncer. Set `tcp_user_timeout` in PgBouncer
too: it ends a wait for a server connection that died while a statement or a
`COMMIT` was in flight, which the two connector fields do not limit.

The teardown of the pipeline (after a suspend, or after a fatal error) does
not wait for a server or a pooler that does not answer. A writer thread that
sees the stop before it sends `COMMIT` rolls back its part of the batch in
progress. A `COMMIT` that the thread already sent can still complete. The rows
of the batch that are not committed are written again only if the pipeline
starts again from a checkpoint that is before them.

A graceful stop of a pipeline with checkpoints first makes a checkpoint, which
waits for the output of the connector. While the server or the pooler does
not answer, the pipeline then stays in `Suspending`. Use `/stop?force=true` to
stop without the checkpoint.

With more than one thread, a failure drops the part of the batch that the
failed thread had. The other threads commit their parts.

The connector reports each error that drops a batch in its
[status](/api/#operation/get_pipeline_output_connector_status). The pipeline log also has the failures that
the connector recovered from.

A [completion token](/connectors/completion-tokens) is `complete` also when
the connector dropped a batch. Check the status of the connector to find a
dropped batch.

Each writer thread commits as soon as it finishes its part of the batch.
A batch with several writers has never been atomic. A reader can see part
of the batch for longer when one thread finishes before the others.

- With a pooler in transaction mode, a thread holds a server connection
  from the start of its own transaction until it commits or rolls back.
  A pool with fewer connections than writer threads can process a batch
  as connections become free. With PgBouncer, size the pool so that each
  waiting thread gets a connection before `query_wait_timeout` expires.
  The connector uses named prepared statements. In transaction mode, set
  PgBouncer's [`max_prepared_statements`](https://www.pgbouncer.org/config.html#max_prepared_statements)
  to a value greater than zero.
- If a constraint or trigger makes two threads lock the same row, the
  thread that holds the lock can commit. The waiting thread can then
  continue. Set `lock_timeout` to limit waits for other transactions that
  hold locks for a long time. Set `statement_timeout` to limit the time
  a statement can run.

If the connection drops during `COMMIT`, the connector cannot tell whether
PostgreSQL committed the batch. A retry can repeat writes that already
succeeded. The same can happen after a temporary error on a partially applied
commit, for example for a table with partitions on foreign servers.

- In materialized mode, a repeated `UPDATE` or `ON CONFLICT DO UPDATE`
  writes the same view values but evaluates `on_update: "default"` again.
  An insert ignored by `ON CONFLICT DO NOTHING` leaves the existing row alone.
- In CDC mode, the table can contain duplicate rows.

#### Calls that hang

A statement can hang: the server never responds, and the connection reports
no error. For example, a pooler such as PgBouncer can lose its connection to
the server while a `COMMIT` is in flight. If the network silently drops
packets, the pooler keeps retransmitting the `COMMIT` and detects the failure
only when TCP gives up, which takes about 15 minutes with the Linux defaults.
Meanwhile, the connection between the connector and the pooler is healthy, so
neither the TCP settings of the connector nor a timeout on the server ends
the wait.

`response_timeout` (default `5m`) limits how long the connector waits for the
server to respond to a login or to a statement: a prepare, `BEGIN`, the
`SET LOCAL` that sets the timeouts, a write, `COMMIT`, or `ROLLBACK`. When a
statement times out, the connector:

1. Sends a cancel request for the statement, then waits up to 5 seconds for
   the response to the statement. PostgreSQL does not respond to the cancel
   request itself. The cancel request matters because a server does not notice
   a closed connection while a statement runs: without it, the statement
   would run to completion and hold its locks until then.
2. Closes the connection. The connector does not reuse it, because a cancel
   request can arrive late and abort a later statement on the same connection.
3. Continues with the next batch, if the statement was a `COMMIT` and the
   server reported in step 1 that it succeeded.
4. Otherwise, opens a new connection and writes the batch again, as it does
   after a dropped connection.

| What timed out | Attempts of `max_retries` used |
|---|---|
| Login, `BEGIN` | 0 |
| `SET LOCAL` that sets the timeouts | 1 |
| Prepare, after a new connection | 1 if the server responds to the prepare after the cancel request, 0 otherwise |
| Write, `COMMIT` | 1 |

Set `response_timeout` longer than the slowest statement and the slowest
`COMMIT` on the table. Time spent waiting for a lock counts, so also keep
`response_timeout` longer than `lock_timeout`. Otherwise, the connector
cancels a statement that is waiting for a lock before `lock_timeout` expires.

A statement that always takes longer than `response_timeout` fails on every
attempt. Without `max_retries`, that batch blocks all later batches. With
`max_retries`, the connector drops the batch after the last attempt.

If a `COMMIT` gets no response even after the cancel request, the connector
cannot tell whether PostgreSQL committed the batch, just as when the
connection drops during `COMMIT`. In CDC mode, the retry can then leave
duplicate rows in the table.

:::warning Synchronous replication

With synchronous replication (`synchronous_standby_names`), a `COMMIT` waits
until a standby confirms the transaction. A cancel request does not abort
that `COMMIT`: PostgreSQL stops waiting and reports success, although only
the primary is guaranteed to have the batch. The connector then moves on to
the next batch and logs a warning. If the primary fails before a standby
receives the batch, the batch is lost.

To keep the wait for the standby, set `response_timeout` longer than the
longest time that the server can be without a standby, or set it to `"0s"`.

:::

Set `response_timeout` to `"0s"` for no limit.

A pooler can end the same wait on its side. In PgBouncer,
[`tcp_user_timeout`](https://www.pgbouncer.org/config.html#tcp_user_timeout)
limits the time that data sent to the server can stay without an
acknowledgment.

## Data type mapping

:::info
The following table lists supported PostgreSQL data types.
Please [let us know](https://github.com/feldera/feldera/issues) if you need support for a specific type.
:::

| Feldera Type      | PostgreSQL Type                      | Comments                                                      |
| ----------------- | ------------------------------------ | ------------------------------------------------------------- |
| BOOL              | BOOL                                 |                                                               |
| TINYINT           | SMALLINT, INT, BIGINT                | No direct equivalent but can be stored in wider types.        |
| SMALLINT          | SMALLINT                             |                                                               |
| INT               | INT                                  |                                                               |
| BIGINT            | BIGINT                               |                                                               |
| DECIMAL           | DECIMAL                              |                                                               |
| REAL              | FLOAT                                |                                                               |
| DOUBLE            | DOUBLE PRECISION                     |                                                               |
| VARCHAR           | VARCHAR                              |                                                               |
| TIME              | TIME                                 |                                                               |
| DATE              | DATE                                 |                                                               |
| TIMESTAMP         | TIMESTAMP                            | Feldera TIMESTAMPs do not have timezone information.          |
| VARIANT           | JSON, JSONB                          |                                                               |
| UUID              | UUID                                 |                                                               |
| VARBINARY         | BYTEA                                |                                                               |
| ARRAY             | ARRAY                                |                                                               |
| User Defined Type | Equivalent PostgreSQL Composite Type |                                                               |
| MAP               | JSON, JSONB                          | No direct equivalent type, but can be stored as JSON / JSONB. |

## Example

Let's first connect to a PostgreSQL database running in `localhost:5432` with
the username `postgres` and password `password`.

```sh
psql postgres://postgres:password@localhost:5432/postgres
```

Now, let's create a table `feldera_out` with columns `id` and `s` that Feldera
will write to.

```sql
-- PostgreSQL
CREATE TABLE feldera_out (id INT PRIMARY KEY, s VARCHAR);
```

We can output data from Feldera to this table using the `postgres_output`
connector.

```sql
-- Feldera SQL
-- Create a table and fill it with 5 randomly generated records.
CREATE TABLE t0 (id INT, s VARCHAR) WITH (
  'connectors' = '[{
    "transport": {
      "name": "datagen",
      "config": {
        "plan": [{
          "rate": 1,
          "limit": 5
        }]
      }
    }
  }]'
);

-- Create a view that will contain a copy of all records in table `t0` and
-- attach a Postgres output connector to it.
CREATE MATERIALIZED VIEW v1 WITH (
    'connectors' = '[{
        "index": "v1_idx",
        "transport": {
            "name": "postgres_output",
            "config": {
                "uri": "postgres://postgres:password@localhost:5432/postgres",
                "table": "feldera_out"
            }
        }
    }]'
) AS SELECT * FROM t0;

-- Index `v1` using `id` column as a key. The Postgres connector requires this
-- index to group updates by key.
CREATE INDEX v1_idx ON v1(id);
```

:::important
Column names in Feldera SQL view and PostgreSQL table need to match.
:::

## Example demonstrating all supported types

We create a Feldera pipeline including every supported PostgreSQL type:

```sql
-- Feldera SQL
CREATE TABLE all_types_example (
    my_bool              BOOL,
    my_bool_array        BOOL ARRAY,
    my_bytea             BYTEA,
    my_char              CHAR,
    my_char_array        CHAR ARRAY,
    my_varchar           VARCHAR(50),
    my_varchar_array     VARCHAR(50) ARRAY,
    my_name              STRING,
    my_name_array        STRING ARRAY,
    my_date              DATE,
    my_date_array        DATE ARRAY,
    my_time              TIME,
    my_time_array        TIME ARRAY,
    my_timestamp         TIMESTAMP,
    my_timestamp_array   TIMESTAMP ARRAY,
    my_int2              INT2,
    my_int2_array        INT2 ARRAY,
    my_int4              INT4,
    my_int4_array        INT4 ARRAY,
    my_int8              INT8,
    my_int8_array        INT8 ARRAY,
    my_float4            FLOAT4,
    my_float4_array      FLOAT4 ARRAY,
    my_float8            FLOAT8,
    my_float8_array      FLOAT8 ARRAY,
    my_text              TEXT,
    my_text_array        TEXT ARRAY,
    my_uuid              UUID,
    my_uuid_array        UUID ARRAY,
    my_json              VARIANT,
    my_decimal           DECIMAL(28, 2),
    my_decimal_array     DECIMAL(28, 2) ARRAY
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "datagen",
      "config": {
        "plan": [{
          "rate": 1,
          "limit": 5
        }]
      }
    }
  }]'
);

CREATE MATERIALIZED VIEW v1
WITH (
    'connectors' = '[{
        "index": "v1_idx",
        "transport": {
            "name": "postgres_output",
            "config": {
                "uri": "postgres://postgres:password@localhost:5432/postgres",
                "table": "all_types_example"
            }
        }
    }]'
)
AS SELECT * FROM all_types_example;
CREATE INDEX v1_idx ON v1(my_int2);
```

Now we create the equivalent table in PostgreSQL.

```sql
-- PostgreSQL
CREATE TABLE all_types_example (
    my_bool              BOOL,
    my_bool_array        BOOL[],
    my_bytea             BYTEA,
    my_char              CHAR,
    my_char_array        CHAR[],
    my_varchar           VARCHAR(50),
    my_varchar_array     VARCHAR(50)[],
    my_name              name,
    my_name_array        name[],
    my_date              DATE,
    my_date_array        DATE[],
    my_time              TIME,
    my_time_array        TIME[],
    my_timestamp         TIMESTAMP,
    my_timestamp_array   TIMESTAMP[],
    my_int2              INT2,
    my_int2_array        INT2[],
    my_int4              INT4,
    my_int4_array        INT4[],
    my_int8              INT8,
    my_int8_array        INT8[],
    my_float4            FLOAT4,
    my_float4_array      FLOAT4[],
    my_float8            FLOAT8,
    my_float8_array      FLOAT8[],
    my_text              TEXT,
    my_text_array        TEXT[],
    my_uuid              UUID,
    my_uuid_array        UUID[],
    my_json              JSON,
    my_decimal           DECIMAL(28, 2),
    my_decimal_array     DECIMAL(28, 2)[]
);
```

After the pipeline completes, we can inspect the PostgreSQL table to ensure
that Feldera has written to it:

```sql
-- PostgreSQL
SELECT COUNT(*) FROM all_types_example;
 COUNT
-------
     5
(1 ROW)
```

### Outputting multi-dimensional arrays

When working with multi-dimensional arrays, like `BYTEA ARRAY`, PostgreSQL
expects the sub arrays to be of the same length. If not, the following error is
raised:

```
Multidimensional arrays must have sub-arrays with matching dimensions.
```

:::danger
If the sub-arrays are not of the same dimension, the transaction will fail and
the data will be lost.
:::

