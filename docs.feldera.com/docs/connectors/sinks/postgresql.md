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
| `on_conflict_do_nothing`         | bool    | `false`        | Specifies how the connector handles conflicts when executing an `INSERT` into a table with a primary key. In materialized mode, by default, an existing row with the same key is overwritten. Setting this flag to `true` preserves the existing row and ignores the new insert. <p> This setting does not affect `UPDATE` statements, which always replace the value associated with the key.</p><p>In CDC mode, by default, a conflict is an error. Setting this flag to `true` skips the conflicting row; see [Removing duplicate events](#removing-duplicate-events).</p> |
| `threads`                        | integer | `1`            | Number of parallel worker threads used to write to PostgreSQL. Each worker opens its own connection and handles a disjoint partition of the data. Increasing this value can improve throughput for large batches. Must be at least 1.                                                                                                                                                                                                                                                                                                                                       |
| `extra_columns`                  | array of strings |        | The list of PostgreSQL columns that the Feldera view does not write. The connector writes the value last set by the `set_extra_columns` command into each of them; see [Extra columns](#extra-columns).                                                                                                                                                                                                                                                                                                                                                                                                                                                |

[*]: Required fields

The schema of the PostgreSQL table should match the schema of the Feldera view, as outlined in the table below, with the following exceptions:

- Narrower Feldera types such as `INT2` and `FLOAT4` can be stored in wider PostgreSQL column types like `INT8` and `FLOAT8` respectively.
- Columns in the PostgreSQL table that are **nullable** or have **default** values may be omitted from the Feldera view.

### Extra columns

A PostgreSQL table may have more columns than the Feldera view that writes to
it, e.g., a batch label. The value of `extra_columns` is the list of these
columns. The `set_extra_columns` connector command sets the values written to
them while the pipeline runs:

```bash
curl -X POST \
  "http://127.0.0.1:8080/v0/pipelines/{pipeline_name}/views/{view_name}/connectors/{connector_name}/command" \
  -H "Content-Type: application/json" \
  -d '{"set_extra_columns": {"batch_label": "2026-01-17-morning", "loaded_by": "nightly-job"}}'
```

The command names a subset of `extra_columns`; a name outside that list is
rejected, and the error lists the permitted names. Every row the connector
writes from then on carries the values in effect at the time, until a later
command changes them. A `null` value writes SQL NULL. The response echoes the
values of every extra column set so far.

Values set this way are not part of the pipeline's checkpointed state, so a
pipeline that restarts writes NULL into these columns until the command is
issued again. Each extra column must therefore be nullable; a column default
does not help, because the connector always names the column in its `INSERT`
and so writes an explicit NULL rather than letting PostgreSQL apply the default.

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
update: other missing rows stay missing. An update of a row that is there changes only the
columns of the view: it does not check the other columns and does not use a
value of a sequence. An update of a missing row is an insert: it fires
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

##### Removing duplicate events

The connector can write an event more than once: when the connection to
PostgreSQL drops during a commit, and when a
[fault-tolerant](/pipelines/fault-tolerance) pipeline resumes after a crash
and writes again the output that it produced after its last checkpoint. Each
copy of an event has a new timestamp.

To keep one copy of each event, set `on_conflict_do_nothing` to `true`, and
give the table a primary key that identifies each change: the columns of the
view's unique key, a column of the view that changes on every update of a
row, such as a version number, and the operation column. For example:

```sql
-- PostgreSQL
CREATE TABLE feldera_events (
    id           INT,
    version      BIGINT,
    s            VARCHAR,
    __feldera_op CHAR,
    __feldera_ts BIGINT,
    PRIMARY KEY (id, version, __feldera_op)
);
```

The connector then skips a row whose key is already in the table, whether
the row is a copy or a real change, so choose the key with care:

- Leave out the timestamp column. Copies of an event have different
  timestamps, so they do not conflict.
- Include the version column. Without it, the connector keeps only the first
  insert, update, and delete of each key.
- Do not use this setting if a row can leave the view and later return with
  the same version, for example through a join. The return repeats the key
  of an earlier change, so the connector skips it.

The connector counts the events that it skips in the
`postgres_output_skipped_events_total` metric, which the pipeline's
`/metrics` endpoint exports. With a key that identifies each change, the
count grows only when the connector writes events again, after a dropped
connection or a resume. If it grows at other times, real changes share a key,
and the table is losing them. Skipped events still count toward the
connector's transmitted records.

With [at-least-once](/pipelines/fault-tolerance) fault tolerance, removing
duplicates is best effort. After a resume, the pipeline can group its input
into steps differently than before the crash, and so write a change as a
different event. For example, before the crash, one step inserts version 1
of a row and the next step updates it to version 2; after the resume, a
single step inserts version 2. The insert does not conflict with the update,
so the table keeps both. The connector can also write such an event after
the events of later changes to the row, so the timestamps do not order a
row's changes. Order them by the version column instead; at the same
version, a delete comes last.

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

