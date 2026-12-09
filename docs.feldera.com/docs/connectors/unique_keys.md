# Uniqueness Constraints

Feldera does not require tables or views to have unique keys. However, specifying
them where applicable can improve the reliability of data ingestion from external
sources and data delivery to external sinks in two key ways:

1. **Idempotent updates.** Unique keys enable idempotent updates by ensuring that
 each record in a table or view has a unique and stable identifier. This allows systems
 to deterministically overwrite existing records, avoiding duplication when processing
 repeated updates.

2. **Atomic updates.** Unique keys allow updates to be applied as single atomic
 operations, rather than as separate delete and insert events.

3. **Ignoring deleted rows that do not exist.** Many connectors can
 provide table updates in the form of insertions or deletions. If a
 table has a primary key, deleting a non-existent record will have no
 effect. The engine does *not* reject deletions of non-existent records
 from tables *without* primary keys. Deleting a non-existent record for
 such tables will produce unexpected results or even pipeline crashes.

:::danger

Deleting records that do not exist from a table without a primary key is
an undefined operation, and can produce incorrect results or crashes.

:::

Below, we describe how unique keys are defined and used for tables and views in Feldera.

## Ingesting Data into Tables with Primary Keys

Feldera supports `PRIMARY KEY` constraints on tables using standard SQL
[syntax](/sql/grammar/#creating-tables). These constraints are enforced at runtime by
maintaining an internal index on the specified key columns:

- On **insert events**, Feldera atomically overwrites any existing record with the same primary key.

- On **delete events**, Feldera verifies that the specified key exists before applying the deletion.
 If no matching record is found, the delete is ignored.

- On **update events**, which change some columns of a record (see the
 [JSON format](/formats/json#the-insertdelete-format)), Feldera changes the record
 with the specified key. If no matching record is found, the update is ignored.

If the primary key includes a column with a [`LATENESS`](/sql/streaming#lateness-expressions)
annotation, Feldera rejects every insert, delete, or update event that violates the lateness
of this column, whether or not a record with the same key exists, and records the event
in [`ERROR_VIEW`](/sql/system#error_view).

## Views with Unique Keys

As Feldera processes changes to input tables, it emits incremental updates to output views as a stream of inserts and deletes. An update to an existing record is represented as a delete of the old value followed by an insert of the new value. In many cases, it is preferable to combine these two events into a single atomic update, which requires identifying them as pertaining to the same key.

The SQL language does not support primary or unique key constraints on views. Instead we use the [`CREATE INDEX` statement](/sql/grammar/) to define the key
as follows:

1. Use the `CREATE INDEX ON <view_name>(<column1>, ..., <columnN>)` statement to create an index that groups updates by the specified key columns.

2. Associate the index with an output connector by setting the connector’s `index` property to the name of the index. This allows the connector to merge insert and delete events for the same key into a single update event.

An index stores data only when its view is materialized.  A connector attached to an index
of a view that is not materialized receives the changes to the view, but cannot use
`send_snapshot`; declare the view with `CREATE MATERIALIZED VIEW` to send a snapshot
through an index (see [Materialized Tables and Views](/sql/materialized)).

The specific behavior of this transformation depends on the data format and transport protocol used. Currently, the `index` property is supported only for:
- Kafka output connectors configured with the [Avro
  format](/formats/avro/). With exactly once fault tolerance, the
  `confluent_jdbc` update format cannot write deletions (see [Message keys
  with exactly-once fault
  tolerance](/connectors/sinks/kafka#message-keys-with-exactly-once-fault-tolerance)).
- Kafka output connectors configured with the [JSON
  format](/formats/json#the-debezium-format) and `"update_format": "debezium"`.
  With exactly once fault tolerance, set `"tombstones_on_delete": false`.
- Kafka output connectors configured with the [JSON
  format](/formats/json#output-with-an-index) and
  `"update_format": "insert_delete"`.
- [Postgres output connector](/connectors/sinks/postgresql)
- [Delta Lake output connector](/connectors/sinks/delta)
- [Iceberg output connector](/connectors/sinks/iceberg)
- [DynamoDB output connector](/connectors/sinks/dynamodb)

:::info

Do you need unique key support for other transports and data formats?
Let us know by [filing an
issue](https://github.com/feldera/feldera/issues) on GitHub.

:::

### Example

#### Postgres

See the [Postgres Output Connector documentation](/connectors/sinks/postgresql)
for more examples.

```sql
CREATE TABLE t0 (id INT, s VARCHAR);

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
CREATE INDEX v1_idx ON v1(id);
```

#### Avro Format

See the [Avro format documentation](/formats/avro#examples-1) for more examples.


```sql
CREATE TABLE my_table (
   id BIGINT,
   name STRING
);

CREATE VIEW my_view
WITH (
  -- Associate `my_index` (see below) with an output connector via the connector’s `index` property.
  'connectors' = '[{
    "index": "my_index",
    "transport": {
      "name": "kafka_output",
      "config": {
        "bootstrap.servers": "127.0.0.1:19092",
        "topic": "my_topic",
        "auto.offset.reset": "earliest"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "update_format": "raw",
        "registry_urls": ["http://127.0.0.1:18081"]
      }
    }
  }]'
)
AS
   SELECT * FROM my_view;

-- Create an index over `my_view`.
CREATE INDEX my_index ON my_view(id);
```

#### JSON Format

With the Debezium update format, the connector writes one change event for each key, with
`op` set to `c`, `u`, or `d`, and keys each Kafka message by the index columns. After each
`d` event, the connector also writes a tombstone. See the
[JSON format documentation](/formats/json#the-debezium-format).

With the insert/delete update format, the connector writes one event for each key, and keys
each Kafka message by the index columns. The event is `insert` with the new row for an insert
or an update, and `delete` with the old row for a delete. See [Output with an
index](/formats/json#output-with-an-index).

The following example uses the Debezium update format. For the insert/delete update format,
set the format configuration to `{"update_format": "insert_delete"}`.

```sql
CREATE TABLE t (id INT NOT NULL PRIMARY KEY, s VARCHAR);

CREATE MATERIALIZED VIEW v WITH ('connectors' = '[{
  "index": "v_idx",
  "transport": {
    "name": "kafka_output",
    "config": {"bootstrap.servers": "localhost:9092", "topic": "v"}
  },
  "format": {
    "name": "json",
    "config": {"update_format": "debezium", "json_flavor": "default"}
  }
}]') AS SELECT * FROM t;

CREATE INDEX v_idx ON v(id);
```

:::warning

Unlike primary key constraints on tables, uniqueness of indexes on views is **not enforced** by the Feldera query engine. If an index is defined on columns that do not guarantee uniqueness, this may lead to incorrect behavior or data loss.

:::


