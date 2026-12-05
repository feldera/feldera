# Avro Format

:::note
This page describes configuration options specific to the Avro data format.
See [top-level connector documentation](/connectors/) for general information
about configuring input and output connectors.
:::

Feldera supports sending and receiving data in the Avro format. We currently only support
the Avro format in conjunction with Kafka [source](/connectors/sources/kafka) and
[sink](/connectors/sinks/kafka) transport connectors.
Avro is a strongly-typed format that requires a shared **schema** between the sender and receiver for successful
data encoding and decoding.

Feldera supports the streaming variant of the Avro format, where message schemas are managed
out-of-band by a **schema registry** service.  Instead of carrying the entire schema, Kafka messages
include only schema identifiers:

* **Sender**: Before sending the first message with a new schema, the sender registers the schema
  in the schema registry.
* **Receiver**: Upon receiving a message, the receiver retrieves the associated schema from the
  registry based on the schema identifier before decoding the message.

We support several Avro-based formats:

* **Raw** - every message contains a single Avro-encoded record that represents a row in a SQL
  table or view.
  * **Raw input**: An input connector configured with the raw Avro format treats all
   incoming messages as inserts, unless the `cdc_field` property names a field that holds
   the operation type of each message (see [Ingesting change data capture (CDC) records](#ingesting-cdc-records)).
  * **Raw output**: An output connector configured with the raw Avro format includes an operation type
   (`"op"`) as a header in each output Kafka message: `"op": "insert"` represents an insertion, `"op": "update"`
   represents an update, and `"op": "delete"` representa a deletion. The message key can optionally store
   the primary key (see the `key_mode` property).

* **Debezium** (input only) - used to synchronize a Feldera table with an external database using
  [Debezium](https://debezium.io/).  See [Debezium source connector documentation](/connectors/sources/debezium)
  for more details.

* **Confluent JDBC** (output only) - used to send incremental changes computed by Feldera
  to an external database using the [Confluent JDBC connector](https://docs.confluent.io/kafka-connectors/jdbc/current/sink-connector/).
  See [Confluent JDBC sink documentation](/connectors/sinks/confluent-jdbc) for details.

## Avro input

### Schema management and schema evolution

To decode an Avro message, Feldera must obtain the Avro schema that was used to produce it.
Typically, this schema is retrieved from the schema registry. Alternatively, users can manually
provide the schema as a JSON string as part of connector configuration.

When utilizing a schema registry, each message contains an embedded schema ID, which is used to
look up the corresponding schema in the registry. Usually, all messages in the input stream have
the same schema ID. However, the data producer can modify the message structure and its corresponding
schema ID mid-stream. For instance, Debezium updates the schema whenever there is a change in the
connected database schema. This process is known as **schema evolution**.

Feldera supports schema evolution, provided that all schemas in the input stream are compatible
with the SQL table declaration to which the stream is connected, as described below.

### Schema compatibility

The Avro schema consists of metadata specific to the format (e.g., raw or Debezium) and
a table record schema.  The record schema must match the schema of the SQL table that the
connector is attached to:

* The Avro schema must be of type `record`.

* For every non-nullable column in the table, a field with the same name and a compatible type must be present in the Avro schema
  Note that the Avro schema is allowed to contain fields that don't exist in the SQL table.  Such fields are ignored by the parser.
  Conversely, the SQL table can contain **nullable** columns that are not present in the schema.  Such columns will
  be set to `NULL` during deserialization.

* No type in the Avro schema, including in fields that the SQL table does not have, can be
  recursive: a named type cannot contain itself.  A `fixed` type can be at most 512 MiB.

A SQL column and a field in the Avro schema are compatible if the following conditions are satisfied:

* If the Avro field is nullable, the SQL column is also nullable (however, a non-nullable
  field can be deserialized into either nullable or non-nullable column).

* The SQL column type and Avro field type must match according to the following table:

| SQL                           | Avro           | Comment                                                             |
|-------------------------------|----------------|---------------------------------------------------------------------|
| `BOOLEAN`                     | `boolean`      |                                                                     |
| `TINYINT`, `SMALLINT`, `INT`  | `int`          |                                                                     |
| `BIGINT`                      | `long`         |                                                                     |
| `REAL`                        | `float`        |                                                                     |
| `DOUBLE`                      | `double`       |                                                                     |
| `DECIMAL(precision,scale)`    | `decimal`      | Precision and scale of the Avro decimal type must precisely match the SQL type.  |
| `CHAR`, `VARCHAR`             | `string`, `enum` | SQL string type can be deserialized from Avro strings, including strings whose logical type is set to `uuid`. Avro enums are also deserialized into SQL strings. |
| `UUID`                        | `string`       | The Avro logical type can be _optionally_ set to `uuid`.            |
| `BINARY`, `VARBINARY`         | `bytes`        |                                                                     |
| `DATE`                        | `int`          |                                                                     |
| `TIME`                        | `long` or `int`| logical type must be set to `time-millis` or `time-micros`          |
| `TIMESTAMP`                   | `long`         | logical type must be set to `timestamp-millis` or `timestamp-micros`|
| `ARRAY`                       | `array`        | Avro and SQL array element schemas must match                       |
| `MAP`                         | `map`          | SQL map keys must be of type `CHAR` or `VARCHAR`; Avro and SQL value schemas must match|
| `VARIANT`                     | `string`       | values of type `VARIANT` are deserialized from JSON-encoded strings (see [`VARIANT` documetation](/sql/json)) |
| user-defined types            | `record`       | Avro record schema must match SQL user-defined type definition according to the same schema compatibility rules as for SQL tables|

### Debezium logical types

When `update_format` is set to `debezium`, the connector additionally recognizes
Debezium's temporal and decimal
[semantic types](https://debezium.io/documentation/reference/connectors/postgresql.html#postgresql-data-types).
Debezium encodes these as plain Avro types annotated with a `connect.name`
attribute rather than as native Avro logical types. The connector converts each
value into the matching SQL column type:

| `connect.name`                          | Avro encoding                                               | SQL column  |
|-----------------------------------------|-------------------------------------------------------------|-------------|
| `io.debezium.time.Date`                 | `int` days since epoch                                      | `DATE`      |
| `io.debezium.time.Time`                 | `int` milliseconds since midnight                           | `TIME`      |
| `io.debezium.time.MicroTime`            | `long` microseconds since midnight                          | `TIME`      |
| `io.debezium.time.NanoTime`             | `long` nanoseconds since midnight                           | `TIME`      |
| `io.debezium.time.ZonedTime`            | ISO-8601 `string` (e.g. `10:15:30+01:00`)                   | `TIME`      |
| `io.debezium.time.Timestamp`            | `long` milliseconds since epoch                             | `TIMESTAMP` |
| `io.debezium.time.MicroTimestamp`       | `long` microseconds since epoch                             | `TIMESTAMP` |
| `io.debezium.time.NanoTimestamp`        | `long` nanoseconds since epoch                              | `TIMESTAMP` |
| `io.debezium.time.ZonedTimestamp`       | ISO-8601 `string` (e.g. `2011-12-03T10:15:30.030431+01:00`) | `TIMESTAMP` |
| `io.debezium.data.VariableScaleDecimal` | `{scale, value}` record                                     | `DECIMAL`   |

Notes:

* Any timestamp type can be deserialized into either a `TIMESTAMP` or a
  `TIMESTAMP WITH TIME ZONE` column; the connector stores the same instant in
  both cases. Zoned values are normalized to UTC.
* The equivalent `org.apache.kafka.connect.data.Date`, `.Time`, and `.Timestamp`
  types, emitted when Debezium's `time.precision.mode` is set to `connect`, are
  also supported.
* `io.debezium.data.VariableScaleDecimal` represents decimals whose scale is not
  fixed in the schema (for example, an unconstrained PostgreSQL `NUMERIC`). The
  wire scale may differ from the SQL column's scale.

### Configuration

The following properties can be used to configure the Avro parser. All of these properties are optional.  However,
either `registry_urls` or `schema` properties must be specified.

| Property                      | Type                        |Default | Description                                                 |
|-------------------------------|-----------------------------|--------|----------------------------------------------------------|
| `update_format`               | `"raw"` or `"debezium"`|`"raw"` | Format used to encode data change events in this stream|
| `schema`                      | string | | Avro schema used to encode all records in this stream, specified as a JSON-encoded string. When this property is set, the connector uses the provided schema instead of retrieving the schema from the schema registry. This setting is mutually exclusive with `registry_urls`. |
| `skip_schema_id` | Boolean | `false` | `true` if serialized messages only contain raw data without the header carrying schema ID. See [Confluent documentation](<https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format>) for more details|
| `cdc_field` | string | | Name of the field that holds the operation type of each record: `"I"` (insert), `"U"` (upsert), or `"D"` (delete). Only valid with the `raw` update format. See [Ingesting change data capture (CDC) records](#ingesting-cdc-records).|
| `registry_urls`               | array of strings|`[]`| List of schema registry URLs. When non-empty, the connector retrieves Avro message schemas from the registry.|
| `registry_proxy`              | string          | | Proxy that will be used to access the schema registry. Requires `registry_urls` to be set.|
| `registry_timeout`   | duration        | | Timeout used to connect to the registry, for example `10s`. Replaces the deprecated `registry_timeout_secs`. Requires `registry_urls` to be set.|
| `registry_username`           | string          | | Username used to authenticate with the registry.Requires `registry_urls` to be set. This option is mutually exclusive with token-based authentication (see `registry_authorization_token`).|
| `registry_password`           | string          | | Password used to authenticate with the registry. Requires `registry_urls` to be set.|
| `registry_authorization_token`| string          | | Token used to authenticate with the registry. Requires `registry_urls` to be set. This option is mutually exclusive with password-based authentication (see `registry_username` and `registry_password`).|

### Examples

Configure the Avro parser to receive raw Avro records without embedded schema ids using a static user-provided schema.

```sql
CREATE TABLE my_table (
    id INT NOT NULL PRIMARY KEY,
    ts TIMESTAMP
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "kafka_input",
      "config": {
        "topic": "my_topic",
        "start_from": "earliest",
        "bootstrap.servers": "127.0.0.1:19092"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "schema": "{\"type\":\"record\",\"name\":\"ExampleSchema\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"ts\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}]}]}",
        "skip_schema_id": true,
        "update_format": "raw"
      }
    }
}]');
```

Configure the Avro parser to ingest data change events from Debezium (refer to [Debezium connector documentation](/connectors/sources/debezium) for additional details on setting up the Debezium source connector).

```sql
CREATE TABLE my_table (
    id INT NOT NULL PRIMARY KEY,
    ts TIMESTAMP
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "kafka_input",
      "config": {
        "topic": "my_topic",
        "start_from": "earliest",
        "bootstrap.servers": "127.0.0.1:19092"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "registry_urls": ["http://127.0.0.1:18081"],
        "update_format": "debezium"
      }
    }
}]');
```

### <a name="ingesting-cdc-records"></a>Ingesting change data capture (CDC) records

Set the `cdc_field` property to ingest a raw Avro stream where each record holds its
operation type in a field, such as the output of a Feldera Avro connector with
[`cdc_field`](#emitting-change-data-capture-cdc-metadata) set.  The field must be a
`string` or an `enum`, optionally nullable, and must hold one of the following values:

| Value | Operation | Table with a primary key                                   | Table without a primary key                                              |
|-------|-----------|------------------------------------------------------------|--------------------------------------------------------------------------|
| `I`   | Insert    | Inserts the record, or replaces the row with the same key. | Adds the record as a new row.                                            |
| `U`   | Upsert    | Same as `I`.                                               | Same as `I`: adds a new row and keeps the old one.                       |
| `D`   | Delete    | Deletes the row with the same key, if there is one.        | Deletes one row equal to the record. The record must match the row in all columns. |

`I` and `U` have the same effect.  A `U` record replaces the old row only when the table
has a primary key, because it holds the new row, but not the old one.

A record with a different value, or a null, is a parse error.  The connector checks every
Avro schema it receives, from the `schema` property or from the schema registry: a schema
without the field, or with a field of a different type, is an error.

The field is also ingested as a column if the table has a column with the same name.

:::warning

Use `cdc_field` with a table that has a [primary key](/connectors/unique_keys).  In a
table without a primary key, a `U` record adds a row instead of replacing the old one,
and a `D` record that does not match a row in the table produces incorrect results.  The
connector logs a warning at startup when the table has no primary key.

:::

```sql
CREATE TABLE my_table (
    id INT NOT NULL PRIMARY KEY,
    ts TIMESTAMP
) WITH (
  'connectors' = '[{
    "transport": {
      "name": "kafka_input",
      "config": {
        "topic": "my_topic",
        "start_from": "earliest",
        "bootstrap.servers": "127.0.0.1:19092"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "registry_urls": ["http://127.0.0.1:18081"],
        "update_format": "raw",
        "cdc_field": "op"
      }
    }
}]');
```

### <a name="metadata"></a>Accessing Avro metadata

The Avro connector exposes the following metadata with every ingested record:

| Metadata attribute | SQL type                 | `CONNECTOR_METADATA()` field |
|--------------------|--------------------------|------------------------------|
| Avro schema ID     | `BIGINT`                 | `avro_schema_id`             |

This metadata can be stored in table columns using the [`CONNECTOR_METADATA()`](/sql/grammar#connector_metadata)
SQL function.  In the following example we extract the `avro_schema_id` attribute along with
[Kafka message metadata](/connectors/sources/kafka#accessing-kafka-metadata) from the Kafka connector:

```sql
CREATE TABLE my_table(
    x INT,
    avro_schema_id BIGINT DEFAULT CAST(CONNECTOR_METADATA()['avro_schema_id'] AS BIGINT),
    kafka_offset BIGINT DEFAULT CAST(CONNECTOR_METADATA()['kafka_offset'] AS BIGINT),
    kafka_partition INT DEFAULT CAST(CONNECTOR_METADATA()['kafka_partition'] AS INT)
) WITH (
    'materialized' = 'true',
    'connectors' = '[{
      "transport": {
          "name": "kafka_input",
          "config": {
              "topic": "meta_topic",
              "start_from": "earliest",
              "bootstrap.servers": "localhost:19092",
              "include_offset": true,
              "include_partition": true
          }
      },
      "format": {
        "name": "avro",
        "config": {
          "update_format": "raw",
          "registry_urls": ["http://localhost:18081"]
        }
      }
    }]');
```

### Ingesting Avro data via HTTP

You can also push Avro data to a pipeline via [HTTP](/connectors/sources/http).
The query parameters of the request configure the parser the way the
`config` object of a connector does: `format=avro`, the `schema` as a
URL-encoded JSON string, and `skip_schema_id=true`, because the request body
holds a bare Avro datum without the schema id header.  Each request body
holds exactly one datum.  A body with bytes after the datum is rejected.

The following request inserts the datum stored in the file `datum.avro`
into the table `my_table` of the first example above, using the schema of
that example.  Any Avro library can write such a file, for example
`fastavro.schemaless_writer` in Python.

```bash
curl -X 'POST' \
  'http://127.0.0.1:8080/v0/pipelines/my_pipeline/ingress/my_table?format=avro&update_format=raw&skip_schema_id=true&schema=%7B%22type%22%3A%22record%22%2C%22name%22%3A%22ExampleSchema%22%2C%22fields%22%3A%5B%7B%22name%22%3A%22id%22%2C%22type%22%3A%22int%22%7D%2C%7B%22name%22%3A%22ts%22%2C%22type%22%3A%5B%22null%22%2C%7B%22type%22%3A%22long%22%2C%22logicalType%22%3A%22timestamp-micros%22%7D%5D%7D%5D%7D' \
  -H 'Content-Type: application/octet-stream' \
  --data-binary @datum.avro
```

## Avro output

### Schema management

The Avro encoder generates an Avro schema, which the consumer can use to decode messages produced
by the encoder. For message formats that include key and value components with different schemas,
e.g., the Confluent JDBC connector format, or the raw format with `"key_mode": "key_fields"`, the encoder
generates both key and value schemas. If the connector configuration specifies a schema registry,
the encoder publishes both key and value schemas in the registry (see [Configuration](#configuration) below).

A `ROW` column becomes a nested Avro record, named after its path in the view: `v_c` for
column `c` of view `v`, `v_c_d` for a `ROW` field `d` inside it, `v_a_item` for the elements
of an array column `a`, and `v_m_value` for the values of a map column `m`. Avro requires the
names in a schema to be unique, so when two paths produce the same name, the second record
gets a numeric suffix, such as `v_a_b_2`. The nested records share the namespace of the
top-level record: in a key schema named `v.key`, column `c` becomes the record `v.key_c`.

The encoder supports an alternative workflow where users provide the schema as a JSON string
as part of connector configuration and the encoder produces messages using this schema instead of
generating it automatically. If the connector configuration specifies a schema registry, the encoder
publishes the user-provided schema to the registry.

### Views with unique keys

The Avro encoder supports views with unique keys:

- It uses the key columns to construct the Kafka message key.
- It can combine insert and delete updates for the same key into a single atomic update.

Use the `CREATE INDEX` statement to define a unique key for the view, and the `index` property
of the connector to associate the index with the connector.

See the [documentation](/connectors/unique_keys#views-with-unique-keys) for details.

### Configuration

The following properties can be used to configure the Avro encoder. All of these properties are optional.
However, exactly one of `registry_urls` and `schema` properties must be specified.

| Property                       | Type                        |Default | Description                                              |
|--------------------------------|-----------------------------|--------|----------------------------------------------------------|
| `update_format`                | `"raw"` or `"confluent_jdbc"`|`"raw"` | Format used to encode data change events in this stream. |
| `schema`                       | string | | Avro schema used to encode output records. When specified, the encoder will use this schema; otherwise it will automatically generate an Avro schema based on the SQL view definition. Specified as a string containing schema definition in JSON format. This schema must match precisely the SQL view definition, modulo nullability of columns.|
| `key_mode`                     | `"none"` or `"key_fields"` | `key_fields` when the `index` property of the connector is configured and `none` otherwise. | <p>Determines how the message key is generated when the Avro encoder is configured in the `raw` mode.</p><p>Set to `none` to generate messages without a key.</p><p>Set to `"key_fields"` to use the unique key columns of the view as the message key. This setting is supported when the output connector is configured with the `index` property. It utilizes the values of the index columns specified in the associated `CREATE INDEX` statement as the Avro message key. A separate Avro schema will be created and registered in the schema registry for the key component of the message.</p> |
| `namespace`                    | string | | Avro namespace for the generated Avro schemas.|
| `subject_name_strategy`        | `"topic_name"`, `"record_name"`, or `"topic_record_name"` | `topic_name` for `confluent_jdbc` update format or `record_name` for `raw` update format | <p>Subject name strategy used to publish Avro schemas used by the connector in the schema registry.</p><p>`topic_name`: the subject name is derived from the Kafka topic name. For update formats with both key and value components, use subject names `{topic_name}-key` and `{topic_name}-value` for key and value schemas respectively. For update formats without a key (e.g., `raw`, with `key_mode=none`), publish value schema under the subject name `{topic_name}`. Only applicable when using Kafka as a transport.</p><p>`record_name`: the name of the SQL relation name that the schema is derived from is used as the subject name: the SQL view name for the message value schema or the SQL index name for the message key schema.</p><p>`topic_record_name`: combines both the topic name and the record name to form the subject. For update formats with both key and value components, use subject names `{topic_name}-{record_name}-key` and `{topic_name}-{record_name}-value` for key and value schemas respectively. For update formats without a key, publish value schema under the subject name `{topic_name}-{record_name}`. Only applicable when using Kafka as a transport.</p>|
| `skip_schema_id`               | Boolean | `false` | Set to `true` if serialized messages should only contain raw data without the header carrying schema ID. `False` by default. See https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#wire-format|
| `registry_urls`                | array of strings| `[]` | List of schema registry URLs. When non-empty, the connector retrieves Avro message schemas from the registry.|
| `registry_proxy`               | string          | | Proxy that will be used to access the schema registry. Requires `registry_urls` to be set.|
| `registry_timeout`    | duration        | | Timeout used to connect to the registry, for example `10s`. Replaces the deprecated `registry_timeout_secs`. Requires `registry_urls` to be set.|
| `registry_username`            | string          | | Username used to authenticate with the registry.Requires `registry_urls` to be set. This option is mutually exclusive with token-based authentication (see `registry_authorization_token`).|
| `registry_password`            | string          | | Password used to authenticate with the registry. Requires `registry_urls` to be set.|
| `registry_authorization_token` | string          | | Token used to authenticate with the registry. Requires `registry_urls` to be set. This option is mutually exclusive with password-based authentication (see `registry_username` and `registry_password`).|
| `cdc_field`                    | string          | | <p>Optional name of the field used for Change Data Capture (CDC) annotations.</p> <p>Use this setting with data sinks that expect operation type (insert, delete, or update) encoded as a column in the Avro record, such as the [Iceberg Sink Kafka Connector](/connectors/sinks/iceberg).</p> <p> When set (e.g., `"cdc_field": "op"`), the specified field will be added to each record to indicate the type of change: <ul><li>`"I"` for insert operations</li> <li>`"U"` for upserts</li> <li>`"D"` for deletions</li></ul> </p> <p>If not set, CDC metadata will not be included in the records. Only works with the `raw` update format.</p>|
| `threads`                     | integer         | `4` | Number of parallel worker threads used to encode messages. **Only supported with [indexed outputs](/connectors/unique_keys).** |


### Examples

Configure the Avro encoder to send raw Avro records using a static user-provided schema.  The configuration does not
specify a schema registry URL, so the encoder will not try to publish the schema.

```sql
CREATE TABLE my_table (
   id BIGINT,
   name STRING
);

CREATE VIEW my_view
WITH (
  'connectors' = '[{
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
        "schema": "{\"type\":\"record\",\"name\":\"ExampleSchema\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"},{\"name\":\"ts\",\"type\":[\"null\",{\"type\":\"long\",\"logicalType\":\"timestamp-micros\"}]}]}"
      }
    }
  }]'
)
AS SELECT * FROM my_table;
```

Configure the Avro encoder to send raw Avro records. The connector is associated with a SQL index
`my_index` using the `index` property. This index specifies that the `id` field serves
as the unique key for the view.  The connector will use this key to combine delete and insert
operations with the same unique key into atomic updates. The encoder will generate two separate
schemas for the key and value components of the message and publish them in the schema registry.

```sql
CREATE TABLE my_table (
   id BIGINT,
   name STRING
);

CREATE VIEW my_view
WITH (
  'connectors' = '[{
    "index": "my_index",
    "transport": {
      "name": "kafka_output",
      "config": {
        "bootstrap.servers": "127.0.0.1:19092",
        "topic": "my_topic"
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
AS SELECT * FROM my_table;

CREATE INDEX my_index ON my_view(id);
```

Configure the Avro encoder to output changes in the format expected by the
[Confluent JDBC Kakfa Connect connector](https://docs.confluent.io/kafka-connectors/jdbc/current/sink-connector/).
The connector is associated with a SQL index `my_index` using the `index` property. This index specifies that
the `id` field serves as the unique key for the view.  The connector will use this key to combine delete and insert
operations with the same unique key into atomic updates.  The encoder will generate two separate schemas for the
key and value components of the message and publish them in the schema registry.

```sql
CREATE TABLE my_table (
   id BIGINT,
   name STRING
);

CREATE VIEW my_view
WITH (
  'connectors' = '[{
    "index": "my_index",
    "transport": {
      "name": "kafka_output",
      "config": {
        "bootstrap.servers": "127.0.0.1:19092",
        "topic": "my_topic"
      }
    },
    "format": {
      "name": "avro",
      "config": {
        "update_format": "confluent_jdbc",
        "registry_urls": ["http://127.0.0.1:18081"]
      }
    }
  }]'
)
AS SELECT * FROM my_table;

CREATE INDEX my_index ON my_view(id);
```

#### Emitting change data capture (CDC) metadata

Avro output encoder can be configured to include CDC metadata by setting
the parameter `cdc_field`. In this example, we set the `cdc_field` to "op".
Each output record will contain the field "op" which will have one of the
following values:

- `I`: **Insert**
- `D`: **Delete**
- `U`: **Upsert**

The [Iceberg Sink Kafka Connector](/connectors/sinks/iceberg) utilizes the CDC
metadata to maintain the materialized view in Iceberg.

Example:

```sql
CREATE MATERIALIZED VIEW pizzas WITH (
   'connectors' = '[
    {
      "index": "idx1",
      "transport": {
          "name": "kafka_output",
          "config": {
              "bootstrap.servers": "localhost:29092",
              "topic": "pizzas"
          }
      },
      "format": {
          "name": "avro",
          "config": {
              "registry_urls": ["http://localhost:18081"],
              "update_format": "raw",
              "cdc_field": "op",
              "subject_name_strategy": "topic_name"
          }
      }
    }
   ]'
) AS SELECT * FROM tbl ORDER BY order_number DESC LIMIT 10;
CREATE INDEX idx1 ON pizzas(order_number);
```
