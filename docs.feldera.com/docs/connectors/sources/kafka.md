# Kafka input connector

Feldera can consume a stream of changes to a SQL table from Kafka with
the `kafka_input` connector.

The Kafka input connector supports [fault
tolerance](/pipelines/fault-tolerance).

## Kafka Input Connector Configuration

| Property                       | Type             | Default | Description |
|--------------------------------|------------------|---------|-------------|
| `topic` (required)             | string           |         | The Kafka topic to subscribe to. |
| `bootstrap.servers` (required) | string           |         | A comma separated list of Kafka brokers to connect to.
| `start_from`                   | variant          | latest  | The starting point for reading from the topic, one of `"earliest"`, `"latest"`, `{"offsets": [1, 2, 3, ...]}`, where `[1, 2, 3, ...]` are particular offsets within each partition in the topic, or `{"timestamp": <timestamp>}` where `<timestamp>` is a Kafka timestamp as an integer number of milliseconds since the epoch. |
| <a name="partitions">`partitions`</a> | integer list     |         | <p> The list of Kafka partitions to read from. </p> <p> Only the specified partitions will be consumed. If this field is not set, the connector will consume from all available partitions. </p><p> If `start_from` is set to `offsets` and this field is provided, the number of partitions must exactly match the number of offsets, and the order of partitions must correspond to the order of offsets. </p><p> If offsets are provided for all partitions, this field can be omitted. </p> |
| `log_level`                    | string           |         | The log level for the Kafka client. |
| `group_join_timeout` | duration | `10s` | Maximum time for the endpoint to join the Kafka consumer group during initialization, for example `10s`. Replaces the deprecated `group_join_timeout_secs`. |
| `initialization_timeout` | duration | `60s` | Maximum time to wait for the connector to reach a Kafka broker while it starts, for example `60s`. The connector retries transient broker errors, such as a broker that is not reachable, until this time passes. It does not retry SASL authentication errors. |
| `poller_threads`               | positive integer | 3       | Number of threads used to poll Kafka messages. Setting it to multiple threads can improve performance with small messages. Default is 3. Each partition being read is assigned to one of the threads, so the connector automatically caps the thread count at the partition count. |
| `resume_earliest_if_data_expires` | boolean       | false   | See [Tolerating missing data on resume](#tolerating-missing-data-on-resume). |
| `include_headers`              | boolean          | false   | Whether to include Kafka headers in connector metadata (see [Accessing Kafka metadata](#metadata)). |
| `include_topic`                | boolean          | false   | Whether to include Kafka topic name in connector metadata (see [Accessing Kafka metadata](#metadata)). |
| `include_partition`            | boolean          | false   | Whether to include Kafka partition in connector metadata (see [Accessing Kafka metadata](#metadata)). |
| `include_offset`               | boolean          | false   | Whether to include Kafka offset name in connector metadata (see [Accessing Kafka metadata](#metadata)). |
| `include_timestamp`            | boolean          | false   | Whether to include Kafka timestamp in connector metadata (see [Accessing Kafka metadata](#metadata)). |
| <a name="synchronize_partitions">`synchronize_partitions`</a> | boolean          | false   | Whether to read records in order of Kafka timestamp across partitions (see [Synchronizing partitions](#synchronizing-partitions)) |
| `lateness_unit_ms`             | integer          |         | With `synchronize_partitions`, the number of milliseconds in one unit of an integer column with `LATENESS`, so that the connector can use the column's `LATENESS` (see [Synchronizing partitions](#synchronizing-partitions)) |
| `header_filter`                | filter           |         | Drop messages whose Kafka headers do not match a boolean expression of regular expressions (see [Filtering messages by header](#header-filter)). |

The connector passes additional options directly to [**librdkafka**](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).  The connector does not accept the options that make librdkafka run a command or load code: `sasl.kerberos.kinit.cmd`, `plugin.library.paths`, `ssl.engine.location`, `ssl.engine.id`, and `ssl.providers`. librdkafka puts `sasl.kerberos.principal` and `sasl.kerberos.keytab` into its `kinit` shell command, so the connector limits their values. Neither value can start with `-`. The principal cannot be empty, and can only contain ASCII letters, digits, and `.`, `_`, `/`, `@`, `-`, `+`, `=`, `:`, `,`. The keytab cannot contain `"`, `$`, `` ` ``, `\`, `%`, or a control character.  Some of the relevant options:

* `group.id` is ignored.  The connector never uses consumer groups, so `enable.auto.commit`, `enable.auto.offset.store`, and other options related to consumer groups are also ignored.

* `auto.offset.reset`: This option has two purposes:

  - Primarily, it sets the starting point for reading partitions.  This option does
    not work for that purpose in Feldera.  Use `start_from` (described
    in the table above) instead.

  - Secondarily, it sets where the consumer restarts reading if the
    current offset becomes missing on the server, that is, if data is
    deleted or expires before the connector can read it.  This option
    is effective for that purpose in Feldera if the deletion occurs
    after the connector is initialized but before it starts reading,
    for example if the first read from the connector is delayed by
    [input connector orchestration](/connectors/orchestration) or if
    the pipeline starts paused.

* `queued.max.messages.kbytes`: The maximum size, in kilobytes, of the
  messages that librdkafka prefetches for each partition.  The connector
  default is 4096 (about 4 MB), not the librdkafka default of 65536.
  Each partition that the connector reads can use this much memory,
  plus one fetch (`max.partition.fetch.bytes`, 1 MiB by default).
  If your messages are several MB or larger, increase this option to
  read them faster.  Each partition then uses more memory.

* `fetch.max.bytes`: If you do not set `queued.max.messages.kbytes`,
  the connector sets this option to 52428800 (50 MiB), or to
  `message.max.bytes` if that is larger.  Without this default,
  librdkafka lowers this option to the `queued.max.messages.kbytes`
  limit (about 4 MB), which reduces throughput.

* `fetch.queue.backoff.ms`: The connector default is 10, not the
  librdkafka default of 1000.  When the prefetch for a partition reaches
  `queued.max.messages.kbytes`, librdkafka waits this many milliseconds
  before it fetches again.  With 1000, messages larger than
  `queued.max.messages.kbytes` are read slowly.

## Example usage

We will create a Kafka connector named `book-fair-sales`.
Kafka broker is located at `example.com:9092` and the topic is `book-fair-sales`.

Format in this example is newline-delimited JSON (NDJSON).
For example, there can be two messages containing three rows:

Message 1:
```text
{"insert": {"sid": 123, pid": 2, "sold_at": "2024-01-01 12:00:04", "price": 5.0}}
{"insert": {"sid": 124, pid": 12, "sold_at": "2024-01-01 12:00:08", "price": 20.5}}
```

Message 2:
```
{"insert": {"sid": 125, pid": 8, "sold_at": "2024-01-01 12:01:02", "price": 1.10}}
```

```sql
CREATE TABLE input (
   ... -- columns omitted
) WITH (
  'connectors' = '[
    {
      "transport": {
          "name": "kafka_input",
          "config": {
              "topic": "book-fair-sales",
              "start_from": "earliest",
              "bootstrap.servers": "example.com:9092"
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "insert_delete",
              "array": false
          }
      }
  }]'
)
```

### Starting from a specific offset

Feldera supports starting a Kafka connector from a specific offset in a specific
partition.

```sql
CREATE TABLE input (
   ... -- columns omitted
) WITH (
  'connectors' = '[
    {
      "transport": {
          "name": "kafka_input",
          "config": {
              "topic": "book-fair-sales",
              "start_from": {"offsets": [42]},
              "bootstrap.servers": "example.com:9092"
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "insert_delete",
              "array": false
          }
      }
  }]'
)
```

### How to write connector config

Below are a couple of examples on how to connect to a Kafka broker
by specifying
[the options passed to librdkafka](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
underneath.
Note that it is strongly recommended outside of test/dev
environments to have encrypted and authenticated communication.
In addition, in order for connectors to not have secrets in plaintext in their configuration,
it is recommended to use [secret references](/connectors/secret-references).

#### No authentication and plaintext (no encryption)

Default value for `security.protocol` is `PLAINTEXT`, as such
it does not need to be explicitly specified.

```json
"config": {
    "topic": "book-fair-sales",
    "start_from": "earliest",
    "bootstrap.servers": "example.com:9092"
}
```

#### SASL authentication and plaintext (no encryption)

```json
"config": {
    "topic": "book-fair-sales",
    "start_from": "earliest",
    "bootstrap.servers": "example.com:9092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "SCRAM-SHA-256",
    "sasl.username": "<USER>",
    "sasl.password": "<PASSWORD>"
}
```

#### No authentication and with encryption (SSL)

```json
"config": {
    "topic": "book-fair-sales",
    "start_from": "earliest",
    "bootstrap.servers": "example.com:9092",
    "security.protocol": "SSL"
}
```

#### SASL authentication and with encryption (SSL)

```json
"config": {
    "topic": "book-fair-sales",
    "start_from": "earliest",
    "bootstrap.servers": "example.com:9092",
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": "SCRAM-SHA-256",
    "sasl.username": "<USER>",
    "sasl.password": "<PASSWORD>"
}
```

For example, at the time of writing (15 May 2024),
Confluent Cloud Kafka C client tutorial configuration
uses `SASL_SSL` with SASL mechanism `PLAIN` (see
[their tutorial](https://developer.confluent.io/get-started/c/#kafka-setup),
select Kafka Location: Confluent Cloud, and then go to the Configuration tab).

#### SSL with PEM keys

```json
"config": {
    "topic": "book-fair-sales",
    "start_from": "earliest",
    "bootstrap.servers": "example.com:9092",
    "security.protocol": "SSL",
    "ssl.ca.pem": "-----BEGIN CERTIFICATE-----TOPSECRET0\n-----END CERTIFICATE-----\n",
    "ssl.key.pem": "-----BEGIN CERTIFICATE-----TOPSECRET1\n-----END CERTIFICATE-----\n",
    "ssl.certificate.pem": "-----BEGIN CERTIFICATE-----TOPSECRET2\n-----END CERTIFICATE-----\n"
}
```

PEM-encoded certificates can be passed directly in the configuration using
`ssl.*.pem` keys.

##### Multiple certificates

librdkafka only accepts multiple certificates when provided via
`ssl.certificate.location` keys (file paths) rather than directly
with `ssl.certificate.pem`.

This is documented in
[librdkafka issue #3225](https://github.com/confluentinc/librdkafka/issues/3225).

To work around this limitation, Feldera handles PEM-encoded certificates and
keys by:

1. Storing the value passed to `ssl.certificate.pem` into a file.
2. Naming the file using the SHA256 hash of the data.
3. Replacing the `ssl.certificate.pem` configuration option with
   `ssl.certificate.location` option that points to the newly saved file.

**Example:**

The updated configuration would look like:

```json
"config": {
    ...,
    "ssl.certificate.location": "path/to/certificate.pem"
}
```

> :warning: If both `ssl.certificate.pem` and `ssl.certificate.location` are set
the latter will be overwritten.

### Using Kafka as a Debezium transport

The Kafka connector can be used to ingest data from a source via
Debezium.  For information on how to setup Debezium integration for Feldera, see
[Debezium connector documentation](debezium.md).

### Connecting to AWS MSK with IAM SASL

Example of reading data from AWS MSK with IAM SASL.

:::important
- AWS credentials must either be set as Environment Variables or present in `~/.aws/credentials`.
- `sasl.mechanism` must be set to `OAUTHBEARER`.
- `security.protocol` must be set to `SASL_SSL`.
- When the `sasl.mechanism` is `OAUTHBEARER`, the AWS region for MSK must either be set via the environment
  variable `AWS_REGION` or the `region` field in connector definition as in the example below.

Other protocols and mechanisms aren't supported.
:::

```sql
CREATE TABLE input (
   ... -- columns omitted
) WITH (
   'connectors' = '[
    {
      "transport": {
          "name": "kafka_input",
          "config": {
              "bootstrap.servers": "broker-1.kafka.region.amazonaws.com:9098,broker-2.kafka.region.amazonaws.com:9098",
              "sasl.mechanism": "OAUTHBEARER",
              "security.protocol": "SASL_SSL",
              "region": "<AWS_REGION>",
              "topic": "<TOPIC>"
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "insert_delete",
              "array": false
          }
      }
   }
   ]'
);
```

Example of reading data from GCP Managed Service for Apache Kafka with OAUTHBEARER.

:::important
- `sasl.mechanism` must be set to `OAUTHBEARER`.
- `security.protocol` must be set to `SASL_SSL`.
- `oauth_provider` must be set to `gcp`.
- Google credentials are resolved from Application Default Credentials: a service account key or user
  credentials file (e.g., as set up by `gcloud auth application-default login`), or, on GKE with Workload
  Identity configured, the metadata server.
- GCP Managed Kafka authenticates a named principal, which Feldera takes from the service account email
  in the credentials, or from the metadata server. Credentials that name no principal, including the user
  credentials written by `gcloud auth application-default login`, require the principal in the
  `GOOGLE_MANAGED_KAFKA_AUTH_PRINCIPAL` environment variable. Setting that variable also overrides the
  principal derived from the credentials.

Other protocols and mechanisms aren't supported.
:::

```sql
CREATE TABLE input (
   ... -- columns omitted
) WITH (
   'connectors' = '[
    {
      "transport": {
          "name": "kafka_input",
          "config": {
              "bootstrap.servers": "bootstrap.<CLUSTER>.<REGION>.managedkafka.<PROJECT>.cloud.goog:9092",
              "sasl.mechanism": "OAUTHBEARER",
              "security.protocol": "SASL_SSL",
              "oauth_provider": "gcp",
              "topic": "<TOPIC>"
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "insert_delete",
              "array": false
          }
      }
   }
   ]'
);
```

## <a name="metadata"></a>Accessing Kafka metadata

Kafka messages include several metadata attributes in addition to the payload. These can be extracted by the Kafka connector and accessed from SQL:

| Metadata attribute | SQL type                 | `CONNECTOR_METADATA()` field |Configuration option |
|--------------------|--------------------------|------------------------------|---------------------|
| Message headers    | `MAP<STRING, VARBINARY>` | `kafka_headers`              |`include_headers`    |
| Topic name         | `VARCHAR`                | `kafka_topic`                |`include_topic`      |
| Partition          | `INT`                    | `kafka_partition`            |`include_partition`  |
| Message offset     | `BIGINT`                 | `kafka_offset`               |`include_offset`     |
| Timestamp          | `TIMESTAMP`              | `kafka_timestamp`            |`include_timestamp`  |

A Kafka timestamp outside the legal [`TIMESTAMP` range](/sql/datetime#timestamps)
is clamped to that range: an earlier timestamp becomes `0001-01-01 00:00:00`,
and a later one becomes `9999-12-31 23:59:59.999999`.

Some applications need to ingest and store these attributes alongside the message payload.
The steps below describe how to extract and use Kafka metadata in SQL tables.

1. **Enable metadata extraction in the Kafka connector.**
   Use the configuration options listed in the table above to enable only the metadata fields your application needs.
   Extracting unnecessary attributes adds overhead to ingestion and processing.

2. **Use metadata values to populate table columns.**
   Enabled metadata attributes are exposed via the `CONNECTOR_METADATA()` function, which returns a
   `VARIANT` containing a map with all selected attributes. You can reference these values in `DEFAULT`
   expressions to initialize table columns:

```sql
CREATE TABLE my_table(
    x INT,
    kafka_headers MAP<STRING, VARBINARY> DEFAULT CAST(CONNECTOR_METADATA()['kafka_headers'] AS MAP<STRING, VARBINARY>),
    kafka_timestamp TIMESTAMP DEFAULT CAST(CONNECTOR_METADATA()['kafka_timestamp'] AS TIMESTAMP),
    kafka_topic VARCHAR DEFAULT CAST(CONNECTOR_METADATA()['kafka_topic'] AS VARCHAR),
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
              "include_headers": true,
              "include_topic": true,
              "include_offset": true,
              "include_partition": true,
              "include_timestamp": true
          }
      },
      "format": {
          "name": "json",
          "config": {
              "update_format": "raw",
              "array": false
          }
      }
  }]');
```

### Converting Kafka header values to strings

Kafka headers can contain arbitrary byte arrays, but in practice they typically hold UTF-8–encoded strings.
Use the `BIN2UTF8` function to convert binary values to text:

```sql
CREATE MATERIALIZED VIEW v AS
SELECT
  BIN2UTF8(kafka_headers['my_header']) AS my_header
FROM t;
```

## <a name="header-filter"></a>Filtering messages by header

The `header_filter` option drops incoming messages whose Kafka headers do not
match a filter. Dropped messages are discarded before parsing and never reach
the pipeline. When `header_filter` is omitted, all messages are admitted.

A filter is a boolean expression whose leaves test individual header values
against regular expressions. Each node is a JSON object with a single key:

| Node       | Value                | Matches when                                    |
|------------|----------------------|-------------------------------------------------|
| `header`   | `{name, pattern}`    | a header named `name` has a value matching `pattern` |
| `and`      | list of filters      | every nested filter matches                     |
| `or`       | list of filters      | at least one nested filter matches              |
| `not`      | a filter             | the nested filter does not match                |

The `header` leaf takes two fields:

* `name`: the header name, matched exactly against the header key.
* `pattern`: a [regular expression](https://docs.rs/regex/latest/regex/#syntax)
  tested against the header value. The value is matched as raw bytes, so
  non-UTF-8 values work. The pattern must match the **entire** value (it is
  anchored automatically), so `^` and `$` are unnecessary.

Leaf matching details:

* A message with no header of the given `name` does not match the leaf.
* A header present with a null value is matched as an empty byte sequence.
* If a header appears more than once, the leaf matches when any of its values
  match.

Filtering is independent of [`include_headers`](#metadata): a header can be used
in a filter whether or not it is also exposed to SQL through
`CONNECTOR_METADATA()`.

### Examples

Admit only messages whose `event-type` header is exactly `created` or
`updated`:

```json
"header_filter": {
  "header": { "name": "event-type", "pattern": "created|updated" }
}
```

Admit messages from `prod` or `staging`, unless they carry a `skip` header set
to `true`:

```json
"header_filter": {
  "and": [
    { "or": [
        { "header": { "name": "env", "pattern": "prod" } },
        { "header": { "name": "env", "pattern": "staging" } }
    ]},
    { "not": { "header": { "name": "skip", "pattern": "true" } } }
  ]
}
```

## Tolerating missing data on resume

The `resume_earliest_if_data_expires` setting controls how the Kafka
input connector behaves when a pipeline configured with at-least-once
[fault tolerance](/pipelines/fault-tolerance) resumes from a
checkpoint and the configured Kafka topic no longer has data at the
offsets saved in the checkpoints:

- If `resume_earliest_if_data_expires` is false, which is the default,
  then the connector will report an error and the pipeline will fail
  to start.  This behavior makes sense because it is no longer
  possible to continue the pipeline from where it left off.

- If `resume_earliest_if_data_expires` is true, then the connector
  will log a warning and start reading data from the earliest offsets
  now available in the topic.  This is reasonable behavior in the
  special case where some errors were detected in the data in the
  Kafka topic and the topic was deleted and recreated with correct
  data starting at the point of an earlier checkpoint, and the
  pipeline was restarted from that checkpoint.

This setting only has an effect when a Kafka topic cannot be read at
the checkpointed offsets.  It has no effect if fault tolerance is not
enabled, or if exactly once fault tolerance is enabled, or at any time
other than the point of resuming from a checkpoint.

## Errors and health

The connector reports problems as described in
[Errors and health](/connectors#errors-and-health).

When the connector cannot reach a broker, librdkafka retries, and the
connector loses no data, because it reads by offset.  Thus, this is not an
error.  The connector reports unhealthy if it cannot fetch from a partition
that it reads, because the leader of the partition is not up or the
partition has no leader.  The description names the brokers and partitions,
and gives the first error of the outage.  The connector reports healthy
again when the leader of each partition that it reads is up.
Other librdkafka errors, which are not failures to reach a broker, stay
non-fatal errors.

The connector finds the state of the brokers in the statistics of
librdkafka, which come every `statistics.interval.ms` (default 10000).  Thus,
it can report unhealthy or healthy up to that long after the change.  An
error on a connection that the connector does not fetch through, for example
to a bootstrap broker, does not make the connector unhealthy.  If you set
`statistics.interval.ms` to 0, any connection error makes the connector
unhealthy, and the next message that it reads makes it healthy again.

A fatal librdkafka error stops the connector, and the connector reports it as
a fatal error.

## Partition changes

Kafka supports increasing, but not decreasing, the number of
partitions in a topic.  Feldera will only read partitions that existed
in a topic at the time that the pipeline was started or resumed from a
checkpoint.  To make a running Feldera pipeline start to read newly
added partitions, stop the pipeline with a checkpoint and then resume
it.

> If `partitions` is set to a list of partition numbers or
`start_from` is set to a list of partition offsets, this is not
possible.  Instead, force-stop the pipeline, clear its storage, change
the configuration, and restart the pipeline from an empty state.

## Synchronizing partitions

When lateness is enabled on a Feldera table, Feldera only produces
correct output if input arrives approximately in order within the
bounds of the lateness.  If `synchronize_partitions` is `false` (the
default), the Kafka input connector can reorder input when there are
multiple partitions:

- If partitions start at different times, then reading all the
  partitions in parallel will naturally consume data out of order.

- Even if they start at the same time, partitions might contain events
  at different rates.

- Even if the partitions start at the same time and have the same number
  of events per unit time, if partitions are spread across brokers,
  different brokers may fetch data at different rates.

- Even if all of the partitions are on a single broker, one cannot
  expect all of the partitions to naturally remain exactly in sync
  forever.

Set `synchronize_partitions` to `true` to address the issue by
synchronizing ingestion across partitions, ingesting records in order
of their Kafka event timestamps.  The connector keeps track of the
latest timestamp that it has received in each partition.  A partition
can still receive records with timestamps from its latest one onward,
so no record can become late if the connector ingests only the records
whose timestamps are less than the earliest of these plus the table's
`LATENESS`.  The connector uses the shortest `LATENESS` of the table's
`TIMESTAMP` and `DATE` columns.  An integer column's `LATENESS` is in the
column's own units, so the connector uses it only if `lateness_unit_ms`
gives the number of milliseconds in one unit, for example 1 for a column
of milliseconds or 1000 for a column of seconds.  If the table has no
such column, the connector ingests the records whose timestamps are no
later than the earliest latest timestamp.
A [distributed connector](#distributed-connectors) does the same
across all of its hosts.

Synchronized input can be slower than input that is not synchronized,
because the slowest partition sets the pace for all of them.  A
distributed connector also waits for the multihost coordinator each
time that the earliest timestamp moves forward, so it is fastest when
the table has a column with a `LATENESS` that the connector uses, as
described above, and that `LATENESS` is long compared with the time
between records.  Without such a column, it ingests about one timestamp
per step, and each step waits for a round trip to the coordinator, which
can be very slow.

Pitfalls of this solution include:

- Kafka event timestamps are not necessarily monotonically increasing
  even within a single partition.  If timestamps jump backward beyond
  the lateness, then this can also cause correctness problems.

  (This can be avoided by keeping clocks on Kafka producers and brokers
  synchronized.)

- The connector orders records by their Kafka timestamps, but the table
  drops late records by its `LATENESS` column.  Differences between the
  clocks of producers (or of brokers, with `LogAppendTime`) therefore add
  to the disorder of the `LATENESS` column.  To drop no records, make the
  `LATENESS` larger than the largest clock difference, plus the largest
  delay between the time in the `LATENESS` column and the time that the
  record is produced.

- If an event with a timestamp far in the future is added to a
  partition, that event, and all those that follow it, will never be
  processed.

- If one or a few partitions have timestamps far behind the others, only
  those partitions will be processed until all the old events are
  processed.  (This is the flip side of the previous pitfall.)

- One or more empty partitions will prevent any data from being
  processed at all, because there is no way to know the timestamp for
  the first event that will be added to that partition.  This also
  applies to a partition that has not received an event since the
  connector started, for example after a restart from a checkpoint or
  with `start_from` set to `latest`, even if it had events before.

- An event without a timestamp counts as no later than the events
  before it in its partition.  A partition that has received only events
  without timestamps holds back the events of all the other partitions.

- A partition that stops receiving events holds back the events of the
  other partitions that are later than its latest event.

- With `enable.partition.eof`, a partition that reaches its end holds
  back nothing from then on.  Events that are added to it later can be
  late.

## Distributed connectors

In a multihost pipeline, Feldera assigns each input connector to one
host by default.  That host does all of the work to read the
connector's data.  When a pipeline has several input connectors that
read comparable amounts of data, this spreads the network and CPU
load across the hosts.  But when one input connector reads most of
the pipeline's data, one host does most of the work.

To spread the work of one Kafka input connector across the hosts, set
the generic [`distributed`](/connectors#distributed) attribute to
`true`.  Then the connector runs on every host, and each host reads a
different subset of the topic's partitions.  Together, the hosts read
each partition exactly once.

```json
{
  "transport": {
    "name": "kafka_input",
    "config": {
      "bootstrap.servers": "redpanda:9092",
      "topic": "big_topic"
    }
  },
  "format": {"name": "json"},
  "distributed": true
}
```

The hosts divide the partitions as follows:

- Each partition goes to exactly one host.  In order by partition
  number, consecutive partitions go to consecutive hosts.
- If [`partitions`](#partitions) is set, then the hosts divide only
  the listed partitions, evenly even if their numbers are not
  consecutive.  If `start_from` lists offsets, then each host uses the
  offsets of its own partitions.
- If the topic has fewer partitions than the pipeline has hosts, then
  some hosts read no partitions.  Such a host ends its input as soon
  as the connector runs.  Different distributed connectors
  start their partitions at different hosts, so that several small
  topics still use different hosts.
- If partitions are added to the topic, then the pipeline reads them
  after it restarts, as for a connector that is not distributed.
- When the pipeline resumes from a checkpoint, each host reads the same
  partitions as before, even if input connectors were added or removed.
  A host that would read different partitions refuses to resume,
  because its checkpoint has offsets only for its old partitions.
  As for any multihost pipeline, the pipeline must have the same number
  of hosts as when it took the checkpoint (see [checkpoint
  sync](/pipelines/checkpoint-sync#how-sync-works)).

Limits:

- A distributed connector that feeds a [table with LATENESS] must set
  [`synchronize_partitions`](#synchronize_partitions).  Otherwise, a
  host that reads ahead of the others could make their records late,
  so the pipeline refuses to start.  With `synchronize_partitions`, the
  hosts ingest their partitions in timestamp order together, through
  the multihost coordinator, which can make ingestion slower (see
  [Synchronizing partitions](#synchronizing-partitions)).
- To change `distributed` changes the connector's configuration.  A
  pipeline that resumes from a checkpoint treats the connector like
  any other connector whose configuration changed.
- The pipeline and its multihost coordinator must both support
  distributed connectors.  If a host runs a version that does not, the
  pipeline fails to start, instead of reading each record once per host.

[table with LATENESS]: /sql/streaming/#lateness-expressions

## Additional resources

For more information, see:

* [Tutorial section](/tutorials/basics/part3#step-2-configure-kafkaredpanda-connectors) which involves
  creating a Kafka input connector.

* Data formats such as [JSON](/formats/json) and
  [CSV](/formats/csv)

* Overview of Kafka configuration options:
  [librdkafka options](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
