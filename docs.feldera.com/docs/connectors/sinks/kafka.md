# Kafka output connector

Feldera can output a stream of changes to a SQL table or view to a Kafka topic.

The Kafka output connector supports [fault tolerance](/pipelines/fault-tolerance).
[Delivery, retries, and backpressure](#delivery-retries-and-backpressure)
describes what the connector does when the broker is slow or down, what it
reports, and the [metrics](#output-metrics) it exports.

## Kafka Output Connector Configuration

| Property                       | Type             | Default | Description |
|--------------------------------|------------------|---------|-------------|
| `topic` (required)             | string           |         | The Kafka topic to send to. |
| `bootstrap.servers` (required) | string           |         | A comma separated list of Kafka brokers to connect to. |
| `headers`                      | array of objects |         | Kafka headers to be added to each message produced by this connector. A header specifies a key and, optionally, a value. The value must be a string or an array of bytes, e.g., `[{"key": "key1", "value": "val1"}, {"key": "key2", "value": [1,2,3,4,5]}, {"key": "key3"}]`|
| `log_level`                    | string           |         | The log level for the Kafka client. |
| `initialization_timeout` | duration | `60s` | Maximum time to wait for the connector to connect to a Kafka broker, for example `60s`. The connector retries transient broker errors, such as a broker that is not reachable, until this time passes. It does not retry SASL authentication errors. Replaces the deprecated `initialization_timeout_secs`. |
| `kafka_service`                | string           |         | If specified, this service is used to provide defaults for the Kafka options. |
| `region`                       | string           |         | The AWS region to use while connecting to AWS Managed Streaming for Kafka (MSK). |
| `fault_tolerance`              | object           |         | librdkafka options the connector uses when the pipeline runs with [exactly-once fault tolerance](/pipelines/fault-tolerance). See [Fault tolerance options](#fault-tolerance-options). |

The connector passes additional options directly to [**librdkafka**](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).
See [relevant options for producers](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md).
The connector does not accept the options that make librdkafka run a command or load code: `sasl.kerberos.kinit.cmd`, `plugin.library.paths`, `ssl.engine.location`, `ssl.engine.id`, and `ssl.providers`. librdkafka puts `sasl.kerberos.principal` and `sasl.kerberos.keytab` into its `kinit` shell command, so the connector limits their values. Neither value can start with `-`. The principal cannot be empty, and can only contain ASCII letters, digits, and `.`, `_`, `/`, `@`, `-`, `+`, `=`, `:`, `,`. The keytab cannot contain `"`, `$`, `` ` ``, `\`, `%`, or a control character.

### Fault tolerance options

A pipeline configured for exactly-once
[fault tolerance](/pipelines/fault-tolerance) writes to Kafka through
transactions, which needs a consumer as well as a producer. `fault_tolerance`
adds librdkafka settings for those two clients:

| Property           | Type   | Default | Description |
|--------------------|--------|---------|-------------|
| `consumer_options` | object | `{}`    | Options passed to librdkafka for consumers only, overriding the connector's other Kafka options. |
| `producer_options` | object | `{}`    | Options passed to librdkafka for producers only, overriding the connector's other Kafka options. |
| `ignore_unknown_last_transaction` | boolean | `false` | Replay output even when the connector cannot find which transactions it already wrote. See [Deleted records and recovery](#deleted-records-and-recovery). |

`fault_tolerance` does not turn transactional writes on or off; the pipeline's
fault tolerance model does. Omitting `fault_tolerance` leaves the consumer and
producer with the connector's other Kafka options and the librdkafka defaults.

The connector leaves producer batching (`batch.size`, `batch.num.messages` and
`linger.ms`) at the librdkafka defaults, and you can tune it in
`producer_options`. It sets `acks`, `enable.idempotence`, `retries` and
`socket.nagle.disable` itself, and rejects other values for them.

```json
"fault_tolerance": {
  "consumer_options": {"fetch.max.bytes": "10485760"},
  "producer_options": {"compression.type": "lz4"}
}
```

### Message keys with exactly-once fault tolerance

To discard duplicate output after a restart, an exactly-once connector
records a position in every message, and on startup reads the last message
in each partition. Where the position goes depends on whether the format
supplies a message key:

- **No key** (for example, JSON with `insert_delete`): the position is the
  message key, and messages are spread across partitions in turn.
- **A key** (for example, JSON `debezium`, JSON `insert_delete` with an
  `index`, or JSON or Avro with `key_fields`):
  the format's key is the message key, and the position is in a header named
  `__feldera_position`, ahead of any other headers. Kafka assigns the
  partition from the key, so all messages with the same key go to the same
  partition in order, and consumers can share a topic's partitions.
  `__feldera_position` is reserved; consumers can ignore it.

A message with a key but no value (a tombstone) is not supported in this
mode, because compaction eventually removes tombstones, and recovery would
then read an older position and write committed output again. The Avro
`confluent_jdbc` format and the JSON `redis` format write deletions as
tombstones, so with exactly-once fault tolerance their deletions are reported
as errors and not written. Use a format that writes a deletion with a value,
such as `debezium`, or at-least-once fault tolerance. Other formats are safe
on compacted topics.

The JSON `debezium` format with an `index` writes each deletion as a `d` event
with a value, and then a tombstone. With exactly-once fault tolerance, set
`"tombstones_on_delete": false` in its format configuration. Otherwise the
connector writes the `d` events and reports an error for each tombstone. See
[the Debezium format](/formats/json#the-debezium-format).

The JSON `insert_delete` format with an `index` writes each deletion as a
`delete` event with a value. It writes tombstones only when
`"tombstones_on_delete"` is `true`. See [Output with an
index](/formats/json#output-with-an-index).

## Delivery, retries, and backpressure

For pipelines without exactly-once fault tolerance, the connector defaults
`message.timeout.ms` to `0`: temporary broker failures are retried without a
delivery deadline. When the producer queue fills, the connector waits for room.
The controller's output queue then fills to `max_queued_records`, and the
pipeline stops advancing until the sink catches up. Configure
`queue.buffering.max.messages` and `queue.buffering.max.kbytes` to bound the
producer queue; the byte limit takes priority. These bounds apply per connector.

At the end of each output batch, the connector waits until Kafka acknowledges
or fails every record that it sent. Thus, a checkpoint never covers records
that are only in the producer queue. While the broker is unreachable, this
wait stops the sink, and output backs up as described above.

To restore the former five-minute delivery deadline, add either
`"message.timeout.ms": "300000"` or `"delivery.timeout.ms": "300000"` to the
transport's `config` object. The two names are aliases; configure only one.
An explicit finite timeout or retry count can cause undelivered records to be
dropped. Permanent errors, such as a rejected oversized message, can also lose
records, even if a checkpoint covers them. The connector reports these losses
as errors. Shutdown does not
guarantee delivery of records still in the non-fault-tolerant producer queue.

The connector reports unhealthy when a pending message has waited at least
10 seconds for delivery and no delivery completed in the last 10 seconds. A
delivery that fails loses the record, so the connector reports it as an
error, and not in its health. A slow broker that keeps acknowledging is not a stall,
however long its queue. This check also runs on a quiet connector with spare
queue capacity and when statistics are disabled. Records purged from the
producer queue when the pipeline stops count as delivery errors in the
metrics but are not reported as connector errors.
Enqueuing another message does not establish recovery. A successful delivery
restores healthy status only if no other message is overdue. After a fatal
error, the connector sends no more records. Fix the underlying broker or
configuration problem and restart the pipeline. Broker connection failures
during an outage are logged as warnings. They are not counted as connector
errors, because the queued records are retained.

These delivery defaults and health rules apply to the non-fault-tolerant sink.
The exactly-once sink uses Kafka transactions, described next.

### Exactly-once delivery and recovery

With [exactly-once fault tolerance](/pipelines/fault-tolerance), the connector
writes each step's output in one Kafka transaction and commits it at the end
of the step. The producer retries deliveries without a retry limit. A
transaction that stays open longer than `transaction.timeout.ms` (60 seconds
by default) fails on the broker side.

The connector keeps a copy of every record of the open transaction until the
commit succeeds, because a transaction cannot be retried as it is: librdkafka
fails a transaction at its first failed delivery, and the broker aborts a
transaction older than `transaction.max.timeout.ms` (15 minutes by default).
When a delivery fails or the commit reports that the transaction must be
aborted, the connector aborts it, begins a new one, sends the kept records
again, and commits. It repeats this, with a growing backoff of up to 10
seconds, until the commit succeeds or the pipeline shuts down. When only the
commit call times out, the connector calls commit again and does not send the
records again. Aborted attempts stay invisible to consumers that read with
`isolation.level=read_committed`, so successfully committed records appear
once.

A record that the client refuses for its own sake, such as one larger than
`message.max.bytes`, is dropped and reported as a connector error, including
when a replay first discovers the refusal. Other records in the transaction
can still commit. A refusal by the broker, for example a batch larger than the
topic's `max.message.bytes`, fails every record of the batch, so the connector
cannot single out a record and drops nothing: it aborts and replays as after
any other failure. When three aborts in a row, over at least five seconds,
fail for a reason other than a delivery timeout, the connector adds the
reason to its unhealthy status and keeps retrying. This is not an error,
because the connector drops nothing. Besides a refused batch, this covers a revoked topic permission, a
deleted topic, and a transaction whose output takes longer than
`transaction.timeout.ms` to send and commit. For large steps, such as the
first output after a snapshot, raise that option in the producer options, up
to the broker's `transaction.max.timeout.ms`.

The kept records live in memory up to 64 MiB per connector and spill to an
unnamed temporary file above that. The file is in the pipeline's storage
directory when the pipeline has one on the local file system, and in the
system temporary directory otherwise. It holds the output of the open
transaction beyond the first 64 MiB, so plan for free space equal to the
largest transaction's output, for example the first output after a snapshot
or a backfill. The file goes away at commit. An I/O error on that file is
fatal for the connector. A record refused by the client, such as an oversized
message, is reported once and is not kept.

The connector reports unhealthy while it retries, aborts, or replays, and
while a push waits for room in a full producer queue for more than 5 seconds.
It reports healthy again after the next successful commit.

A fatal producer error makes the connector do what a pipeline restart does,
without stopping the pipeline. It retries each of these steps with backoff
until it succeeds:

1. It creates a new producer and initializes its transactions. This fences any
   other producer with the same `transactional.id` (here the topic name) and
   aborts that producer's open transaction.
2. It reads the last committed position from the topic again.
3. If the topic does not have the open transaction yet, it sends the
   transaction again and commits. If another producer already committed the
   transaction, it skips the transaction, so that the transaction is not
   written twice.

It reports unhealthy for each replacement, with the cause, and healthy again
after the next commit. A replacement is not an error, because it loses no
records. If the connector skips a transaction that another producer
committed, it reports an error, because it drops the records of that
transaction. The usual fatal error is a
fenced producer, which has two causes that the client reports with the same
error. The report uses the transaction's age to name the probable cause:

| Transaction open for | Probable cause | What to do |
|---|---|---|
| `transaction.timeout.ms` or more | The broker expired the transaction, for example during an outage. | Raise `transaction.timeout.ms` in the producer options, up to the broker's `transaction.max.timeout.ms`. |
| Less than `transaction.timeout.ms` | Another producer started with the same `transactional.id`. | Make sure that only one pipeline writes to the topic. See below. |

The other producer can be an old instance of the same pipeline that still
runs, for example after a failover. That is safe: both instances write the
same output, and each transaction is committed once. If the other producer is
a different pipeline, the two pipelines keep fencing each other. Each one
skips the transactions that the other committed, so the topic gets a mix of
the output of both pipelines. The connector reports this in its errors, but
it does not stop.

A transaction error whose recovery action is unknown is reported as a fatal
connector error. The connector then stops the pipeline's output thread and
holds it until the pipeline is stopped. Fix the problem and restart the
pipeline. On restart the connector reads the last committed position from the
topic and skips the transactions that were already committed.

#### Deleted records and recovery

On restart, the connector finds the last committed transaction in the last
message of each partition. If retention, or a deletion of records, removed
every committed message from the topic, that information is gone. This can
happen when the pipeline stays stopped for longer than the topic's
`retention.ms`.

If the pipeline then replays transactions from its fault tolerance journal,
the connector cannot tell whether it wrote them before the restart. It stops
with a fatal connector error and writes nothing. To write the replayed
transactions anyway, set `"ignore_unknown_last_transaction": true` in
`fault_tolerance` and restart the pipeline. Consumers can then receive some
of these transactions twice. After a clean stop the pipeline replays nothing,
so deleted records do not cause the error.

To prevent the problem, set the topic's retention to longer than the longest
time that the pipeline can be stopped.

Do not delete records from only some partitions of the output topic: the
connector can then miss the last transaction and write some transactions
twice, without an error.

Commit and abort calls wait at most 10 seconds at a time. Shutdown is checked
between calls, during retry backoff, and before each record sent during replay.
The replay spool is retained until commit or connector teardown.

### Output metrics

The pipeline's `/metrics` endpoint exports the following metrics per output
endpoint, for both sinks. Queue gauges and broker request counters refresh every
`statistics.interval.ms`, which defaults to 10 seconds. With that option set to
`0`, those statistics are disabled and the corresponding metrics stay at their
initial zero values. Delivery counters and health checks remain active. The
full-queue wait counter updates during retries and when a wait ends, including
cancellation; its refresh delay is at most the retry polling interval (5 seconds).

| Metric | Type | Meaning |
|---|---|---|
| `kafka_output_queue_messages` | gauge | Messages in the producer queue. |
| `kafka_output_queue_bytes` | gauge | Bytes in the producer queue. |
| `kafka_output_queue_max_messages` | gauge | Configured message limit; zero means no message-count limit. |
| `kafka_output_queue_max_bytes` | gauge | Configured byte limit. |
| `kafka_output_produce_retries_total` | counter | Broker request retries, including metadata requests as well as produce requests. |
| `kafka_output_request_timeouts_total` | counter | Broker requests that timed out. |
| `kafka_output_delivered_messages_total` | counter | Successful delivery reports from librdkafka, according to the configured acknowledgement policy. |
| `kafka_output_delivery_errors_total` | counter | Failed asynchronous deliveries. |
| `kafka_output_queue_full_wait_seconds_total` | counter | Time spent waiting for producer queue space. |

The exactly-once sink exports the same metrics, plus:

| Metric | Type | Meaning |
|---|---|---|
| `kafka_output_transaction_aborts_total` | counter | Transactions aborted and sent again after a delivery failure. |
| `kafka_output_commit_retries_total` | counter | Commits repeated after a retriable error or a timeout. |
| `kafka_output_replay_spool_bytes` | gauge | Bytes of the open transaction kept for replay, in memory and on disk. |

## Distributed connectors

In a multihost pipeline, the connector normally runs on one host, which writes
all of its output.  To spread the work of writing across the hosts, set the
generic [`distributed`](/connectors#distributed) attribute to `true`.  Then
the connector runs on every host, and each host writes the part of the output
on its own workers.

A distributed Kafka output connector must read an
[index](/connectors/unique_keys) of its view.  The pipeline divides the
output among the hosts by the index key, so all of the updates to one key
come from one host, in order.  Without an index, two hosts could write
updates to one key in the wrong order.

```json
{
  "transport": {
    "name": "kafka_output",
    "config": {
      "bootstrap.servers": "localhost:9092",
      "topic": "big_view"
    }
  },
  "format": {
    "name": "json",
    "config": {
      "update_format": "debezium"
    }
  },
  "index": "big_view_idx",
  "distributed": true
}
```

A distributed Kafka output connector has these limits:

- It must have an `index`, and it must not have a `postprocessor`, which
  could change the message key.  Otherwise, `distributed` has no effect, and
  the connector runs on one host.
- Each host has its own producer.  Messages from different hosts go into a
  partition in no specific order.  Only the order of the updates to one key
  is kept.
- If the format writes no message key, such as Avro with `key_mode` set to
  `none`, Kafka spreads the messages over the partitions, so it does not
  keep the order of the updates to one key.  This is also true for a
  connector that is not distributed.
- To keep the order of the messages from one host after the producer
  retries a send, set `enable.idempotence` to `true`.  This also applies to a
  connector that is not distributed.
- Multihost pipelines do not support exactly-once fault tolerance, so a
  distributed connector does not use Kafka transactions.
- It needs a coordinator and pipeline hosts from the same Feldera release or
  later.  If the coordinator or any host is older, the connector runs on one
  host.
- In a single-host pipeline, `distributed` has no effect.

## Example usage

We will create a Kafka output connector named `total-sales`.
Kafka broker is located at `example.com:9092` and the topic is `total-sales`.

```sql
CREATE VIEW v
WITH (
   'connectors' = '[
    {
      "transport": {
          "name": "kafka_output",
          "config": {
              "bootstrap.servers": "example.com:9092",
              "topic": "total-sales"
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
)
AS ...
```

### Authentication & Encryption

#### SSL with PEM keys

```json
"config": {
    "bootstrap.servers": "example.com:9092",
    "auto.offset.reset": "earliest",
    "topic": "book-fair-sales",
    "security.protocol": "SSL",
    "ssl.ca.pem": "-----BEGIN CERTIFICATE-----TOPSECRET0\n-----END CERTIFICATE-----\n",
    "ssl.key.pem": "-----BEGIN CERTIFICATE-----TOPSECRET1\n-----END CERTIFICATE-----\n",
    "ssl.certificate.pem": "-----BEGIN CERTIFICATE-----TOPSECRET2\n-----END CERTIFICATE-----\n",
}
```

PEM-encoded certificates can be passed directly in the configuration using
`ssl.*.pem` keys.

#### Multiple certificates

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

### Connecting to AWS MSK with IAM SASL

Example of writing data to AWS MSK with IAM SASL.

:::important
- AWS credentials must either be set as Environment Variables or present in `~/.aws/credentials`.
- Ensure that the defined output topic either exists in AWS MSK or, automatic topic creation is enabled.
- `sasl.mechanism` must be set to `OAUTHBEARER`.
- `security.protocol` must be set to `SASL_SSL`.
- When the `sasl.mechanism` is `OAUTHBEARER`, the AWS region for MSK must either be set via the environment
  variable `AWS_REGION` or the `region` field in connector definition as in the example below.

Other protocols and mechanisms aren't supported.
:::

```sql

CREATE VIEW output
WITH (
   'connectors' = '[
    {
      "transport": {
          "name": "kafka_output",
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
) AS SELECT * FROM input;
```

Example of writing data to GCP Managed Service for Apache Kafka with OAUTHBEARER.

:::important
- Ensure that the defined output topic either exists in GCP Managed Service for Apache Kafka or automatic
  topic creation is enabled.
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

CREATE VIEW output
WITH (
   'connectors' = '[
    {
      "transport": {
          "name": "kafka_output",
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
) AS SELECT * FROM input;
```

## Additional resources

For more information, see:

* [Kafka input connector](/connectors/sources/kafka#how-to-write-connector-config)
  for examples on how to write the configuration to connect to Kafka brokers (e.g., how to
  specify authentication and encryption).

* [Tutorial section](/tutorials/basics/part3#step-2-configure-kafkaredpanda-connectors) which involves
  creating a Kafka output connector.

* Data formats such as [JSON](/formats/json) and
  [CSV](/formats/csv)

* Overview of Kafka configuration options:
  [librdkafka options](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md)
