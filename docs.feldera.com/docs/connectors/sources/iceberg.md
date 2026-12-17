# Apache Iceberg input connector

:::note
This page describes configuration options specific to the Apache Iceberg connector.
See [top-level connector documentation](/connectors/) for general information
about configuring input and output connectors.
:::

<p className="preview-note">Iceberg input is in <a href="/feature-maturity">preview</a>.</p>

The Iceberg input connector enables data ingestion from an Apache Iceberg table into
a Feldera pipeline. Currently, the connector supports batch reads, allowing users to
load a static snapshot of the table. However, it does not yet support ingesting
incremental changes. Incremental ingestion capabilities are planned for future releases.

The connector is compatible with REST, AWS Glue, and Amazon S3 Tables catalogs and also
supports direct table reads without a catalog, provided the location of the metadata file.
Supported storage systems include S3, GCS, and local file systems.

The Iceberg input connector supports [fault tolerance](/pipelines/fault-tolerance) at the
[at-least-once](/pipelines/fault-tolerance#fault-tolerance-guarantees) level: see
[Fault tolerance](#fault-tolerance) below.


## Configuration

| Property                    | Type   | Description   |
|-----------------------------|--------|---------------|
| `mode`*                     | enum   | <p>Table read mode. Supported values:</p><ul><li>`snapshot` - read a snapshot of the table and stop.</li><li>`follow` - skip the initial snapshot and only ingest subsequent changes to the table (new and deleted rows) by following its transaction log.</li><li>`snapshot_and_follow` - read a snapshot of the table, then switch to `follow` mode.</li></ul><p>`follow` and `snapshot_and_follow` require an Iceberg catalog (set `catalog_type`); they cannot be used with `metadata_location`, which points at a fixed snapshot. See [Follow mode](#follow-mode) below.</p>|
| `transaction_mode`          | enum   | Determines how the connector breaks up its input into transactions. Supported values are `none` (default), `snapshot`, `catchup`, and `always`. See [below](#transactions) for details. |
| `timestamp_column`          | string | Table column that serves as an event timestamp. When this option is specified, table rows are ingested in the timestamp order, respecting the [`LATENESS`](/sql/streaming#lateness-expressions) property of the column: each ingested row has a timestamp no more than `LATENESS` time units earlier than the most recent timestamp of any previously ingested row. See details [below](#ingesting-time-series-data-from-iceberg). |
| `snapshot_filter`           | string | <p>Optional row filter.  When specified, only rows that satisfy the filter condition are included in the snapshot.  The condition must be a valid SQL Boolean expression that can be used in the `where` clause of the `select * from snapshot where ..` query.</p><p> This option can be used to specify the range of event times to include in the snapshot, e.g.: `ts BETWEEN TIMESTAMP '2005-01-01 00:00:00' AND TIMESTAMP '2010-12-31 23:59:59'`.</p>
| `snapshot_chunk_size`       | string | <p>Minimum size of a group of data files, such as `"1Gi"`. Default: `"10Gi"`.</p><p>The connector reads the initial snapshot in groups and adds a resume point after each group. After a restart, it continues after the last group that it read. This applies only on one host without `timestamp_column`. If `transaction_mode` is not `none`, the pipeline must also resume open transactions. A group has at least as many data files as `io_workers` (default: `workers`). A size larger than the snapshot, such as `"1Pi"`, reads it in one group without resume points.</p>|
| `snapshot_id`               | integer| <p>Optional table snapshot id.  When this option is set, the connector reads the specified snapshot of the table.</p><p>Note: at most one of `version` and `datetime` options can be specified.  When neither of the two options is specified, the latest snapshot of the table is used.</p>
| `datetime`                  | string | <p>Optional timestamp for the snapshot in the ISO-8601/RFC-3339 format, e.g., "2024-12-09T16:09:53+00:00". When this option is set, the connector reads the version of the table as of the specified point in time (based on the server time recorded in the transaction log, not the event time encoded in the data). </p><p> Note: at most one of `version` and `datetime` options can be specified.  When neither of the two options is specified, the latest committed version of the table is used.</p>|
| `end_snapshot_id`           | integer| <p>Optional final snapshot id. Valid only in `follow` and `snapshot_and_follow` modes. When set, the connector stops after fully ingesting the snapshot with this id, then signals end-of-input.</p><p>Iceberg snapshot ids are not ordered, so this bound is an exact match: the id must name a snapshot committed after the starting snapshot and already present in the table's current history. The connector rejects any other value at startup (including a not-yet-committed id) rather than follow forever.</p>|
| `metadata_location`         | string | Location of the table metadata JSON file. This property is used to access an Iceberg table directly, without a catalog. It is mutually exclusive with the `catalog_type` property.|
| `table_name`                | string | Specifies the Iceberg table name within the catalog in the `namespace.table` format. This option is applicable when an Iceberg catalog is configured using the `catalog_type` property.|
| `catalog_type`              | enum   | Type of the Iceberg catalog used to access the table. Supported options include `rest`, `glue`, and `s3tables`. This property is mutually exclusive with `metadata_location`.|
| `num_parsers`               | integer| The number of record batches the connector parses at the same time. Parsing runs on a pool with one thread per CPU core that all connectors share, so a larger value only helps while the pool has idle threads. Each batch in flight holds memory. All connectors together keep at most two batches per CPU core in flight. Default: the number of CPU cores available to the pipeline, at most 16. When set, this is also the number of files the connector reads at the same time, which is 4 otherwise.|
| `max_retries`               | integer| <p>Maximum number of retries for a failed read, for example when an object store read times out or is throttled. The connector retries with exponential backoff, in addition to the retries of the object store client.</p><p>Defaults to unlimited retries. Set to `0` to disable retries.</p><p>A read that a retry cannot fix, such as a read of a missing file in follow mode, fails at once.</p><p>In snapshot mode, and in the snapshot phase of `snapshot_and_follow` mode, a retry can ingest some rows again. When the connector follows the table, a retry does not ingest a row twice.</p>|

[*]: Required fields

### Rest catalog configuration

The following properties are used when `catalog_type` is set to `rest` to configure access to an Iceberg REST catalog.

| Property                    | Type                | Description   |
|-----------------------------|---------------------|---------------|
| `rest.uri`*                 | string              | URI identifying the REST catalog server|
| `rest.warehouse`            | string              | The default location for managed tables created by the catalog.|
| `rest.oauth2-server-uri`    | string              | Authentication URL to use for client credentials authentication (default: `uri` + `v1/oauth/tokens`)|
| `rest.credential`           | string              | Credential to use for OAuth2 credential flow when initializing the catalog. A key and secret pair separated by ":" (key is optional).|
| `rest.token`                | string              | Bearer token value to use for `Authorization` header.|
| `rest.scope`                | string              | Desired scope of the requested security token (default: catalog).|
| `rest.prefix`               | string              | Customize table storage paths. When combined with the `warehouse` property, the prefix determines how table data is organized within the storage.|
| `rest.audience`             | string              | Logical name of target resource or service.|
| `rest.resource`             | string              | URI for the target resource or service.|
| `rest.headers`              | [(string, string)]  | Additional HTTP request headers added to each catalog REST API call.|

[*]: These fields are required when the `catalog_type` property is set to `rest`.

### Glue catalog configuration

The following properties are used when `catalog_type` is set to `glue` to configure access to the AWS Glue catalog.

| Property                    | Type   | Description   |
|-----------------------------|--------|---------------|
| `glue.warehouse`*           | string | Location for table metadata. Example: `s3://my-data-warehouse/tables/`|
| `glue.endpoint`             | string | Configure an alternative endpoint of the Glue service for Glue catalog to access. Example: `https://glue.us-east-1.amazonaws.com`|
| `glue.access-key-id`        | string | Access key id used to access the Glue catalog.|
| `glue.secret-access-key`    | string | Secret access key used to access the Glue catalog.|
| `glue.profile-name`         | string | Profile used to access the Glue catalog.|
| `glue.region`               | string | Region of the Glue catalog.|
| `glue.session-token`        | string | Static session token used to access the Glue catalog.|
| `glue.id`                   | string | The 12-digit ID of the Glue catalog.|

[*]: These fields are required when the `catalog_type` property is set to `glue`.

### S3 Tables catalog configuration

The following properties are used when `catalog_type` is set to `s3tables` to configure
access to an [Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-buckets.html)
table bucket.

| Property                        | Type   | Description   |
|---------------------------------|--------|---------------|
| `s3tables.table-bucket-arn`*    | string | ARN of the S3 table bucket that contains the table. Note that this is the ARN of the table _bucket_, not of an individual table, e.g., `arn:aws:s3tables:us-east-2:123456789012:bucket/my-bucket`.|
| `s3tables.endpoint`             | string | Custom endpoint URL for the S3 Tables service. Primarily used to target a local or mock S3 Tables implementation for testing.|
| `s3tables.access-key-id`        | string | Access key id used to access the S3 Tables catalog.|
| `s3tables.secret-access-key`    | string | Secret access key used to access the S3 Tables catalog.|
| `s3tables.session-token`        | string | Static session token used to access the S3 Tables catalog. Required when using temporary credentials.|
| `s3tables.profile-name`         | string | Profile used to access the S3 Tables catalog.|
| `s3tables.region`               | string | Region of the S3 Tables catalog.|

[*]: These fields are required when the `catalog_type` property is set to `s3tables`.

### FileIO configuration

Iceberg works with the concept of a FileIO which is a pluggable module for reading, writing, and deleting files.
Feldera currently supports S3, GCS, and file system-based FileIO implementations. The Iceberg connector detects
the correct type of FileIO from the prefix of the Iceberg table location:

* `s3://`, `s3a://` - S3.
* `gs://` - Google Cloud Storage.
* `file://` or no prefix - local file system.

S3 and GCP FileIO implementations require additional configuration options documented below.

#### S3 FileIO configuration

| Property                    | Type   | Description   |
|-----------------------------|--------|---------------|
| `glue.warehouse`*           | string | Location for table metadata. Example: `s3://my-data-warehouse/tables/`|
| `s3.access-key-id`          | string | S3 access key id.|
| `s3.secret-access-key`      | string | S3 secret access key.|
| `s3.endpoint`               | string | Configure an alternative endpoint of the S3 service for the FileIO to access. This could be used to use S3 FileIO with any S3-compatible object storage service that has a different endpoint, or access a private S3 endpoint in a virtual private cloud.|
| `s3.path-style-access`     | string | Set to `"true"` to address the bucket in the URL path (`http://host/bucket/key`) instead of the host name (`http://bucket.host/key`). S3-compatible services such as MinIO usually need it.|
| `s3.region`                 | string | S3 region.|
| `s3.session-token`          | string | S3 session token. This is required when using temporary credentials.|
| `s3.allow-anonymous`        | string | Set to `"true"` to skip signing requests (e.g., for public buckets).|
| `s3.disable-ec2-metadata`   | string | Set to `"true"` to skip loading the credential from EC2 metadata (typically used in conjunction with `s3.allow-anonymous`).|

#### GCS FileIO configuration

| Property                    | Type   | Description   |
|-----------------------------|--------|---------------|
| `gcs.project-id`            | string | Google Cloud Project ID.|
| `gcs.service.host`          | string | Google Cloud Storage endpoint. The old name `gcs.service.path` is still accepted.|
| `gcs.no-auth`               | string | Set to `"true"` to allow unauthenticated requests.|
| `gcs.credentials-json`      | string | Google Cloud Storage credentials JSON string, base64 encoded.|
| `gcs.oauth2.token`          | string | String representation of the access token used for temporary access.|

The S3 and GCS FileIO also accept `opendal.io-timeout-ms`: the time limit, in milliseconds, for one read
call before it is retried. The connector sets it to `60000` (60 s) unless you set it.

## Data type mapping

The following table lists supported Iceberg data types and corresponding Feldera types.

| Iceberg type                | Feldera SQL type | Comment       |
|-----------------------------|------------------|---------------|
| `boolean`                   | `BOOLEAN`        |               |
| `int`                       | `INT`            |               |
| `long`                      | `BIGINT`         |               |
| `float`                     | `REAL`           |               |
| `double`                    | `DOUBLE`         |               |
| `decimal(P,S)`              | `DECIMAL(P, S)`  | The largest supported precision `P` is 38.|
| `date`                      | `DATE`           |               |
| `time`                      | `TIME`           |               |
| `timestamp`                 | `TIMESTAMP`      | Timestamp values are truncated to the microsecond.|
| `timestamp_ns`              | `TIMESTAMP`      | Timestamp values are truncated to the microsecond.|
| `timestamptz`               | `TIMESTAMP WITH TIME ZONE` | Timestamp values are truncated to the microsecond.|
| `timestamptz_ns`            | `TIMESTAMP WITH TIME ZONE` | Timestamp values are truncated to the microsecond.|
| `string`                    | `STRING`, `UUID` | A `UUID` column decodes each string as a UUID, for example `123e4567-e89b-12d3-a456-426655440000`.|
| `fixed(L)`                  | `BINARY(L)`      |               |
| `binary`                    | `VARBINARY`      |               |
| `uuid`                      | `UUID`           |               |
| `struct`                    | `ROW(...)`       | Read as a whole column; nested fields map by name.|
| `list`                      | `<element> ARRAY`| |
| `map`                       | `MAP<<key>, <value>>` | |
| `variant`                   | `VARIANT`        | Shredded and unshredded values are read.|

All other Iceberg data types are supported, including the nested types (`struct`, `list`,
and `map`), which the connector reads as whole columns.

## Column selection

The connector reads only the columns that appear in the Feldera SQL table
declaration. Other columns of the Iceberg table are never read. In addition,
when the table declaration sets the [`skip_unused_columns` property](/sql/grammar#ignoring-unused-columns), the connector skips declared columns that no view uses, provided they are
nullable or have default values.

## Follow mode

In `follow` and `snapshot_and_follow` modes the connector continuously ingests
changes committed to the table after its starting snapshot. It polls the catalog
for new snapshots and, for each one, ingests added rows as inserts and
removed rows as deletes.

The starting snapshot is chosen the same way as in `snapshot` mode: by
`snapshot_id`, by `datetime`, or, when neither is set, the latest snapshot at the
time the connector starts. In `follow` mode the connector ingests only changes
committed after the starting snapshot; in `snapshot_and_follow` mode it first
reads the starting snapshot in full, then follows.

Requirements and limitations:

* **A catalog is required.** Set `catalog_type`; follow mode cannot be used with
  `metadata_location`, which points at a fixed snapshot and cannot observe new
  commits.
* **Copy-on-write and deletion vectors.** Follow mode reads copy-on-write
  changes and V3 deletion vectors, which merge-on-read `DELETE`, `UPDATE` and
  `MERGE` write. To find the rows that a new deletion vector deletes, it reads
  the whole data file. It skips compactions.
* **No V2 delete files.** Follow mode stops with an error when a snapshot adds
  or removes a V2 position or equality delete file, or deletes rows while the
  table has one. To follow such a table, configure the writer to use
  copy-on-write or deletion vectors, rewrite the table without V2 delete files,
  then start the connector without a checkpoint, in `snapshot_and_follow`
  mode. A rewrite can leave V2 delete files that apply to no row. Spark
  `rewrite_data_files` removes them with the option `remove-dangling-deletes`. Snapshot mode reads all delete files.

## Transactions

The Iceberg connector can be configured to automatically initiate [transactions](/pipelines/transactions)
when ingesting the table. The `transaction_mode` property configures this feature:

* `none` - the connector does not group inputs into transactions. This is the default.
* `snapshot` - ingest the initial snapshot of the table in one or several transactions. Changes
  ingested afterward, in the follow phase, are not grouped into transactions.
* `catchup` - ingest the initial snapshot like `snapshot`. In the follow phase, the connector
  groups all table commits that are already available into a single transaction: while catching up
  on a backlog it ingests many commits per transaction, and once caught up it ingests about one
  commit per transaction. This is the most efficient mode for backfill and steady-state following.
* `always` - ingest the initial snapshot like `snapshot`. In the follow phase, each table commit is
  ingested in its own transaction.

### Ingesting the table snapshot using transactions

When `transaction_mode` is set to `snapshot`, the connector ingests the snapshot of the table
in one or several transactions. The exact behavior depends on the value of the `timestamp_column`
option. If `timestamp_column` is not set, the connector ingests the whole snapshot in one big
transaction.

If `timestamp_column` is set, the connector ingests the snapshot in a series of batches, one for
each timestamp range of width equal to the `LATENESS` attribute of the `timestamp_column`. Each
range is ingested in a separate transaction. The number of transactions therefore depends on the
range of values in the timestamp column and the width of `LATENESS`, not on the physical layout
(partitioning) of the table. See `timestamp_column` documentation
[below](#ingesting-time-series-data-from-iceberg) for more details.

## Fault tolerance

The connector supports [fault tolerance](/pipelines/fault-tolerance) at the
**at-least-once** level. On a pipeline restart it resumes the snapshot read from the last
checkpoint instead of re-ingesting the whole table, which matters for large tables where a
full re-read is expensive. Records are not deduplicated, so a resumed read may re-emit some
of the rows ingested just before the checkpoint.

The connector pins the snapshot it reads at the first read (resolving the latest snapshot to
a concrete snapshot id) and records that id in every checkpoint, so a resumed read sees the
same immutable data even if the table has advanced in the meantime.

How much a restart re-reads depends on `timestamp_column`:

| Configuration | Checkpoint granularity | Re-read on restart |
|---|---|---|
| `timestamp_column` set (ordered read) | one [lateness](#ingesting-time-series-data-from-iceberg) range | at most the range in flight |
| `timestamp_column` unset (unordered read), one host | one group of data files (see `snapshot_chunk_size`) | at most the group in flight |
| `timestamp_column` unset (unordered read), distributed | the whole snapshot | the whole snapshot |

If an unordered read does not use groups (see `snapshot_chunk_size`), a restart reads
the whole snapshot again. Once the snapshot has been fully ingested, a
restart resumes directly into the completed state and reads nothing further, regardless of
`timestamp_column`.  In `snapshot_and_follow` mode, such a restart continues to follow the
table after the last snapshot that the connector ingested, without reading the initial
snapshot again.  If the table had no snapshot when the connector started, a restart follows
the table from its first snapshot.

After a fatal read error, the connector does not report end of input, so the pipeline does
not complete. A checkpoint keeps the unread part of the snapshot, and a restart reads it.

## Distributed connectors

In a multihost pipeline, Feldera assigns each input connector to one
host by default.  That host does all of the work to read the
connector's data.  When one input connector reads most of the
pipeline's data, one host does most of the work.

To spread the work of reading an Iceberg table's snapshot across the
hosts, set the generic [`distributed`](/connectors#distributed)
attribute to `true`.  Then the connector runs on every host, and each
host reads a different subset of the snapshot's data files.  Together,
the hosts read each file exactly once.

```json
{
  "transport": {
    "name": "iceberg_input",
    "config": {
      "mode": "snapshot_and_follow",
      "transaction_mode": "snapshot",
      "catalog_type": "rest",
      "rest.uri": "http://iceberg-rest:8181",
      "table_name": "analytics.events"
    }
  },
  "distributed": true
}
```

A distributed connector works as follows:

- Host 0 picks the snapshot that the connector's configuration selects
  (the current snapshot, or the one that `snapshot_id` or `datetime`
  selects).  The other hosts read the same snapshot, so that all of
  the hosts read one snapshot.
- The hosts divide the snapshot's data files, not its partitions, so an
  unpartitioned table divides as well as a partitioned one.  Each data
  file's delete files go with it.
- In `follow` and `snapshot_and_follow` modes, only one host follows the
  table's new snapshots, because they form a single sequence.  The
  other hosts end their input after their part of the snapshot.
- With `transaction_mode` set to `snapshot`, `catchup`, or `always`,
  the hosts read the snapshot in one transaction, which commits after
  every host has read its part.  If the pipeline resumes from a
  checkpoint taken before the snapshot completed, each host reads its
  part in its own transaction.
- In `snapshot_and_follow` mode, a distributed connector requires a
  [`transaction_mode`](#transactions) other than `none`, so that the
  host that follows the table reads changes only after every host has
  read its part of the snapshot.  Otherwise, it could read changes to
  rows before the other hosts read those rows from the snapshot.  (After
  a resume from a checkpoint taken before the snapshot completed, the
  hosts read their parts in separate transactions, so this can still
  happen.)
- When the pipeline resumes from a checkpoint, each host continues from
  its own checkpointed state.
  As for any multihost pipeline, the pipeline must have the same number
  of hosts as when it took the checkpoint (see [checkpoint
  sync](/pipelines/checkpoint-sync#how-sync-works)).

Limits:

- A distributed connector that feeds a [table with LATENESS] must set
  [`timestamp_column`](#ingesting-time-series-data-from-iceberg).
  Otherwise, a host that reads ahead of the others could make their
  records late, so the pipeline refuses to start.  With
  `timestamp_column`, the hosts read their parts of the snapshot in
  timestamp order together, through the multihost coordinator.  A host
  ingests a range of timestamps only when no host still has an earlier
  range to ingest, so the slowest host sets the pace.  A host that reads
  ahead of the others holds its ranges back, up to the connector's queue
  limits (`max_queued_records`).  Each range is as wide as the
  `LATENESS` of `timestamp_column`, and moving to the next range waits
  for the multihost coordinator, so a `LATENESS` that is short compared
  with the time that the snapshot covers makes reading it slow.  For now,
  such a connector requires `transaction_mode` to be `none`.
- The pipeline and its multihost coordinator must both support
  distributed Iceberg connectors.  Otherwise, the pipeline fails to
  start.

[table with LATENESS]: /sql/streaming/#lateness-expressions

## Ingesting time series data from Iceberg

Feldera is optimized to efficiently process time series data by taking advantage
of the fact that such data often arrives ordered by timestamp, i.e., every event
has the same or larger timestamp than the previous event. In some cases, events
can get reordered and delayed, but this delay is bounded, e.g., it may not
exceed 1 hour. We refer to this bound as **lateness** and specify it by
attaching the [`LATENESS`](/sql/streaming#lateness-expressions) attribute to the
timestamp column of the table declaration.  See our [Time Series Analysis
Guide](/tutorials/time-series) for more details.

When reading from an Iceberg table that contains time series data, the user must
ensure that the initial snapshot of the table is ingested respecting the
`LATENESS` annotation, e.g., if the table contains one year worth of data, and
its lateness is equal to 1 month, then the connector must ingest all data for the
first month before moving to the second month, and so on.  If this requirement
is violated, the pipeline will drop records that arrive more than `LATENESS` out
of order.

This can be achieved using the `timestamp_column` property, which specifies the table column
that serves as an event timestamp. When this property is set, table rows are ingested in the timestamp
order, respecting the `LATENESS` annotation on the column: each ingested row has a
timestamp no more than `LATENESS` time units earlier than the most recent timestamp
of any previously ingested row.  The ingestion is performed by partitioning the table
into timestamp ranges of width `LATENESS` and ingesting ranges one by one in increasing
timestamp order.

Requirements:
* The timestamp column must be of a supported type: integer, `DATE`, or `TIMESTAMP`.
* The timestamp column must be declared with non-zero `LATENESS`.
* `LATENESS` must be a valid constant expression in the [DataFusion
  SQL dialect](https://datafusion.apache.org/). The reason for this is that Feldera
  uses the Apache DataFusion engine to query the Iceberg table.  In practice, most
  valid Feldera SQL expressions are accepted by DataFusion.
* For efficient ingest, the Iceberg table must be optimized for timestamp-based queries
  using partitioning and sorting.

### Example

The following table contains a timestamp column of type `TIMESTAMP` with `LATENESS` equal
to `INTERVAL 1 day`. Assuming that the oldest timestamp in the table is `2023-01-01T00:00:00`,
the connector fetches all records with timestamps from `2023-01-01`, then all records for
`2023-01-02`, `2023-01-03`, etc., until all records in the table have been ingested. With
`transaction_mode` set to `snapshot`, each daily range is ingested in a separate transaction.

```sql
CREATE TABLE iceberg_table(
  id BIGINT,
  name STRING,
  b BOOLEAN,
  ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 DAY,
  dt DATE
) WITH (
  'materialized' = 'true',
  'connectors' = '[{
    "transport": {
      "name": "iceberg_input",
      "config": {
        "mode": "snapshot",
        "transaction_mode": "snapshot",
        "timestamp_column": "ts",
        "metadata_location": "file:///tmp/warehouse/test_table/metadata/00001-26093ae9-b816-40ca-8ca4-05bd445a8a1d.metadata.json"
      }
    }
  }]'
);
```

## Examples

### Read an Iceberg table from S3 through the AWS Glue catalog

Create an Iceberg input connector to read a snapshot of a table stored in an S3 bucket
through the [AWS Glue Catalog](https://docs.aws.amazon.com/glue/). Note that the connector
configuration specifies separate AWS credentials — including the access key ID, secret
access key, and region — for the AWS Glue Catalog and the S3 bucket containing the table
data. These credentials can either be the same, when using a single IAM identity for both
services, or different, when using separate IAM identities.

```sql
CREATE TABLE iceberg_table(
  id BIGINT,
  name STRING,
  b BOOLEAN,
  ts TIMESTAMP,
  dt DATE
) WITH (
    'materialized' = 'true',
    'connectors' = '[{
        "transport": {
            "name": "iceberg_input",
            "config": {
                "mode": "snapshot",
                "glue.warehouse": "s3://feldera-iceberg-test/",
                "catalog_type": "glue",
                "table_name": "iceberg_test.test_table",
                "glue.access-key-id": "<AWS_ACCESS_KEY_ID>",
                "glue.secret-access-key": "<AWS_SECRET_ACCESS_KEY>",
                "glue.region": "us-east-1",
                "s3.access-key-id": "<AWS_ACCESS_KEY_ID>",
                "s3.secret-access-key": "<AWS_SECRET_ACCESS_KEY>",
                "s3.region": "us-east-1"
            }
        }
    }]'
);
```

### Read an Iceberg table from S3 through the S3 Tables catalog

Create an Iceberg input connector to read a snapshot of a table stored in an
[Amazon S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-buckets.html)
table bucket. As with the AWS Glue catalog, the configuration specifies AWS credentials
separately for the S3 Tables catalog API (`s3tables.*`) and for reading the table's data
files from S3 (`s3.*`). These credentials can either be the same, when using a single IAM
identity for both, or different, when using separate IAM identities.

```sql
CREATE TABLE iceberg_table(
  id BIGINT,
  name STRING,
  b BOOLEAN,
  ts TIMESTAMP,
  dt DATE
) WITH (
    'materialized' = 'true',
    'connectors' = '[{
        "transport": {
            "name": "iceberg_input",
            "config": {
                "mode": "snapshot",
                "catalog_type": "s3tables",
                "table_name": "iceberg_test.test_table",
                "s3tables.table-bucket-arn": "arn:aws:s3tables:us-east-2:123456789012:bucket/my-bucket",
                "s3tables.access-key-id": "<AWS_ACCESS_KEY_ID>",
                "s3tables.secret-access-key": "<AWS_SECRET_ACCESS_KEY>",
                "s3tables.region": "us-east-2",
                "s3.access-key-id": "<AWS_ACCESS_KEY_ID>",
                "s3.secret-access-key": "<AWS_SECRET_ACCESS_KEY>",
                "s3.region": "us-east-2"
            }
        }
    }]'
);
```

### Read an Iceberg table from S3 through a REST catalog

Create an Iceberg input connector to read a snapshot of a table stored in an S3 bucket
through a REST catalog running on `http://127.0.0.1:8181`.

```sql
CREATE TABLE iceberg_table(
  id BIGINT,
  name STRING,
  b BOOLEAN,
  ts TIMESTAMP,
  dt DATE
)
WITH (
    'materialized' = 'true',
    'connectors' = '[{
        "transport": {
            "name": "iceberg_input",
            "config": {
                "mode": "snapshot",
                "catalog_type": "rest",
                "table_name": "iceberg_test.test_table",
                "rest.uri": "http://127.0.0.1:8181",
                "rest.warehouse": "s3://feldera-iceberg-test/",
                "s3.access-key-id": "<AWS_ACCESS_KEY_ID>",
                "s3.secret-access-key": "<AWS_SECRET_ACCESS_KEY>",
                "s3.region": "us-east-1"
            }
        }
    }]'
);
```

### Read an Iceberg table from local file system

Read an Iceberg table from the local file system. Use the specified snapshot id.
Only select records with timestamp `2023-01-01 00:00:00` or later.

```sql
CREATE TABLE iceberg_table(
  id BIGINT,
  name STRING,
  b BOOLEAN,
  ts TIMESTAMP,
  dt DATE
) WITH (
    'materialized' = 'true',
    'connectors' = '[{
        "transport": {
            "name": "iceberg_input",
            "config": {
                "mode": "snapshot",
                "metadata_location": "file:///tmp/warehouse/test_table/metadata/00001-26093ae9-b816-40ca-8ca4-05bd445a8a1d.metadata.json",
                "snapshot_id": 3325185130458326470,
                "snapshot_filter": "ts >= ''2023-01-01 00:00:00''",
            }
        }
    }]'
);
```
