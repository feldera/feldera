# DynamoDB output connector

<p className="preview-note">The DynamoDB connector is in <a href="/feature-maturity">preview</a>.</p>

Feldera allows you to output data from a SQL view to an Amazon DynamoDB table.

:::important
Only SQL views with [Uniqueness Constraints](/connectors/unique_keys) can output
data to a DynamoDB table.

The columns of the Feldera index must match the primary key of the DynamoDB
table. If the table uses a composite primary key (partition key + sort key),
the index must include both columns.
:::

## DynamoDB output configuration

| Property                         | Type    | Default   | Description                                                                                                                                                                                                                                                                                                                                                                                             |
| -------------------------------- | ------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `table`\*                        | string  |           | Name of the DynamoDB table to write to. Must be between 3 and 255 characters and contain only letters, numbers, hyphens, underscores, and dots.                                                                                                                                                                                                                                                         |
| `region`\*                       | string  |           | AWS region where the DynamoDB table resides, e.g., `"us-east-1"`.                                                                                                                                                                                                                                                                                                                                       |
| `endpoint_url`                   | string  |           | Optional endpoint URL override, for example when using a local DynamoDB-compatible service such as [DynamoDB Local](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.html).                                                                                                                                                                                               |
| `aws_access_key_id`              | string  |           | AWS access key ID for static credentials. Must be specified together with `aws_secret_access_key`. If both are omitted, the connector uses the default AWS credential provider chain (environment variables, `~/.aws/credentials`, IAM roles for Amazon EKS, and so forth).                                                                                                                             |
| `aws_secret_access_key`          | string  |           | AWS secret access key for static credentials. Must be specified together with `aws_access_key_id`.                                                                                                                                                                                                                                                                                                      |
| `write_mode`                     | string  | `batch`   | [Write mode](#write-modes) to use when flushing records (`"batch"` or `"transactional"`).                                                                                                                                                                                                                                                                                                               |
| `batch_size`                     | integer |           | Maximum number of write requests per DynamoDB API call. Defaults to `25` for `batch` mode and `100` for `transactional` mode, which are the respective DynamoDB limits.                                                                                                                                                                                                                                 |
| `max_buffer_size`                | string  | `"1Mi"`   | Maximum size of the data buffered by each worker thread before flushing to DynamoDB, such as `"1Mi"`. `max_buffer_size_bytes`, a number of bytes, is a deprecated alias.                                                                                                                                                                                                                                                                                 |
| `max_concurrent_requests`        | integer | `64`      | Maximum number of DynamoDB write requests in flight per worker thread at any one time. The connector blocks the encoding thread when this limit is reached, applying backpressure to the pipeline.                                                                                                                                                                                                      |
| `threads`                        | integer | `1`       | Number of parallel worker threads used to encode and write disjoint key ranges. Each thread makes its own DynamoDB API calls. Increasing this value can improve throughput for large batches.                                                                                                                                                                                                           |
| `max_retries`                    | integer | `10`      | Maximum number of retries of a write chunk after its first request. One budget covers items returned as unprocessed in `batch` mode, `TransactWriteItems` calls cancelled by transient contention in `transactional` mode, and requests that fail with a retryable error such as throttling. The AWS SDK makes its own few attempts first; only the retries this connector starts count. `0` permits no retry. Set to `null` to retry indefinitely. See [Retries and health](#retries-and-health). |
| `put_condition_expression`       | string  |           | Optional [condition expression](#conditional-writes) evaluated before every put. Available only in `transactional` mode.                                                                                                                                                                                                                                                                               |
| `delete_condition_expression`    | string  |           | Optional [condition expression](#conditional-writes) evaluated before every delete. Available only in `transactional` mode.                                                                                                                                                                                                                                                                            |

[*]: Required fields

## Write modes

The DynamoDB connector supports two write modes:

### Batch mode (default)

In batch mode (`"write_mode": "batch"`), the connector uses the
[`BatchWriteItem`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html)
API. This mode:

- Provides high throughput by writing up to 25 items per API call
- Does not make writes atomic across items in the same batch

### Transactional mode

In transactional mode (`"write_mode": "transactional"`), the connector uses the
[`TransactWriteItems`](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html)
API. This mode:

- Guarantees atomicity for each transaction chunk of up to 100 items
- Is substantially slower than batch mode due to the overhead of ACID transactions

## Retries and health

A write chunk that does not land is sent again after an exponential backoff
with random jitter, up to a ceiling of about 13 seconds, until it lands or the
`max_retries` budget runs out. The budget counts every retry of the chunk,
whatever the cause:

| Cause                                                                   | Mode            | Retried                                   |
| ----------------------------------------------------------------------- | --------------- | ----------------------------------------- |
| Items returned as unprocessed in a successful response                  | `batch`         | Those items only                          |
| Transient contention on an item (`TransactionConflict`, throttling)     | `transactional` | The items that did not fail their condition |
| A request that fails with a retryable error: throttling, a timeout, a network failure, a server error, a temporary failure to obtain credentials, stale credentials, or an item collection over its size limit | both | The remaining items of the chunk |

The AWS SDK makes its own few attempts before an error reaches the connector.
Only the retries the connector starts after that count against the budget.

A request that fails with an error a retry cannot fix, such as a validation
error, a missing table, denied access, or an invalid credential configuration,
discards the chunk at once, whatever the budget. The other chunks of the same
step are still sent. In `transactional` mode, a cancellation caused by a
`ValidationError` on an item discards the whole transaction, while items that
fail their condition expression are dropped and the rest is resubmitted without
a retry. A cancellation for any other reason, or without usable per-item
reasons, is retried.

With the default budget of `10`, the connector gives up after about a minute
of continuous failure and discards the remaining records of the chunk. They
are counted in the `dynamodb_output_failed_items_total` metric and the error
is reported on the connector. To keep records through a longer outage, set
`max_retries` to `null`: the connector then retries until DynamoDB recovers
or the pipeline stops, and the pipeline waits behind it. A healthy status
after a later success does not restore records that an earlier chunk
discarded.

The connector reports its health in the pipeline's connector statistics:

| State                                        | Health                                  |
| -------------------------------------------- | --------------------------------------- |
| A chunk has retried for less than 10 seconds | Unchanged: a retry under load is no outage |
| A chunk has retried for 10 seconds or more   | Unhealthy, with the cause of the retry  |
| A chunk gave up                              | Healthy, if no other chunk retries. The lost records are a connector error. |
| No chunk retries and a chunk landed          | Healthy                                 |

A pipeline stop ends every retry loop without a health report. The records
of a chunk in flight at the stop are lost, since the connector is not fault
tolerant; the stop is reported as a connector error and the records are not
counted as failed.

Error and health descriptions retain DynamoDB's error code, message, request
ID, and throttling or per-item cancellation reasons. They omit raw HTTP
responses and item data returned with cancellation reasons.

In `transactional` mode, the connector gives each `TransactWriteItems` request
a new, random client request token. DynamoDB refuses a request with
`IdempotentParameterMismatchException` if a different transaction in the same
account and region used its token in the last 10 minutes. The connector then
sends the request again with a new token, as one retry of the `max_retries`
budget, and the description of that retry includes the refused token.

Metrics prefixed `dynamodb_output_` show the retries: `retries_total` counts
each retry as it starts, `retrying_chunks` is the number of chunks in a retry
loop right now, `throttled_items_total` counts items returned as unprocessed,
`transact_write_failures_total` counts failed `TransactWriteItems` calls,
`failed_items_total` counts the records the connector discarded, which
excludes the records in flight at a stop, and `workers_waiting_for_slot` is the
number of worker threads that wait for a write slot right now. The
`semaphore_wait_microseconds` histogram records a wait only when it ends, so
a worker that waits behind a chunk in a long retry loop shows only in
`workers_waiting_for_slot`.

## Conditional writes

Transactional mode can ask DynamoDB to check a condition before changing an
item. Set `put_condition_expression` for inserts and upserts, or
`delete_condition_expression` for deletes. The condition is evaluated against
the item currently stored under the same key. When it is false, the connector
skips that change and continues writing the other records in the transaction.

Conditions can prevent unwanted overwrites, limit deletes to items in an
expected state, or make replayed input harmless. For example:

- `attribute_not_exists(id)` writes only when the key is not already present.
- `attribute_exists(id)` writes or deletes only when the item already exists.
- `attribute_exists(id) AND attribute_not_exists(archived_at)` combines checks
  when more than one property matters.

:::warning

`put_condition_expression` gates every put, and the connector cannot
distinguish a replayed insert from a legitimate update: both are puts. A guard
such as `attribute_not_exists(id)` therefore suppresses updates to existing
keys as well as replayed duplicates. Use it only when the view is
insert-only, or when dropping updates is intended.

:::

```json
{
  "write_mode": "transactional",
  "put_condition_expression": "attribute_not_exists(id)",
  "delete_condition_expression": "attribute_exists(id)"
}
```

The connector currently accepts only the condition expression itself. It does
not accept DynamoDB `ExpressionAttributeNames` or `ExpressionAttributeValues`,
so aliases such as `#status` and value placeholders such as `:expected` cannot
be resolved. Attribute names used directly in an expression must not be
[DynamoDB reserved words](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ReservedWords.html).

## Item-size limit

DynamoDB rejects any item larger than its 400 KB
[item-size limit](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html#limits-items).
Because such an item can never be written, the connector drops it while encoding
rather than sending it. This keeps an oversized record from failing the write
chunk or transaction it would otherwise share, so the remaining records in the
same batch are still written. Dropped records are reported through the
`dynamodb_output_oversized_items_dropped_total` metric.

## Performance

:::note

The connector waits for every write request of a DBSP step to complete before it
starts the next step. This serialization can limit write throughput, especially
for pipelines that produce many small steps. To reduce its impact, enable the
[output buffer](/connectors#configuring-the-output-buffer) so the pipeline
accumulates more changes into each step before writing them to DynamoDB.

:::

The following samples were measured using a Feldera pipeline writing
well-distributed records smaller than 1 KiB to a DynamoDB table provisioned with
40k WCU.

| `threads` | `max_concurrent_requests` | WCU/s   |
| --------- | ------------------------- | ------- |
| 1         | 64                        | ~7.7k   |
| 1         | 128                       | ~27.2k  |

Suggestions:

- Increase `max_concurrent_requests` when DynamoDB still has unused capacity.
- If increasing `threads` or `max_concurrent_requests` does not improve
  throughput, check whether the pipeline is stalling because output buffers are
  full. In that case, increase the output connector's `max_queued_records` so
  the pipeline can queue more completed records while DynamoDB writes are still
  in flight.

## AWS credentials

If `aws_access_key_id` and `aws_secret_access_key` are both specified, the
connector uses those static credentials. Otherwise it falls back to the default
AWS credential provider chain, which checks (in order):

1. The `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` environment variables
2. The `~/.aws/credentials` file
3. IAM Roles for Service Accounts (IRSA) when running in Amazon EKS

## Data type mapping

:::info
The following table lists supported DynamoDB attribute types.
Please [let us know](https://github.com/feldera/feldera/issues) if you need support for a specific type.
:::

| Feldera Type      | DynamoDB Attribute Type               | Comments                                          |
| ----------------- | ------------------------------------- | ------------------------------------------------- |
| BOOL              | Boolean (`BOOL`)                      |                                                   |
| TINYINT           | Number (`N`)                          | Encoded as a numeric string.                      |
| SMALLINT          | Number (`N`)                          | Encoded as a numeric string.                      |
| INT               | Number (`N`)                          | Encoded as a numeric string.                      |
| BIGINT            | Number (`N`)                          | Encoded as a numeric string.                      |
| DECIMAL           | Number (`N`)                          | Encoded as a numeric string.                      |
| REAL              | Number (`N`)                          | Encoded as a numeric string.                      |
| DOUBLE            | Number (`N`)                          | Encoded as a numeric string.                      |
| VARCHAR           | String (`S`)                          |                                                   |
| TIME              | String (`S`)                          |                                                   |
| DATE              | String (`S`)                          |                                                   |
| TIMESTAMP         | String (`S`)                          |                                                   |
| UUID              | String (`S`)                          |                                                   |
| VARIANT           | `S`, `N`, `BOOL`, `NULL`, `M`, or `L` | Attribute type follows the underlying JSON value. |
| VARBINARY         | Binary (`B`)                          |                                                   |
| ARRAY             | List (`L`)                            |                                                   |
| User Defined Type | Map (`M`)                             |                                                   |
| MAP               | Map (`M`)                             |                                                   |
| NULL values       | Null (`NULL`)                         |                                                   |

## Example

First, create a DynamoDB table with a composite key. The partition key must
correspond to one of the index columns and the sort key to another.

```sh
aws dynamodb create-table \
  --table-name feldera_out \
  --attribute-definitions \
      AttributeName=id,AttributeType=N \
      AttributeName=sort,AttributeType=S \
  --key-schema \
      AttributeName=id,KeyType=HASH \
      AttributeName=sort,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST \
  --region us-east-1
```

Now output data to this table from a Feldera view.

```sql
-- Feldera SQL

-- Create a table and fill it with 5 randomly generated records.
CREATE TABLE t0 (id INT NOT NULL, sort VARCHAR NOT NULL, s VARCHAR) WITH (
  'connectors' = '[{
    "transport": {
      "name": "datagen",
      "config": {
        "plan": [{ "rate": 1, "limit": 5 }]
      }
    }
  }]'
);

-- Create a view and attach a DynamoDB output connector to it.
CREATE MATERIALIZED VIEW v1 WITH (
    'connectors' = '[{
        "index": "v1_idx",
        "transport": {
            "name": "dynamodb_output",
            "config": {
                "table": "feldera_out",
                "region": "us-east-1"
            }
        }
    }]'
) AS SELECT * FROM t0;

-- Index v1 using (id, sort) as a composite key.
-- Both columns must correspond to the DynamoDB table's key schema.
CREATE INDEX v1_idx ON v1(id, sort);
```

:::important
Column names in the Feldera SQL index and in the DynamoDB table key schema must
match exactly.
:::
