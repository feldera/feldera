import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Efficient Bulk Data Processing using Transactions

Transactions enable Feldera pipelines to ingest and process large volumes of data atomically—in
one logical unit of work rather than piece-by-piece.  Transactions are used to achieve:

* **Efficient backfill**: ingest and process large historical datasets.

* **Atomicity**: process multiple inputs atomically without emitting intermediate results.

## Overview

By default, Feldera pipelines run in **continuous mode**: they ingest a chunk of
data from input connectors, process it to completion and produce updates to all
views before processing the next chunk.  This mode is optimal for low-latency
incremental view maintenance; but less suited for bulk data ingest.

A common scenario is when a pipeline must ingest a large volume of historical data
accumulated over years before processing new real-time inputs. This is known as
the **backfill** problem. While backfill can be performed in continuous mode,
this is likely to lead to two issues:

* **Performance:** computing all intermediate updates can be more expensive than
  computing the cumulative update. The exact performance difference depends on
  your SQL queries and can be very significant in some cases.

* **Atomicity:** in continuous mode the pipeline produces a stream of intermediate
  updates, which often cancel each other out.  Consider for instance a `COUNT(*)`
  query whose output changes any time new records are ingested.  These updates
  expose intermediate computation results to downstream systems while placing
  excessive load on the data sinks.

**Transactions** solve these challenges by allowing input updates to be grouped into
a single batch and processed atomically. In transactional mode,
Feldera still executes SQL queries incrementally and produces a delta of changes
to output views. The key difference is in who controls the batch size: instead of the
engine automatically deciding chunk boundaries, the user explicitly defines the scope
of each transaction.

The following table summarizes the two modes:

|                               | Continuous Mode                                                                                                                                | Transactions                                                                                                                                                         |
|-------------------------------|------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| **When to use**               | <p>Process real-time inputs with low latency</p>                                                                                               | <ul><li>Efficiently process bulk data</li><li>Process multiple updates atomically</li></ul>                                                                                                                                 |
| **When query evaluation is triggered** | <p>When an input chunk is ingested</p>                                                                                          | <p>On transaction commit</p>                                                                                                                                         |
| **Strong consistency**        | <p>Yes: after processing an input chunk, the contents of all views matches all the inputs received so far.</p>                                 | <p>Yes: after committing a transaction the contents of all matches all the inputs received so far, including inputs received as part of the transaction.</p>         |

## Transaction API

### Start a transaction

Use the [`start_transaction`](/api/#operation/start_transaction) API to start a transaction. The API returns a transaction ID:

<Tabs>
    <TabItem value="rest" label="REST API">
    ```shell
    $ curl -X POST 'http://localhost:8080/v0/pipelines/my_pipeline/start_transaction'

    {"transaction_id":1,"incarnation_uuid":"019a2b3c-4d5e-7f60-8a9b-0c1d2e3f4a5b"}
    ```
    </TabItem>

    <TabItem value="python" label="Python SDK">
    ```python
    from feldera.pipeline import Pipeline

    transaction_id = pipeline.start_transaction()
    ```
    </TabItem>

    <TabItem value="fda" label="fda CLI">
    ```shell
    $ fda start-transaction my_pipeline

    Transaction started successfully with ID: 1
    Pipeline incarnation UUID: 019a2b3c-4d5e-7f60-8a9b-0c1d2e3f4a5b
    ```
    </TabItem>
</Tabs>

* The `start_transaction` call will fail if there is already a transaction in progress.

* During a transaction, the pipeline ingests incoming data without producing output, performing only minimal processing such as resolving primary keys and indexing inputs.

* Any inputs received by the pipeline between `start_transaction` and `commit_transaction`, along with data buffered by input connectors but not yet processed at the time `start_transaction` is called, are processed as part of the transaction.

### Commit a transaction

Once the pipeline has ingested all inputs that must be processed as part of the transaction,
commit the transaction using the [`commit_transaction`](/api/#operation/commit_transaction) API.

<Tabs>
    <TabItem value="rest" label="REST API">
    ```shell
    $ curl -X POST 'http://localhost:8080/v0/pipelines/my_pipeline/commit_transaction'
    "Transaction commit initiated"
    ```
    </TabItem>

    <TabItem value="python" label="Python SDK">
    ```python
    transaction_id = pipeline.commit_transaction(transaction_id, wait = True)
    ```
    </TabItem>

    <TabItem value="fda" label="fda CLI">
    ```shell
    $ fda commit-transaction my_pipeline --tid 1 --incarnation-uuid 019a2b3c-4d5e-7f60-8a9b-0c1d2e3f4a5b

    Transaction committed successfully.
    ```
    </TabItem>
</Tabs>

* The `commit_transaction` REST API initiates the commit. The commit can take some time and complete later.
  Use the [`/stats` endpoint](#monitoring-transaction-status) to monitor transaction status.

* Before the commit starts, the pipeline ingests the input that its input connectors received
  before `commit_transaction`. Thus, the transaction can also include some input that arrives
  after `commit_transaction`, until the commit starts. During the synchronization phase of
  [concurrent bootstrapping](/pipelines/modifying#concurrent-bootstrapping), which pauses input
  ingestion, the commit starts without the input that is still queued. A
  [paused](/tutorials/testing#pausing-a-pipeline) pipeline still ingests this input, so that the
  commit can finish.

* The optional `transaction_id` query parameter, as in `commit_transaction?transaction_id=42`, names the
  transaction that `start_transaction` returned. The pipeline then commits only that transaction. If the
  last `commit_transaction` request already committed it, the request succeeds without doing anything, so
  it is safe to retry. The Python SDK and `fda` CLI always send it.

* The optional `incarnation_uuid` query parameter names the `incarnation_uuid` that `start_transaction`
  returned. Transaction IDs start again when the pipeline restarts, so after a restart another transaction
  can have the same ID. If the pipeline restarted, the request fails with error code
  `IncarnationUuidMismatch` instead. The Python SDK's `start_transaction_response` returns both values.

* The Python SDK and `fda` CLI provide both blocking and non-blocking variants of the commit operation.
  The blocking variant waits until the commit is complete before returning control to the caller.

* During a transaction commit, the pipeline computes updates to all views in the
  program. Depending on the volume of ingested data and the complexity of the
  views, this process can take a significant amount of time. While the commit is
  in progress, the pipeline neither ingests new inputs nor produces outputs. To
  provide visibility, the pipeline periodically (every 10 seconds) logs the
  progress of the current commit operation.

* Once the commit is complete, the pipeline outputs a batch of updates for every view in the program.
  These updates are processed by the output connectors, which send them to their associated data sinks.

When the transaction is complete, the pipeline goes back into continuous processing mode. The user can start a new transaction any time.

### Monitoring transaction status

The user can monitor the transaction handling status of the pipeline using the [`/stats`](/api/#operation/get_pipeline_stats) endpoint. The status can be one of:

| Status                  | Description                                     |
|-------------------------|-------------------------------------------------|
| `NoTransaction`         | There is currently no active transaction. The pipeline is running in continuous mode.|
| `TransactionInProgress` | There is an active transaction in progress.     |
| `CommitInProgress`      | The current transaction is being committed.     |


When the status is `TransactionInProgress` or `CommitInProgress`, the `transaction_id` attribute contains the current transaction ID.

When the status is `CommitInProgress`, the `commit_progress` attribute
contains information about progress of the commit.

Transaction status is also available through [metrics](/operations/metrics.md#transactions).

<Tabs>
    <TabItem value="rest" label="REST API">
    ```shell
    $ curl -s 'http://localhost:8080/v0/pipelines/my_pipeline/stats' | jq -r '.global_metrics.transaction_status'
    TransactionInProgress

    $ curl -s 'http://localhost:8080/v0/pipelines/my_pipeline/stats' | jq -r '.global_metrics.transaction_id'
    1
    ```
    </TabItem>

    <TabItem value="python" label="Python SDK">
    ```python
    transaction_status = pipeline.transaction_status()
    transaction_id = pipeline.transaction_id()
    ```
    </TabItem>

    <TabItem value="fda" label="fda CLI">
    ```shell
    $ fda stats my_pipeline --format json | jq -r '.global_metrics.transaction_status'
    CommitInProgress

    $ fda stats my_pipeline --format json | jq -r '.global_metrics.transaction_id'
    1
    ```
    </TabItem>
</Tabs>

### Commit at known input offsets

To commit a transaction once an input connector has taken in its input up to
known offsets, watch the connector's
[circuit input frontier](/pipelines/latency#circuit-input-frontier).  Unlike
the completed frontier, it moves while the transaction is open, as the circuit
takes in input that the commit will include.

For example, a pipeline backfills a table from a lakehouse snapshot, then
continues from a Kafka topic whose messages overlap the snapshot.  While the
pipeline replays the overlap, the table goes back to older values for a short
time.  To hide this, start a transaction before the pipeline reads any input,
and commit it once the Kafka connector has taken in every message up to each
partition's high watermark at start.  The topic's latest messages at start
are newer than the snapshot, so once the transaction includes them, the
committed state has no older values.

In the Kafka connector's frontier, `end` is the next offset to read in each
partition, so `end` at or past a partition's high watermark means that the
transaction includes the partition's last message at start.  A connector that
is not [distributed](/connectors#distributed) lists its partitions in order:

```python
import time

# The high watermark of each partition when the pipeline starts, for example
# from `confluent_kafka.Consumer.get_watermark_offsets`.
targets = [high_watermark(topic, partition) for partition in sorted(partitions)]

pipeline.start_paused()
transaction_id = pipeline.start_transaction()
pipeline.resume()
while True:
    status = pipeline.input_connector_stats("my_table", "kafka_cdc")
    frontier = status.circuit_input_frontier
    if frontier is not None and all(
        offsets["end"] >= target
        for offsets, target in zip(frontier.metadata["offsets"], targets)
    ):
        break
    time.sleep(0.5)
pipeline.commit_transaction(transaction_id, wait=True)
```

## Automatic Transaction Orchestration

In addition to initiating transactions programmatically via the API, certain input connectors can also be configured to initiate transactions automatically.
This feature enables users to leverage transactions **declaratively** within the pipeline’s SQL definition.

Use cases:

- **Backfill** — When a pipeline starts, input connectors often start with ingesting historical data from their associated data sources.
  It is beneficial to ingest and process this data as part of a single transaction as explained in the previous sections.

- **Atomic processing of related updates** — Some data sources, such as Delta Lake, partition the input stream into groups of updates that must be applied together as a single atomic unit.
  By processing each of these groups as one Feldera transaction, the system preserves atomicity end-to-end, ensuring that all related updates are applied together.

Multiple connectors attached to the same or different SQL tables may initiate transactions concurrently.
In this case, Feldera automatically combines these individual transaction requests into a single coordinated transaction:

- The transaction **begins** when the first connector initiates it.
- The transaction **commits** when the last participating connector commits the transaction.

For example, if several connectors performing backfill are configured to use transactions, their operations will be merged into one composite transaction, effectively
equivalent to initiating a single transaction through the REST API that ingests all historical inputs together.

If a connector is [paused](/connectors/orchestration#input-connectors) before it commits its
part of a transaction, the transaction stays open until the connector is
started again and commits.  Until then, the pipeline produces no output
and takes no checkpoints.  The pipeline logs a warning while a paused
connector holds a transaction open.  If a connector fails, or is
removed, before it commits its part, its part commits with the input
that it had already sent.

### Supported Connectors

The following input connectors support automatic transaction
orchestration:

- Delta Lake (see [Delta Lake transactions]).  This connector starts
  transactions by default.  In its `manual` transaction mode, a client
  sets the table version that the connector reads up to, and the
  connector joins the transaction that the client started (see
  [setting the table version from a client]).
- Data generator (see [Datagen input connector config parameters])

[Delta Lake transactions]: /connectors/sources/delta#transactions
[setting the table version from a client]: /connectors/sources/delta#setting-the-table-version-from-a-client
[Datagen input connector config parameters]: /connectors/sources/datagen#config-parameters

## Limitations

* Concurrent transactions are not supported. At most one transaction can run at a time. All inputs ingested by the pipeline while the transaction is active are processed as part of the transaction.

* Checkpointing is disabled during a transaction. A checkpoint initiated during a transaction gets delayed until the transaction has committed.

* A transaction currently cannot be aborted or rolled back. Let us know if this feature is important for your use case by [leaving a comment](https://github.com/feldera/feldera/issues/4710).

## Example

```shell
# Create a simple pipeline that copies all records in table `t` to view `v`.
$ echo 'create table t(x int); create materialized view v as select * from t;' | fda create transaction_test --stdin
Pipeline created successfully.

$ fda start transaction_test
Pipeline started successfully.

# Update the table.
$ fda query transaction_test "insert into t values(1)"
+-------+
| count |
+-------+
| 1     |
+-------+

# The change is instantly reflected in the output view.
$ fda query transaction_test "select * from v"
+---+
| x |
+---+
| 1 |
+---+

# Start a transaction.
$ fda start-transaction transaction_test
Transaction started successfully with ID: 1

# Insert more records.
$ fda query transaction_test "insert into t values(2)"
+-------+
| count |
+-------+
| 1     |
+-------+

$ fda query transaction_test "insert into t values(3)"
+-------+
| count |
+-------+
| 1     |
+-------+

# The view remains unmodified since the transaction has not been committed.
$ fda query transaction_test "select * from v"
+---+
| x |
+---+
| 1 |
+---+

# Commit the transaction.
$ fda commit-transaction transaction_test
Transaction committed successfully.

# Updates performed during the transaction are now propagated to all views.
$ fda query transaction_test "select * from v"
+---+
| x |
+---+
| 2 |
| 3 |
| 1 |
+---+
```
