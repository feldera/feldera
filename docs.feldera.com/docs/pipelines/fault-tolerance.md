# Checkpoints & Fault Tolerance

:::note Enterprise-only feature
Checkpoints & fault tolerance features are only available in Feldera Enterprise Edition.
:::

Feldera supports the following ways to gracefully stop a pipeline and
later restart it from the same point:

* **Pause and resume.**  A paused pipeline continues to run and occupy
  memory on its host, but it does not ingest any more input until
  resumed.  A paused pipeline does finish processing input it has
  already ingested; afterward, it uses only enough CPU to answer HTTP
  requests.

  In the web UI, the pause button pauses a pipeline and the play button resumes it.

  Every Feldera pipeline supports pause and resume.

* **Checkpoint and resume.**  The Stop button in the UI writes a
  checkpoint to storage and then exits.  When the user resumes the
  pipeline with Start, it uses the checkpoint to resume from the
  exact point where it left off, without dropping or duplicating input
  or output.

  Checkpointing allows a pipeline to resume on a different host or
  with a modified configuration.  With Feldera deployed in Kubernetes,
  when a pipeline exits it terminates its current pod while keeping
  its state in EBS or S3.  The pipeline can then resume in a new pod
  with more or fewer resources.

  Resume does not delete the checkpoint that it uses.  If the pipeline
  crashes or is force-stopped and then later restarts, it resumes from
  the same point.

  For a pipeline to support checkpoints, it must use
  [fault-tolerant connectors](#fault-tolerant-connectors) and have
  storage configured.

* **At-least-once fault tolerance.**  The pipeline regularly (by default,
  every minute) writes a checkpoint to storage.  If the pipeline
  crashes, it resumes from the most recent checkpoint, restarting
  input connectors from the point just before the checkpoint.  Output
  already produced beyond the checkpoint will be produced again,
  meaning that output records are produced at least once.

  Writing checkpoints has some performance cost, so this mode must be
  enabled explicitly.  An at-least-once fault-tolerant pipeline can
  also be checkpointed and resumed.

* **Exactly-once fault tolerance.**  This extends at-least-once fault
  tolerance with input and output journaling so that the pipeline
  restarts from the exact state prior to any unplanned crash.
  Restart does not drop or duplicate input or output, meaning that
  each output record is produced exactly once.

  Journaling adds some performance cost to periodic checkpointing, so
  this mode must be enabled explicitly.  A fault-tolerant pipeline can
  also be checkpointed and resumed.

> Feldera resolves [secrets](../connectors/secret-references.md)
> each time a pipeline starts or resumes, without saving resolved
> secrets to checkpoints or journals.

## Enabling checkpoints and fault tolerance

To enable checkpoint and resume or fault tolerance in an enterprise
Feldera pipeline:

1. Ensure that all of the pipeline's connectors support fault tolerance, as
   described in the [fault-tolerant connectors](#fault-tolerant-connectors)
   section.

2. Recent versions of Feldera enable storage in new pipelines by
   default.  If storage is not yet enabled, enable it in one of the
   following ways:

   - In the web UI, click on the gear icon.  In the dialog box,
     change `storage` to `{}`. Example with additional configuration options:
     ```
      "storage": {
        "backend": {
          "name": "default"
        },
        "min_spill_size": "10Mi",
        "compression": "default",
        "cache_size": "4Gi"
      }
     ```

     Then click on the Save button, or press Ctrl+S to save and keep
     the dialog box open.  The Save button stays disabled until you
     change the configuration.  (For more storage options, click
     on the gear again to see that `{}` has been expanded to show the
     available settings). For all storage configuration options, refer to [pipeline settings](../pipelines/configuration.mdx#runtime-configuration)

   - Using the `fda` command line tool:

     ```
     fda set-config <pipeline> storage true
     ```

3. To additionally enable fault tolerance:

   - In the web UI, click on the gear icon.  In the dialog box,
     inside `fault_tolerance`:

     - Change `model` to `"at_least_once"` or `"exactly_once"`.
       A multihost pipeline (`hosts` greater than 1) supports only
       `"at_least_once"`.  Feldera rejects a multihost configuration
       that has `"exactly_once"`.

     - Optionally, change `"checkpoint_interval"` to an automatic
       checkpoint interval of your choice, such as `"5m"`. The default is 60 seconds. `null` will
       disable automatic checkpoints.

     Then, click on the Save button.  If clicking Save does not
     dismiss the dialog box, either storage has not been enabled
     or the running version of Feldera is not the enterprise edition.

   - With the `fda` command line tool, use one of these commands to
     enable fault tolerance:

     ```
     fda set-config <pipeline> fault_tolerance at_least_once
     fda set-config <pipeline> fault_tolerance exactly_once
     ```

     Optionally, use the following command to change the automatic
     checkpointing interval to `<duration>`, such as `5m` (use `null`
     for `<duration>` to disable automatic checkpoints):

     ```
     fda set-config <pipeline> checkpoint_interval <duration>
     ```

## Writing checkpoints

When fault tolerance is enabled, by default Feldera automatically
writes a checkpoint every 60 seconds.  This interval can be changed
or disabled as described
[above](#enabling-checkpoints-and-fault-tolerance).

A pipeline keeps only its newest checkpoint on storage.  When it
finishes writing a checkpoint, it deletes the older one, together with
the files that only the older one uses.  A multihost pipeline keeps the
older checkpoint until every host has written the newest one, because
it resumes from the newest checkpoint that every host has.

Feldera also has an HTTP API, `/checkpoint`, that allows the user to
request writing a checkpoint immediately.  If automatic checkpoints
are disabled, then the user should occasionally invoke this API to
ensure that the checkpoint feature is useful.

When fault tolerance is enabled, on `SIGTERM`, for example when
Kubernetes evicts its pod, a pipeline writes a checkpoint and then
exits.  Kubernetes kills the pipeline
`pipeline.terminationGracePeriodSeconds` (a Helm value, default 60)
after the `SIGTERM`, so set it longer than a checkpoint takes.
Multihost pipelines exit without a checkpoint.  On Kubernetes, Force
Stop also sends `SIGTERM`.  If the checkpoint finishes within 2
seconds, the pipeline keeps it.  When fault tolerance is disabled, a
pipeline exits on `SIGTERM` without a checkpoint.

> Writing a checkpoint is ordinarily a fast operation that takes
several seconds.  However, the [Delta Lake](../connectors/sources/delta.md)
and [Iceberg](../connectors/sources/iceberg.md) input connectors can
only checkpoint at some input positions.  When a checkpoint is
requested between those points, Feldera executes steps that draw input
only from those connectors until they advance to a point at which a
checkpoint is possible, and then writes the checkpoint.  In some
cases, this can take minutes or longer.

## Statistics after a resume

A checkpoint also stores the pipeline's record counters.  When a
pipeline resumes from a checkpoint, these counters continue from their
values at the time of the checkpoint:

| Counter | Metrics | `/stats` fields |
|---------|---------|-----------------|
| Records the pipeline received and processed | `records_input_total`, `records_processed_total` | `total_input_records`, `total_processed_records` |
| Records, bytes and errors for each input connector | `input_connector_records_total`, `input_connector_bytes_total`, `input_connector_errors_transport_total`, `input_connector_errors_parse_total` | the same counters in each input endpoint's metrics |
| Records, bytes and errors for each output connector | `output_connector_records_total`, `output_connector_bytes_total`, `output_connector_errors_transport_total`, `output_connector_errors_encode_total` | the same counters in each output endpoint's metrics |

Work performed between a checkpoint and a crash is not counted as
performed when the pipeline resumes.  The pipeline does that work
again after the resume, and it is counted then.  For example, suppose
a pipeline reads 1,000,000 records in total.  It writes a checkpoint
after 500,000 records, reads 250,000 more, and then fails.  After it
resumes, it reports 500,000 processed records.  When it has read all
of its input, it reports 1,000,000.  Thus, the counters show the
1,000,000 records of committed work, not the 1,250,000 records of work
that the pipeline actually performed.

In the same way, the output counters do not count output that the
pipeline sent after the checkpoint and before the failure.  With
at-least-once fault tolerance, or with an output connector that is
not fault tolerant, the pipeline can send that output again after the
resume, so a destination can receive more records than the counters
show.

Because a resume can cause these counters to decrease, Prometheus
sees a counter reset, in the same way as when a process restarts.

Other statistics are for the current incarnation of the pipeline only,
that is, for the current pipeline process, and start from zero after a
resume.  These include:

- `records_input_bytes_total`, `records_processed_bytes_total` and
  `records_late_total`.
- Counters that only some connectors export, such as the Delta Lake,
  Iceberg and Kafka connector metrics.
- Gauges and latency histograms.
- The [process metrics](/operations/metrics#process-metrics).

## Fault-tolerant connectors

For Feldera to checkpoint and resume, or to enable fault tolerance, all
of the pipeline's input connectors must support fault tolerance.  Some
input connectors do not yet support fault tolerance and therefore may
not be part of a pipeline that supports these features.  Input
connectors individually document their support for fault tolerance.

For a pipeline to fully support either feature, its output connectors
must also be fault tolerant. If a fault-tolerant pipeline includes non-fault-tolerant output
connectors, then in the event of a crash and restart, Feldera may send
duplicate output to those connectors, but it will not drop output.

Output connectors individually document their support for fault
tolerance.  Today only the [Kafka output
connector](/connectors/sinks/kafka) supports exactly-once output: in an
exactly-once pipeline it writes each step in a Kafka transaction, and it
recovers from a broker outage by aborting and replaying the transaction.
See [Exactly-once delivery and
recovery](/connectors/sinks/kafka#exactly-once-delivery-and-recovery)
for what it does during an outage, what it reports, and how it behaves
after a restart.

The following table documents input connector support for fault
tolerance.

|Input connector|Checkpoint and resume|At-least-once FT|Exactly once FT|
| --------------:|:-------------------:|:----------------:|:---------------:|
|[Datagen]|✅|✅|✅|
|[Debezium]|✅|✅|✅|
|[Delta Lake]|✅|✅|❌|
|[HTTP GET (URL)]|✅|✅|✅|
|[HTTP]|✅|✅ (see note)|✅|
|[Iceberg]|✅|✅|❌|
|[Kafka]|✅|✅|✅|
|[NATS]|✅|✅|✅|
|[PostgreSQL]|❌|❌|❌|
|[PostgreSQL CDC]|✅|✅|❌|
|[Pub/Sub]|❌|❌|❌|
|[S3]|✅|✅|✅|
|[File]|✅|✅|✅|

[Datagen]: /connectors/sources/datagen.md
[Debezium]: /connectors/sources/debezium.md
[Delta Lake]: /connectors/sources/delta.md
[HTTP GET (URL)]: /connectors/sources/http-get.md
[HTTP]: /connectors/sources/http.md
[Iceberg]: /connectors/sources/iceberg.md
[Kafka]: /connectors/sources/kafka.md
[NATS]: /connectors/sources/nats.md
[PostgreSQL]: /connectors/sources/postgresql.md
[PostgreSQL CDC]: /connectors/sources/postgresql-cdc.md
[Pub/Sub]: /connectors/sources/pubsub.md
[S3]: /connectors/sources/s3.md
[File]: /connectors/sources/file.md

With `at_least_once` fault tolerance, input that the HTTP connector acknowledged
after the last completed checkpoint is lost if the pipeline crashes, so the
client must send that data again. This does not apply to an `exactly_once`
pipeline.

## Implementation details

Feldera implements checkpoints by writing a **checkpoint** — a consistent
snapshot of the system's state, including computation and the input and
output connectors — to storage.  On resume, Feldera loads its state
from the checkpoint, and then restarts each connector at the point
where it left off.

In addition, exactly-once fault tolerance writes additional data to a
separate **journal** between checkpoints.  For each batch of data that
Feldera processes through the pipeline, it writes enough information
to the journal to obtain another copy of the batch's input data later.

When an exactly-once fault-tolerant pipeline restarts, it loads its
state from the most recent checkpoint, then replays any data from
input connectors previously processed beyond that checkpoint.  If
replay produces output that was previously sent to output connectors,
it discards that output.  After replay completes, the pipeline
continues with new input that has not previously been processed.
