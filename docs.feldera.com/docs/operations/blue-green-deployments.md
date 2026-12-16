import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Blue-Green Deployments

:::note Enterprise-only feature
Blue-green deployments use [checkpoint sync](/pipelines/checkpoint-sync) and
[bootstrapping](/pipelines/modifying). Both are only available in Feldera
Enterprise Edition.
:::

Some changes make a pipeline compute its views again from its stored state.
This is called bootstrapping, or backfill. Two types of change can cause it:

- A change to the SQL program.
- A Feldera runtime upgrade that changes the query plan, also when the SQL
  does not change ([Caveat 1](/pipelines/modifying#caveat-1-feldera-runtime-upgrade-can-modify-the-pipeline)).

During an in-place bootstrap, the pipeline does not ingest input and its views
do not update. With a large state, this can take a long time.

A blue-green deployment moves this work off the live pipeline. The live
pipeline (blue) continues to process data. A second pipeline (green) loads
blue's latest checkpoint, runs the new program or runtime, and bootstraps.
When green is ready, you stop blue and resume green. If green has a problem,
you restart blue.

## Choose a strategy

| Strategy | Views during bootstrap | Modified tables | Rollback | Pipelines |
| --- | --- | --- | --- | --- |
| [In-place bootstrap](/pipelines/modifying) | Do not update | Supported | Deploy the old program and bootstrap again | 1 |
| [Concurrent bootstrap](/pipelines/modifying#concurrent-bootstrapping) (preview) | Update | Not supported | Deploy the old program and bootstrap again | 1 |
| Blue-green (this page) | Update on blue | Supported | Restart blue from its local checkpoint | 2 during the change |

## How it works

```
 blue (orders-v1)
 old program or runtime, running
   │
   │ pushes checkpoints
   ▼
 my-bucket/orders-v1
   │
   │ read_bucket: green pulls once at start
   ▼
 green (orders-v2)
 new program or runtime, starts paused, bootstraps
   │
   │ pushes its own checkpoints
   ▼
 my-bucket/orders-v2
```

Each pipeline writes checkpoints only to its own `bucket`. Green reads blue's
checkpoints through `read_bucket` and never writes to blue's bucket. When green
pulls, it logs a warning that another pipeline owns the location. This is
expected, and the pull does not fail.

When green starts, it looks for a checkpoint in this order: local storage, its
own `bucket`, then `read_bucket` (see
[Checkpoint resolution priority](/pipelines/checkpoint-sync#checkpoint-resolution-priority)).
A new green has no checkpoints of its own, so it loads blue's latest checkpoint.
Then it compares the checkpointed program with its own program and bootstraps
the views that are different.

| Step | Blue | Green | Processes input |
| --- | --- | --- | --- |
| Push a checkpoint | Running. Pushes checkpoint C. | Created, not started | Blue |
| Start green paused | Running | Loads C, bootstraps, waits in `Paused` | Blue |
| Validate green | Running | `Paused`. Answers ad-hoc queries. | Blue |
| Cut over | Stops after a final local checkpoint | Running from C | Green, from the input position in C |
| Promote green | Stopped. Storage cleared later. | Running | Green |
| Roll back | Running from its final local checkpoint | Stopped | Blue |

Tip: name pipelines and bucket locations by version (`orders-v1`,
`orders-v2`), not by color. Blue and green change roles at each release.

## Requirements

| Requirement | Reason | Reference |
| --- | --- | --- |
| Fault tolerance on blue (`at_least_once` or `exactly_once`) | Blue must make checkpoints. | [Fault tolerance](/pipelines/fault-tolerance) |
| Checkpoint sync on blue and green, each with its own `bucket` | Green loads blue's checkpoint from object storage. | [Checkpoint sync](/pipelines/checkpoint-sync) |
| All tables materialized | Bootstrapping computes views from table state. | [Limitation 1](/pipelines/modifying#limitation-1-tables-must-be-materialized) |
| No `LATENESS` in the program | A program with `LATENESS` cannot bootstrap. | [Limitation 2](/pipelines/modifying#limitation-2-bootstrapping-does-not-work-with-lateness) |
| Input connectors that resume from a checkpointed position | Green continues from the input position in blue's checkpoint. | [Fault-tolerant connectors](/pipelines/fault-tolerance#fault-tolerant-connectors) |
| Sources that keep all input from checkpoint C until cutover | Green reads this input again at cutover. If the source deleted it, for example because of Kafka retention or compaction, green fails or skips the missing input, depending on the connector. | [Kafka: missing data on resume](/connectors/sources/kafka#tolerating-missing-data-on-resume) |
| Same `workers` and `hosts` on blue and green | Green takes both values from blue's checkpoint. A different host count fails. | [Multihost pipelines](/pipelines/checkpoint-sync#multihost-pipelines) |
| Green can read blue's bucket (`ListBucket`, `GetObject`) | Green reads blue's checkpoints. | [S3 permissions](/pipelines/checkpoint-sync#s3-permissions) |
| Capacity for two pipelines | Blue and green run at the same time. | |

## Prepare blue

Do this one time, before the first deployment. Blue needs fault tolerance and
checkpoint sync in its runtime configuration:

```json
"fault_tolerance": {
  "model": "at_least_once",
  "checkpoint_interval": "60s"
},
"storage": {
  "backend": {
    "name": "file",
    "config": {
      "sync": {
        "bucket": "my-bucket/orders-v1",
        "provider": "AWS",
        "start_from_checkpoint": "latest",
        "checkpoint_push_interval": "120s"
      }
    }
  }
}
```

Add `access_key` and `secret_key`, or omit them to use credentials from the
environment, such as [IRSA](/pipelines/checkpoint-sync#irsa).

You cannot change `fault_tolerance` while blue has storage. If blue runs
without fault tolerance, you must clear its storage to turn it on, and blue
then backfills from its sources. You can add the `sync` settings to a blue that
has storage: stop blue, change its configuration, and start it again.

The examples on this page use these settings:

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
FELDERA=http://localhost:8080
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
from feldera import FelderaClient, Pipeline, PipelineBuilder
from feldera.enums import BootstrapPolicy, PipelineStatus
from feldera.runtime_config import RuntimeConfig

client = FelderaClient(url="http://localhost:8080")
blue = Pipeline.get("orders-v1", client)
```

</TabItem>
</Tabs>

A `PATCH` of `runtime_config` replaces all of it, and a setting that you leave
out returns to its default. The examples read blue's configuration and change
only the storage backend:

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
# blue-sync.json holds the "sync" object above.
curl -X POST "$FELDERA/v0/pipelines/orders-v1/stop?force=false"
# Wait until deployment_status is Stopped.
curl -s "$FELDERA/v0/pipelines/orders-v1?selector=status" | jq .deployment_status

curl -s "$FELDERA/v0/pipelines/orders-v1" \
  | jq --argjson sync "$(cat blue-sync.json)" \
      '{runtime_config: (.runtime_config
          | .storage.backend = {name: "file", config: {sync: $sync}})}' \
  | curl -X PATCH "$FELDERA/v0/pipelines/orders-v1" \
      -H 'Content-Type: application/json' -d @-

curl -X POST "$FELDERA/v0/pipelines/orders-v1/start"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
blue_sync = {
    "bucket": "my-bucket/orders-v1",
    "provider": "AWS",
    "start_from_checkpoint": "latest",
    "checkpoint_push_interval": "120s",
}

blue.stop(force=False)
config = blue.runtime_config().to_dict()
config["storage"]["backend"] = {"name": "file", "config": {"sync": blue_sync}}
blue.set_runtime_config(RuntimeConfig.from_dict(config))
blue.start()
```

</TabItem>
</Tabs>

## Deploy a change

### 1. Preview the change

Call [`/diff`](/api/#operation/post_pipeline_diff) on blue with the new SQL
program. The response lists the tables, views, and connectors that green adds,
modifies, or removes. Green truncates each modified table and fills it again
from its input connectors, which is a backfill from the source.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
jq -n --rawfile sql orders-v2.sql '{program_code: $sql}' \
  | curl -X POST "$FELDERA/v0/pipelines/orders-v1/diff" \
      -H 'Content-Type: application/json' -d @-
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
new_sql = open("orders-v2.sql").read()
print(blue.diff(program_code=new_sql))
```

</TabItem>
</Tabs>

`/diff` does not show changes that come from a new runtime. For a runtime
upgrade, read the diff when green waits for approval in step 4.

### 2. Create green

Green has the new SQL program, or the same program on a new runtime (see
[Runtime upgrades](#runtime-upgrades)). Copy blue's runtime configuration and
change only the `sync` settings:

```json
"sync": {
  "bucket": "my-bucket/orders-v2",
  "read_bucket": "my-bucket/orders-v1",
  "provider": "AWS",
  "start_from_checkpoint": "latest",
  "fail_if_no_checkpoint": true,
  "checkpoint_push_interval": "120s"
}
```

| Field | Value | Reason |
| --- | --- | --- |
| `bucket` | A new, empty location | Green owns it. A checkpoint here takes priority over `read_bucket`. |
| `read_bucket` | Blue's `bucket` | Source of green's first checkpoint. |
| `start_from_checkpoint` | `latest` | Load blue's newest checkpoint. |
| `fail_if_no_checkpoint` | `true` | If `read_bucket` is wrong or empty, green fails. Without it, green starts with empty state and backfills from its sources. |

A change that backfills tables from their sources, or that bootstraps many
views, can need more CPU and memory than blue uses in steady state. To give
green more resources, also change `resources` (for example `cpu_cores_max` and
`memory_max`) in the configuration that you copy. You cannot add workers:
green takes `workers` from blue's checkpoint. After cutover, when green has
caught up with its input,
[resize green while it runs](/pipelines/configuration#resizing-a-running-pipeline)
back to blue's values. Resizing a running pipeline is in preview, and only
single-host pipelines on Kubernetes can be resized.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
# green-sync.json holds the "sync" object above.
curl -s "$FELDERA/v0/pipelines/orders-v1" \
  | jq --rawfile sql orders-v2.sql --argjson sync "$(cat green-sync.json)" \
      '{name: "orders-v2", program_code: $sql,
        runtime_config: (.runtime_config
          | .storage.backend = {name: "file", config: {sync: $sync}})}' \
  | curl -X PUT "$FELDERA/v0/pipelines/orders-v2" \
      -H 'Content-Type: application/json' -d @-

# Wait until program_status is Success.
curl -s "$FELDERA/v0/pipelines/orders-v2?selector=status" | jq .program_status
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
green_sync = {
    "bucket": "my-bucket/orders-v2",
    "read_bucket": "my-bucket/orders-v1",
    "provider": "AWS",
    "start_from_checkpoint": "latest",
    "fail_if_no_checkpoint": True,
    "checkpoint_push_interval": "120s",
}

config = blue.runtime_config().to_dict()
config["storage"]["backend"] = {"name": "file", "config": {"sync": green_sync}}

# create() returns when the program has compiled.
green = PipelineBuilder(
    client,
    name="orders-v2",
    sql=new_sql,
    runtime_config=RuntimeConfig.from_dict(config),
).create()
```

</TabItem>
</Tabs>

If the program has UDFs, also copy `udf_rust` and `udf_toml`. Green does not
detect a change to the body of a UDF whose name and signature stay the same
([Limitation 4](/pipelines/modifying#limitation-4-the-pipeline-does-not-detect-changes-to-udfs)).
To make green bootstrap the views that use a changed UDF, rename the UDF.

Green's local storage must be empty. A new pipeline has empty storage.

Wait until green compiles before you go to step 3. The compile can take
minutes, and green must process all input that arrives after the checkpoint.

#### Output connectors

During bootstrap, green sends the full contents of new and modified views to
their output connectors. It does not send retractions for old contents. Blue
continues to write to its own sinks at the same time.

| Views | What to do with green's sinks |
| --- | --- |
| Unchanged views | Use the same sinks as blue. Bootstrap does not send their contents. |
| New or modified views | Use new sinks, or clear the sinks at cutover. |
| Modified only by a runtime upgrade (same contents) | Use the same sinks and start green with `silent_bootstrap=true`. |

### 3. Push a fresh checkpoint from blue

Make a checkpoint on blue, wait until it completes, then push it to blue's
bucket and wait until the push completes. See
[Triggering a checkpoint sync](/pipelines/checkpoint-sync#triggering-a-checkpoint-sync).

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -X POST "$FELDERA/v0/pipelines/orders-v1/checkpoint"
# Wait until "success" is the checkpoint_sequence_number returned above.
curl "$FELDERA/v0/pipelines/orders-v1/checkpoint_status"

curl -X POST "$FELDERA/v0/pipelines/orders-v1/checkpoint/sync"
# Wait until "success" is the checkpoint_uuid returned above.
curl "$FELDERA/v0/pipelines/orders-v1/checkpoint/sync_status"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
blue.checkpoint(wait=True)
blue.sync_checkpoint(wait=True)
```

</TabItem>
</Tabs>

Green continues from this checkpoint (C). After cutover, green must process
all input that arrived after C.

### 4. Start green paused

Start green with `initial=paused` and `bootstrap_policy=await_approval`. Green
loads C and stops in `AwaitingApproval`. Read the changes in
`deployment_runtime_status_details`, then
[approve](/api/#operation/post_pipeline_approve) them. Add
`silent_bootstrap=true` to the approval if the sinks already have the correct
contents.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -X POST "$FELDERA/v0/pipelines/orders-v2/start?initial=paused&bootstrap_policy=await_approval"

# Wait until deployment_runtime_status is AwaitingApproval, then read the changes.
curl -s "$FELDERA/v0/pipelines/orders-v2?selector=status" \
  | jq '.deployment_runtime_status, .deployment_runtime_status_details'

curl -X POST "$FELDERA/v0/pipelines/orders-v2/approve"

# Wait until deployment_status is Paused.
curl -s "$FELDERA/v0/pipelines/orders-v2?selector=status" | jq .deployment_status
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
status = green.start_paused(bootstrap_policy=BootstrapPolicy.AWAIT_APPROVAL)
if status == PipelineStatus.AWAITINGAPPROVAL:
    print(green.deployment_runtime_status_details())
    green.approve()  # or green.approve(silent_bootstrap=True)
    green.wait_for_status(PipelineStatus.PAUSED)
```

</TabItem>
</Tabs>

Green bootstraps and then waits in `Paused`. Blue continues to process input.
If the program has no changes for green to bootstrap, green goes directly to
`Paused`. To skip the review, start green with `bootstrap_policy=allow`.

In Python, `reloadable_tables=[]` with `BootstrapPolicy.ALLOW` approves only
when no table is reloaded from its source. Otherwise it raises
`TableReloadNotAllowedError` and green stays in `AwaitingApproval` (see
[Approving reloads of selected tables](/pipelines/modifying#approving-reloads-of-selected-tables-python-sdk)).

:::note Why paused, not standby
A [standby](/pipelines/checkpoint-sync#standby-mode) pipeline bootstraps only
when you activate it, so the bootstrap happens during cutover. A paused start
completes the bootstrap before cutover, while blue is still live. Use standby
for failover to a pipeline with the same program.
:::

### 5. Validate green

A paused pipeline answers [ad-hoc queries](/sql/ad-hoc). Compare green's
views with blue's. Green does not include input that arrived after C, so
recent values can be different. Also examine green's logs and
[statistics](/api/#operation/get_pipeline_stats).

The time that steps 4 and 5 take adds to the input that green processes again
at cutover. The source must keep all of that input.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -G "$FELDERA/v0/pipelines/orders-v2/query" \
  --data-urlencode "sql=SELECT COUNT(*) FROM order_totals" \
  --data-urlencode "format=json"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
for row in green.query("SELECT COUNT(*) AS n FROM order_totals"):
    print(row)
```

</TabItem>
</Tabs>

### 6. Cut over

Stop blue first, then resume green. This order prevents both pipelines from
writing to the same sinks at the same time.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -X POST "$FELDERA/v0/pipelines/orders-v1/stop?force=false"
# Wait until deployment_status is Stopped.
curl -s "$FELDERA/v0/pipelines/orders-v1?selector=status" | jq .deployment_status

curl -X POST "$FELDERA/v0/pipelines/orders-v2/resume"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
blue.stop(force=False)  # returns when blue is stopped
green.resume()
```

</TabItem>
</Tabs>

| Effect | Cause |
| --- | --- |
| Input that blue processed after C is processed again by green | Green resumes input connectors from the positions in C. The handoff is at-least-once. |
| Shared sinks can receive duplicate output for that input | Same cause. |
| Green's output is late until it catches up | Green processes all input that arrived after C. |

### 7a. Promote green

When green is healthy, green becomes the new blue:

1. Keep blue stopped, with its storage, for as long as you need a rollback.
2. Clear blue's storage and delete blue. Delete blue's bucket location if you
   do not need it.
3. For the next release, the new pipeline (`orders-v3`) uses green's bucket
   (`my-bucket/orders-v2`) as its `read_bucket`.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -X POST "$FELDERA/v0/pipelines/orders-v1/clear"
# Wait until storage_status is Cleared.
curl -s "$FELDERA/v0/pipelines/orders-v1?selector=status" | jq .storage_status

curl -X DELETE "$FELDERA/v0/pipelines/orders-v1"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
blue.delete(clear_storage=True)
```

</TabItem>
</Tabs>

Use a new bucket location for each new pipeline. A location belongs to the
pipeline that first pushed to it (see
[Bucket ownership](/pipelines/checkpoint-sync#bucket-ownership)).

### 7b. Roll back to blue

Force-stop green, then start blue. Blue opens the local checkpoint it made when
it stopped in step 6, and continues from its input position. Blue processes
again the input that green processed. Output that green wrote stays in its
sinks.

<Tabs groupId="client">
<TabItem value="rest" label="REST API">

```bash
curl -X POST "$FELDERA/v0/pipelines/orders-v2/stop?force=true"
curl -X POST "$FELDERA/v0/pipelines/orders-v1/start"
```

</TabItem>
<TabItem value="python" label="Python SDK">

```python
green.stop(force=True)
blue.start()
```

</TabItem>
</Tabs>

Rollback needs blue's storage. Do not clear blue's storage or recompile blue
until green is promoted.

Before you try green again, clear its storage and use a new, empty `bucket`
location for it. Otherwise green loads its own old checkpoint instead of
blue's.

## Runtime upgrades

1. Upgrade the Feldera platform. Blue keeps the runtime it was compiled with.
   Do not call [`/update_runtime`](/api/#operation/post_update_runtime) on
   blue: rollback needs the old runtime.
2. Create green with the same SQL program. Green compiles with the new runtime.
3. Follow the steps in [Deploy a change](#deploy-a-change). If the new runtime
   changes the query plan, green bootstraps the affected views. Their contents
   do not change, so approve with `silent_bootstrap=true`.

To test a specific runtime before a platform upgrade, set
`program_config.runtime_version` on green. In Python, pass `runtime_version`
to `PipelineBuilder`. This setting is experimental and is for testing only. It
requires the `runtime_version` unstable feature
([`unstableFeatures`](/get-started/enterprise/helm-chart-reference#miscellaneous)).
The `FELDERA_RUNTIME_VERSION` environment variable overrides the
`runtime_version` argument of every `PipelineBuilder`, so do not set it when
you also create or update blue.

## Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| Green fails at start with no checkpoint found | `read_bucket` is wrong, or blue has not pushed a checkpoint | Check blue's `sync_status` and green's `read_bucket`. |
| Green starts with old green state | Green's local storage or `bucket` has a checkpoint | Clear green's storage and use a new `bucket` location. |
| Green fails to start from the checkpoint, or rejects the bootstrap | The program uses `LATENESS`, or a table is not materialized | See [Caveats and limitations](/pipelines/modifying#caveats-and-limitations). |
| Green's pushes fail | Green uses the blue pipeline's bucket, which blue owns | Give green its own `bucket`. See [Bucket ownership](/pipelines/checkpoint-sync#bucket-ownership). |
| Blue's pushes fail after green starts | Green uses the blue pipeline's bucket and sets `take_bucket_ownership` | Give green its own `bucket`. Start blue with `take_bucket_ownership` to take the location back. See [Taking over a checkpoint location](/pipelines/checkpoint-sync#taking-over-a-checkpoint-location). |
| After cutover, views that use a changed UDF show old values | Green does not detect a change to a UDF body when the UDF's name and signature stay the same | Rename the UDF and deploy green again. See [Limitation 4](/pipelines/modifying#limitation-4-the-pipeline-does-not-detect-changes-to-udfs). |
| Green fails, or skips input that arrived after C | The source deleted that input before green read it | Keep source retention longer than the time from step 3 to cutover. See [Requirements](#requirements). |
| `PATCH` of blue's configuration fails with `EditRestrictedToClearedStorage` | The change includes `fault_tolerance`, `workers`, or `hosts` | Change only the `storage` settings. The other settings need cleared storage. |
