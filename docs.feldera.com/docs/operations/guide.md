# Troubleshooting

This guide covers issues Feldera Enterprise users and operators might run into in production, and steps to remedy them.

## Pipelines with no input produce no outputs

Today the progress of a pipeline is mediated by the input connectors.
A pipeline without any input connectors will actually produce no
outputs.  In consequence, a SQL program that contains no tables and
which does not call the `NOW()` function will never produce an output.

Unfortunately this makes it impossible to run simple SQL testing
code such as:

```sql
CREATE MATERIALIZED VIEW v AS SELECT 1 + 2;
```

The workaround this limitation is to have at least one table in each
SQL program; inserting a row in this table will trigger the production
of an output.  You can use the [datagen
connector](/connectors/sources/datagen.md) to populate this table:

```sql
CREATE TABLE t(c BOOLEAN) WITH (
  'connectors' = '[{
    "name": "dummy",
    "transport": {
      "name": "datagen",
      "config": {
        "plan": [{
          "limit": 1
        }]
      }
    }
  }]'
);

CREATE MATERIALIZED VIEW v AS SELECT 1 + 2 FROM t;
```

## Diagnosing Performance Issues

When investigating pipeline performance, Feldera support will typically request a
support-bundle. The bundle can be downloaded from your installation with one of
the following methods:

* The `support-bundle` [fda command](/interface/cli):

 ```bash
 fda support-bundle affected-pipeline-name
 ```
* the `support_bundle` [function in the Python SDK](https://docs.feldera.com/python/examples.html#retrieve-a-support-bundle-for-a-pipeline).
* the web-console has a button to download the bundle for a pipeline
* or the `support_bundle` [endpoint in the REST API](/api/#operation/get_pipeline_support_bundle).

A downloaded bundle can be read back in the web console: press the "Open support bundle"
button on the home page to upload and vie the bundle in the profile viewer, which shows the
pipeline's logs, metrics and circuit profile. The same button lists the bundles opened
before, so that a bundle can be reopened without picking the file again.

:::warning
A support bundle includes the SQL code and the connector settings as
supplied. A credential written inline in a connector configuration is
therefore in the bundle. Use [secret references](/connectors/secret-references)
for credentials, and check a bundle before you share it.
:::

Use `fda support-bundle --no-user-data` when connector errors can quote data
records (rows that the pipeline reads or writes). In the Python SDK, set
`no_user_data=True`. In the REST API, set `no_user_data=true`. In the Web
Console, select `No user data`. The option is off by default, and it changes
only the bundle: the pipeline log and the connector status keep the full text.
It applies to the data that this download collects and the data that the
manager collected earlier. A Feldera instance that predates the option ignores it and does not
send the `feldera-no-user-data: true` header. `fda` and the Python SDK then stop
with an error and do not save the bundle.

| File | Effect of `no_user_data` |
| --- | --- |
| `stats.json` | The manager replaces the whole message of each parse error and each encode error with `Message removed because no_user_data is true.` It does the same for a transport error, a fatal error, or a health description that quotes a record. A transport error can also quote the record in its `record` field. The manager removes the `record` field from each error whose message it replaces. Other transport errors, fatal errors, and health descriptions keep their text. They can contain values that an external system reports, such as a database error. The timestamp, index, tag, and counts stay. |
| `logs.txt` | The manager removes the pipeline log lines that have the target `feldera_user_data`. The pipeline gives this target to the debug lines that give the text of an error, a panic message, or a value that a connector keeps out of the other levels. This text can quote pipeline data. For a runtime older than 0.402.0 or a runtime without known support, the manager removes all pipeline lines and keeps the manager lines. The pipeline does not mark output of user-defined functions, other debug log lines that quote rows, or messages from third-party libraries. These lines can still contain data records. If a collection has no filtered log, the manager leaves out the file and reports the failure. |
| `metadata.json` and `metadata.txt` | The `messages_replaced` field gives the number of messages that the manager replaced. The manifests include this field only when the bundle contains a processed `stats.json`. If the manager cannot process `stats.json`, it leaves out the file and reports the failure in the manifests. The manifests keep only the HTTP status of a failed step. |
| `pipeline_events.json` | Left unchanged. SQL runtime errors in this file can still contain data records. |
| `pipeline_config.json` | Left unchanged. SQL runtime errors in this file can still contain data records. |
| All other files | Left unchanged. |

The support bundle has the following content:

1. **Pipeline Logs**: for warnings and errors from the [logs](/api/#operation/get_pipeline_logs) endpoint.

2. **Pipeline Configuration**: the [pipeline configuration](/api/#operation/get_pipeline), including the SQL code and connector settings.
   The SQL code and connector settings are included as supplied, including inline credentials.
   A URL password or a `password=` value in the error fields of the record is
   replaced with `[REDACTED]`. Where the end of a credential cannot be
   established, the diagnostic is cut off at the credential. Retained
   collections pass through the current sanitization policy when their
   recorded policy is older.
   These rules also apply to collection failure reasons in the bundle metadata.
   To remove the source code from it, use `fda support-bundle --no-source-code`,
   `source_code=False` in the Python SDK, `source_code=false` in the REST API, or
   clear **Source code** in the web console. The configuration then has no SQL
   program, UDF code, generated Rust code, or code excerpts in compiler
   messages. The dataflow graph is a separate item of the bundle: to leave it
   out, use `fda support-bundle --no-dataflow-graph` or `dataflow_graph=false`.

3. **Pipeline Metrics**: from the [pipeline metrics](/api/#operation/get_pipeline_metrics) endpoint.

4. **Endpoint Stats**: from the [stats](/api/#operation/get_pipeline_stats) endpoint.
   The bundle collector calls this endpoint with
   `?include_connector_errors=true` so the saved `stats.json` contains the
   most recent per-endpoint error messages alongside the counters. These
   error messages are persisted in the pipeline's checkpoint, so a bundle
   taken after a restart still contains errors recorded before the restart.
   The selector is intended for the bundle collector; regular callers
   polling `/stats` keep getting a lightweight, count-only response.

5. **Circuit Profile**: from the [circuit profile](/api/#operation/get_pipeline_circuit_json_profile) endpoint.

6. **Heap Profile**: from [heap usage](/api/#operation/get_pipeline_heap_profile) endpoint.

7. **Collection Log**: `collection_log.txt`, in a bundle that collects new
   data. It has a line when the collection starts, a line every 10 seconds
   while it runs, and a line with the time it took. The download starts
   before the collection, and these lines keep it from being idle for long,
   so a proxy does not close it during a slow collection.

## Common Error Messages

### Delta Lake Connection Errors

**Error**: `Table metadata is invalid: Number of checkpoint files '0' is not equal to number of checkpoint metadata parts 'None'`

**Solution**: This usually happens when the Delta Table uses features unsupported by `delta-rs`, such as liquid clustering. Check the table properties and set the checkpoint policy to "classic":

```sql
ALTER TABLE my_table SET tblproperties (
  'checkpointPolicy' = 'classic'
)
```

### Out-of-Memory Errors

**Error**: `The pipeline container has restarted. This was likely caused by an Out-Of-Memory (OOM) crash.`

Feldera runs each pipeline in a separate container with configurable memory limits.
See [documentation on the pipeline's memory usage](memory.md) for a detailed breakdown
of how memory is used and available control knobs.

### Out-of-storage Errors

**Error**: The pipeline logs contain messages like:
```
DBSP error: runtime error: One or more worker threads terminated unexpectedly
worker thread 0 panicked
panic message: called `Result::unwrap()` on an `Err` value: StdIo(StorageFull)
```

**Solution**: Increase pipeline storage capacity

In the Enterprise edition, Feldera runs each pipeline in a separate pod and, by
default, attaches PVC volumes for storage. The default volume size is 30 GB,
and if your pipelines are encountering `StorageFull` errors, you should
explicitly request larger volumes for each pipeline:

   ```json
   "resources": {
       "storage_max": "128G"
   }
   ```

#### Compiler binary store

**Error**: a pipeline fails to compile with:
```
Unable to write to the binary store: the storage volume is full; an operator
must grow it or delete unused pipelines to reclaim space
```

The compiler stores every compiled pipeline binary on its own volume, separate
from the pipeline storage above. Compilation fails immediately rather than
retrying, because only an operator can resolve it.

**Solution**: grow the compiler volume or reclaim space. Budget at least 200 to
300 MB per compiled program version. Deleting unused pipelines lets the
compiler's garbage collector reclaim their binaries. The compiler health check
reports this condition through `/cluster_healthz` once the volume is 95% full,
before uploads start failing.

If the message instead says the volume is read-only, the kernel remounted the
filesystem after a disk failure; repair or replace the underlying disk.

After resolving the cause, recompile affected pipelines by editing or re-saving
their program.

### Kubernetes evictions

**Error**: the pipeline becomes `UNAVAILABLE` with no errors in the logs.

**Solution**: configure resource reservations and limits for the Pipeline.

Kubernetes may evict Pipeline pods under node resource pressure. To confirm, run:
    ```
    kubectl describe pipeline-<pipeline-id>-0
    ```

and look for
```
Status: Failed
Reason: Evicted
```
You can also view the eviction event in your cluster monitoring stack (e.g. Datadog).

Evictions typically happen only when running Feldera in shared Kubernetes
clusters. The pods to evict are determined by [Kubernetes Quality-of-Service
classes](https://kubernetes.io/docs/tasks/configure-pod-container/quality-service-pod/).

By default, Feldera Pipelines do not reserve any CPU or memory resources, which
puts them in the [`BestEffort`](https://kubernetes.io/docs/concepts/workloads/pods/pod-qos/#besteffort) priority class,
making them eviction candidates. To raise their priority:

1. [`Burstable`](https://kubernetes.io/docs/concepts/workloads/pods/pod-qos/#burstable) class: reserve a minimum amount of memory and CPU:

   ```json
   "resources": {
       "cpu_cores_min": 16,
       "memory_min": "32G",
   }
   ```

2. [`Guaranteed`](https://kubernetes.io/docs/concepts/workloads/pods/pod-qos/#guaranteed) class: set minimum and maximum resources to the same value, for memory and CPU:

   ```json
   "resources": {
       "cpu_cores_min": 16,
       "cpu_cores_max": 16,
       "memory_min": "32G",
       "memory_max": "32G",
   }
   ```

### Rust Compilation Errors

**Error**: `No space left on device` during Rust compilation

**Solution**: Ensure the compiler-server has sufficient disk space (20Gib by default, configured via the `compilerPvcStorageSize` value in the Helm chart).

### Request Body Too Large

**Error**: `413 Payload Too Large` when you create or update a pipeline, with `JSON payload (... bytes) is larger than allowed (limit: ... bytes)`

**Solution**: The API server accepts JSON request bodies of up to 64 MiB by default. The body of a pipeline holds its SQL program, Rust UDF code, configuration, name, description and tags. Raise the limit with `--max-json-body-bytes` or the `FELDERA_MAX_JSON_BODY_BYTES` environment variable. In the Helm chart, set it through `controlPlane.env`. An ingress or proxy in front of the API server can apply its own limit, so raise that one too.

## Uncommon Problems

### Lost or accidentally deleted the Feldera Control-Plane PostgreSQL database

Feldera tracks state about pipelines inside a PostgreSQL database. If for
some reason the state in this database is ever lost or otherwise can not be
recovered, and the feldera instance had running pipelines at the time, a
manual intervention may be necessary to clean-up the leftover pods.
Its not possible to reinstantiate these leftover (orphaned) pipelines,
therefore the Kubernetes objects backing these pipelines should be manually
removed.

1. Identify any stale pipelines in the feldera namespace
   (e.g., by running `kubectl get pods -n $NS`)
2. For each pipeline delete the k8s definitions that feldera
   created for it: Statefulset, Service, ConfigMap, Pod and PVC.

Here is an example script that would clean up a stale pipeline. Note: it is generally
not enough to just delete the pod since the existing statefulset will try to re-create
it.

```bash
NAMESPACE=feldera-ns
POD=pipeline-019a7c1d-6a0c-7923-afd7-0125fe589356-0
NAME=pipeline-019a7c1d-6a0c-7923-afd7-0125fe589356
PVC=pipeline-019a7c1d-6a0c-7923-afd7-0125fe589356-storage-pipeline-019a7c1d-6a0c-7923-afd7-0125fe589356-0

# Ensure you have the permissions to perform the delete operations
kubectl auth can-i delete sts -n $NAMESPACE
kubectl auth can-i delete service -n $NAMESPACE
kubectl auth can-i delete configmap -n $NAMESPACE
kubectl auth can-i delete pod -n $NAMESPACE
kubectl auth can-i delete pvc -n $NAMESPACE

# Delete the k8s objects manually
kubectl delete sts -n $NAMESPACE $NAME
kubectl delete service -n $NAMESPACE $NAME
kubectl delete configmap -n $NAMESPACE $NAME
kubectl delete pod -n $NAMESPACE $POD
kubectl delete pvc -n $NAMESPACE $PVC
```

## Expand existing pipeline storage

:::note Advanced Enterprise-only feature
This guide is only applicable to the Feldera Enterprise Edition and is
for advanced users as it details out-of-band steps that make certain
assumptions on implementation details of Feldera. As a consequence,
these steps might be subject to change in the future. They are
written with only single-host pipelines in mind.
:::

Choosing a larger storage without preserving existing state can be done
by clearing the storage, followed by increasing the runtime configuration's
`resources.storage_max`. However, this field cannot be edited with uncleared
storage (i.e., while preserving existing state). Currently, Feldera does not
have the feature to expand existing storage. It is however possible to do it
out-of-band by directly interacting with the underlying Kubernetes PVC.
This is only possible if its storage class allows volume expansion.

This out-of-band action will result in a discrepancy between what the runtime
configuration `resources.storage_max` states and the actual size of the
storage. Be aware that clearing storage afterward will delete the PVC that
was changed out-of-band, thereby undoing the storage expansion.

### Steps

1. Note down the `<pipeline-id>` of the pipeline
   (from the Web Console: Open pipeline -> Tab: Performance -> Pipeline ID button).

   These environment variables will be used in the following steps:
   ```
   # TODO: change to your own situation
   NAMESPACE=feldera
   PIPELINE_PVC=pipeline-<pipeline-id>-storage-pipeline-<pipeline-id>-0
   ```

2. Check the PVC of the pipeline:
   ```
   kubectl get pvc -n $NAMESPACE $PIPELINE_PVC
   ```

   ... which for example outputs (`resources.storage_max` is set to `"25G"` in this example):
   ```
   NAME            STATUS   VOLUME    CAPACITY   ACCESS MODES   STORAGECLASS   VOLUMEATTRIBUTESCLASS   AGE
   pipeline-....   Bound    pvc-...   24Gi       RWO            gp3            <unset>                 21s
   ```
   The storage class is `gp3` in this example.

3. Check the storage class:
   ```
   kubectl get sc gp3
   ```

   ... which for example outputs:
   ```
   NAME   PROVISIONER       RECLAIMPOLICY   VOLUMEBINDINGMODE      ALLOWVOLUMEEXPANSION   AGE
   gp3    ebs.csi.aws.com   Delete          WaitForFirstConsumer   true                   10d
   ```

   The storage class must support volume expansion (above: `ALLOWVOLUMEEXPANSION`)
   in order to continue with the next step. If it does not, you can potentially enable
   it for the storage class via:
   ```
   kubectl patch sc gp3 -p '{"allowVolumeExpansion": true}'
   ```

   ... followed by checking this is the case by doing again `kubectl get sc gp3`
   and looking under `ALLOWVOLUMEEXPANSION`.

4. Patch the PVC of the pipeline with a higher storage request
   (in this example, increasing `25G` to `50G`):
   ```
   kubectl patch pvc -n $NAMESPACE $PIPELINE_PVC \
       -p '{"spec":{"resources":{"requests":{"storage":"50G"}}}}'
   ```

   Note: it is not possible to patch `spec.resources.limits.storage`,
   as such it will be lower than `spec.resources.requests.storage` afterward.
   Irrespectively, on AWS it does expand the storage.

5. Wait for the PVC resizing to take effect:
   ```
   kubectl get pvc -n $NAMESPACE $PIPELINE_PVC
   ```

   ... which for example eventually outputs (it can take seconds or minutes):
   ```
   NAME            STATUS   VOLUME    CAPACITY   ACCESS MODES   STORAGECLASS   VOLUMEATTRIBUTESCLASS   AGE
   pipeline-....   Bound    pvc-...   47Gi       RWO            gp3            <unset>                 5m44s
   ```

   If it takes longer than expected, you can also debug
   using `kubectl describe pvc -n $NAMESPACE $PIPELINE_PVC`
   to find out what is going on with the PVC.

   :::note
   It depends on the storage provisioner backing the storage class whether it accepts the
   PVC modification, and how long it takes for it to be applied. Additionally, storage
   provisioners can limit how often you can modify a PVC in a certain time window.
   Doing multiple expansions of the same PVC in quick succession might stop working at
   some point, as is the case for AWS. Consult your cloud provider documentation to learn more
   (e.g., [AWS](https://docs.aws.amazon.com/ebs/latest/userguide/ebs-modify-volume.html#elastic-volumes-considerations)).
   :::
