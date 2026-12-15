# Checkpoint Sync to Object Store

Feldera can synchronize pipeline checkpoints to an S3-compatible object store
and restore them at startup. This enables disaster recovery scenarios where
local storage may be lost, and supports running standby pipelines that can
take over from a failed primary within seconds.

Key capabilities:

- **Automatic sync** — Periodically push local checkpoints to object store.
- **Standby pipelines** — A secondary pipeline continuously pulls checkpoints
  and activates on demand.
- **Pipeline seeding** — Bootstrap a new pipeline from another pipeline's
  checkpoints via a read-only bucket.

## Getting started

Checkpoint sync uses the `file` storage backend with
[`rclone`](https://rclone.org/) under the hood to interact with S3-compatible
object stores, Google Cloud Storage, and
[Azure Blob Storage](#azure-blob-storage).

Here is a minimal configuration to sync checkpoints to S3:

```json
"storage": {
  "backend": {
    "name": "file",
    "config": {
      "sync": {
        "bucket": "BUCKET_NAME/DIRECTORY_NAME",
        "provider": "AWS",
        "access_key": "ACCESS_KEY",
        "secret_key": "SECRET_KEY",
        "start_from_checkpoint": "latest",
        "checkpoint_push_interval": "120s"
      }
    }
  }
}
```

This configuration restores from the latest checkpoint on startup (downloading
from S3 if not available locally) and pushes new checkpoints to S3 every 120
seconds.

### Configuration checks at start

Feldera checks the `sync` configuration each time the pipeline starts, before
the first transfer. A pipeline with a configuration that fails a check does not
start, and the error names the field to change:

| Check                                                     | How to correct the configuration                                      |
| --------------------------------------------------------- | --------------------------------------------------------------------- |
| `read_bucket` and `bucket` are the same location          | Point `read_bucket` to a different location, or remove it.            |
| `read_bucket` and `bucket` are in different object stores | Use the same `gs://` or `az://` prefix on both, or no prefix on both. |
| An `az://` bucket has no `access_key`                     | Set `access_key` to the name of the storage account.                  |
| An `az://` bucket has no container name                   | Write the bucket as `az://<container>[/<path>]`.                      |
| The deprecated `standby` field is `true`                  | Remove the field and start the pipeline with `initial=standby`.       |
| `gc_files_per_delete` is `0`                              | Set it to 1 or more, or remove it to use the default.                 |

Before, only a start in [standby mode](#standby-mode) did these checks.

## Bucket ownership

The configured `bucket` is a read/write checkpoint location owned by one
pipeline. This location can be either an entire S3 bucket or a prefix inside a
bucket, for example `mybucket/checkpoints/pipeline-a`. Do not configure two
different pipelines with the same `bucket` location.

On the first checkpoint sync to a location without an ownership file, Feldera
writes an `owner.json` file at the root of the configured `bucket` location.
The file records the system-generated pipeline name that owns the checkpoint
location. Before every push, Feldera reads `owner.json` again and refuses
to write checkpoint data if the file names a different pipeline.

If the ownership file is changed manually, the current owner can lose write
access to the location and future checkpoint syncs will fail until the
configuration or ownership file is corrected. Pulling checkpoints is less
strict: if a pipeline pulls from a location owned by another pipeline, Feldera
logs a warning but does not fail the pull.

### Taking over a checkpoint location

Ownership belongs to the pipeline, identified by its system-generated name,
not by the name you give it. Stopping and restarting a pipeline, changing its
program or configuration, or renaming it keeps ownership. Deleting a pipeline
and creating a new one with the same name does not: the new pipeline is a
different owner, so its pushes to the old location fail.

To hand a location over to a new pipeline, set `take_bucket_ownership`:

```json
"sync": {
  "bucket": "BUCKET_NAME/DIRECTORY_NAME",
  "provider": "AWS",
  "access_key": "ACCESS_KEY",
  "secret_key": "SECRET_KEY",
  "start_from_checkpoint": "latest",
  "take_bucket_ownership": true
}
```

When the pipeline starts (a standby pipeline, when it is activated), it
overwrites `owner.json` with its own name and logs a warning that names the
previous and the new owner. From then on, the previous owner's pushes to the
location fail.

The takeover happens only at startup. Pushes never take ownership: if another
pipeline takes the location over while this pipeline is running, this
pipeline's pushes fail until it is restarted.

- Stop the previous owner before starting the new pipeline. A previous owner
  that is still running can complete one more push around the takeover.
- Ownership changes before the new pipeline opens its checkpoint. If the
  pipeline then fails to start, for example because its program cannot use
  the checkpoint, it still owns the location and the previous owner's pushes
  keep failing. To give the location back, start the previous owner with
  `take_bucket_ownership` set.
- Set `take_bucket_ownership` on only one of the pipelines that share a
  location. Two pipelines that both set it take the location from each other
  whenever one of them restarts.

## Standby mode

Pipelines can start in **standby** mode by passing `initial=standby` to the
[start pipeline](/api/#operation/post_pipeline_start) endpoint. A standby
pipeline does not process data. Instead, it continuously pulls the latest
checkpoint from object store at the interval specified by `standby_pull_interval`,
staying ready for immediate activation.

To activate a standby pipeline:

```sh
curl -X POST 'https://{FELDERA_HOST}/v0/pipelines/{PIPELINE_NAME}/activate'
```

:::important
A pipeline that was previously activated and still has its storage intact will
auto-activate from the latest local checkpoint. This prevents unintentional
standby behavior if the pipeline is rescheduled or restarted.
:::

Standby mode is useful for keeping a backup pipeline ready to take over if the
primary fails. The following table illustrates a typical failover scenario:

| Time    | Pipeline A (Primary) | Pipeline B (Standby)          |
| ------- | -------------------- | ----------------------------- |
| Step 1  | **Start**            | **Standby Start**             |
| Step 2  | _Processing_         | _Standby_                     |
| Step 3  | _Checkpoint 1_       | _Standby_                     |
| Step 4  | _Sync 1 to S3_       | _Standby_                     |
| Step 5  | _Processing_         | _Pulls Checkpoint 1_          |
| Step 6  | _Checkpoint 2_       | _Standby_                     |
| Step 7  | _Sync 2 to S3_       | _Standby_                     |
| Step 8  | _Processing_         | _Pulls Checkpoint 2_          |
| Step 9  | _Failed_             | _Standby_                     |
| Step 10 |                      | **Activate**                  |
| Step 11 |                      | **Running From Checkpoint 2** |

## Seeding from an existing pipeline

`read_bucket` lets you seed a new pipeline from a read-only checkpoint source
without giving it write access to the source.

This is the supported way to share checkpoint data between pipelines. Each
pipeline still writes to its own `bucket`; `read_bucket` points at another
pipeline's checkpoint location and is never modified by the reader.

For example, suppose pipeline **A** pushes checkpoints to `bucket-a/pipeline-a`
and you want a new pipeline **B** to start from **A**'s latest state without
writing back to **A**'s bucket:

```json
"sync": {
  "bucket": "bucket-b/pipeline-b",
  "read_bucket": "bucket-a/pipeline-a",
  "provider": "AWS",
  "access_key": "ACCESS_KEY",
  "secret_key": "SECRET_KEY",
  "start_from_checkpoint": "latest"
}
```

On its first start **B** pulls from `bucket-a/pipeline-a` (because
`bucket-b/pipeline-b` is empty). All subsequent checkpoints are pushed to
`bucket-b/pipeline-b`. **A**'s bucket is never modified.

`read_bucket` requires only read permissions on the source bucket
(`ListBucket` and `GetObject`). See [S3 permissions](#s3-permissions).

To use seeding to deploy a program change or runtime upgrade without stopping
the live pipeline, see [Blue-Green Deployments](/operations/blue-green-deployments).

## Configuration reference

### `sync` configuration fields

| Field                   | Type            | Default     | Description                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------- | --------------- | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `endpoint`              | `string`        |             | The S3-compatible object store endpoint (e.g., `http://localhost:9000` for MinIO). For a `gs://` bucket, the Google Cloud Storage JSON API base URL; a bare host gets `/storage/v1/` appended. Leave empty for the public service. For an `az://` bucket, the blob service endpoint of the storage account; leave empty for `https://<account>.blob.core.windows.net`.                                                                                                                                                                                                                                                                                                  |
| `bucket` \*             | `string`        |             | The bucket name and optional prefix to store checkpoints (e.g., `mybucket/checkpoints`). Prefix it with `gs://` to sync to Google Cloud Storage through its native API instead of S3; `provider`, `access_key`, and `secret_key` are then ignored and rclone authenticates with Application Default Credentials (for example a GKE Workload Identity). Prefix it with `az://` to sync to Azure Blob Storage through its native API, as `az://<container>[/<path>]`; see [Azure Blob Storage](#azure-blob-storage). This is the pipeline's read/write checkpoint location and must be unique to this pipeline. See [Bucket ownership](#bucket-ownership).                                                                                                                                                      |
| `read_bucket`           | `string`        |             | A read-only fallback bucket used to seed the pipeline when `bucket` has no checkpoint. Uses the same connection settings as `bucket` and the same `gs://` or `az://` prefix, if any (`provider`, `access_key`, `secret_key`, `endpoint`, `region`). The pipeline **never writes** to `read_bucket`. Must point to a different location than `bucket`. See [Seeding from an existing pipeline](#seeding-from-an-existing-pipeline). |
| `take_bucket_ownership` | `boolean`       | `false`     | When `true`, the pipeline takes ownership of `bucket` as it starts, even if another pipeline owns it, and logs a warning that names both owners. Applies only at startup: if another pipeline takes `bucket` over while this pipeline is running, this pipeline's pushes fail. See [Taking over a checkpoint location](#taking-over-a-checkpoint-location). |
| `region`                | `string`        | `us-east-1` | The region of the bucket. Leave empty for MinIO. If `provider` is AWS, and no region is specified, `us-east-1` is used.                                                                                                                                                                                                                                                             |
| `provider` \*           | `string`        |             | The S3 provider identifier. Must match [rclone's list](https://rclone.org/s3/#providers). Case-sensitive. Use `"Other"` if unsure. Not required for `gs://` and `az://` buckets, which ignore it.                                                                                                                                                                                                                                                  |
| `access_key`            | `string`        |             | S3 access key. Not required if using environment-based auth (e.g., IRSA). For an `az://` bucket, the name of the storage account, which is required.                                                                                                                                                                                                                                                                                                           |
| `secret_key`            | `string`        |             | S3 secret key. Not required if using environment-based auth. For an `az://` bucket, the shared key of the storage account.                                                                                                                                                                                                                                                                                                                        |
| `start_from_checkpoint` | `string`        |             | Checkpoint UUID to resume from, or `latest` to restore from the latest checkpoint.                                                                                                                                                                                                                                                                                                  |
| `fail_if_no_checkpoint` | `boolean`       | `false`     | When `true`, the pipeline fails to start if no checkpoint is found in any source (local storage, `bucket`, or `read_bucket`). When `false`, the pipeline starts from scratch instead.                                                                                                                                                                                               |
| `standby`               | `boolean`       | `false`     | **Deprecated.** Use `initial=standby` when starting the pipeline instead. See [Standby mode](#standby-mode).                                                                                                                                                                                                                                                                        |
| `standby_pull_interval` | duration       | `10s`       | Interval between fetch attempts for the latest checkpoint while in standby, for example `10s`. Replaces the deprecated `pull_interval`.                                                                                                                                                                                                                                                                                            |
| `checkpoint_push_interval` | duration       |             | Interval between automatic syncs of a local checkpoint to object store, measured from the completion of the previous sync, for example `2m`. Disabled by default; `null` disables periodic syncs explicitly. Replaces the deprecated `push_interval`. See [Automatic checkpoint synchronization](#automatic-checkpoint-synchronization).                                                                                                                                     |
| `transfers`             | `integer (u8)`  | `20`        | Number of concurrent file transfers.                                                                                                                                                                                                                                                                                                                                                |
| `checkers`              | `integer (u8)`  | `20`        | Number of parallel checkers for verification.                                                                                                                                                                                                                                                                                                                                       |
| `optimize_download_resources` | `boolean`  | `true`      | When `true`, a checkpoint download is sized to the memory that is free for the pipeline: what is left of the memory limit of the pipeline's container or, without such a limit, the available memory of the host. The download buffers may take up to half of it, and the download runs one transfer and one checker for each 32 MiB of that half, at least 4 and at most 64 of each, in place of the configured `transfers` and `checkers`. This speeds the download up at the cost of memory during the pull. When `false`, the download uses the configured `transfers` and `checkers` and the rclone defaults. |
| `ignore_checksum`       | `boolean`       | `false`     | Skip checksum verification after transfer and only check the file size. May improve throughput.                                                                                                                                                                                                                                                                                     |
| `multi_thread_streams`  | `integer (u8)`  | `10`        | Number of streams for multi-threaded downloads.                                                                                                                                                                                                                                                                                                                                     |
| `multi_thread_cutoff`   | `string`        | `100M`      | File size threshold to enable multi-threaded downloads (e.g., `100M`, `1G`). Supported suffixes: `k`, `M`, `G`, `T`.                                                                                                                                                                                                                                                                |
| `upload_concurrency`    | `integer (u8)`  | `10`        | Number of concurrent chunks to upload during multipart uploads.                                                                                                                                                                                                                                                                                                                     |
| `flags`                 | `array[string]` |             | Extra flags to pass to `rclone`. Incorrect or conflicting flags may break behavior. See [rclone flags](https://rclone.org/flags/), [S3 flags](https://rclone.org/s3/), [Google Cloud Storage flags](https://rclone.org/googlecloudstorage/), and [Azure Blob Storage flags](https://rclone.org/azureblob/).                                                                                                                                                                                                           |
| `retention_min_count`   | `integer (u32)` | `10`        | The minimum number of checkpoints to retain in object store. No checkpoints will be deleted if the total count is below this threshold.                                                                                                                                                                                                                                             |
| `min_retention` | duration   | `30d`       | The minimum age a checkpoint must reach before it becomes eligible for deletion, for example `30d`. All younger checkpoints will be preserved. Replaces the deprecated `retention_min_age`.                                                                                                                                                                                                                                               |
| `gc_pass_new_files`     | `integer (u64)` | `100000`    | The batch files that one pass of the [garbage collection](#garbage-collection) may take beyond those of the oldest checkpoint that retention no longer keeps. Bounds the memory of a pass. |
| `gc_files_per_delete`   | `integer (u64)` | `10000`     | The most files that one `rclone delete` run of the [garbage collection](#garbage-collection) removes. At least 1. Bounds the memory of rclone: about 100 MiB for a run of 10,000 files. |
| `gc_time_budget`        | duration        | `5m`        | The time after which the [garbage collection](#garbage-collection) that follows a push starts no new pass, for example `5m`. `0s` runs one pass per push. |

\*Fields marked with an asterisk are required.

## Checkpoint resolution priority

When `start_from_checkpoint` is set, Feldera resolves the checkpoint to restore
from using the following priority order:

1. **Local storage** — if a matching checkpoint (or, for `latest`, any local
   checkpoint) exists on the local file system, it is used immediately; no
   download is performed. This makes restarts fast when the pipeline's local
   state is still intact.
2. **`bucket`** — if no matching checkpoint is found locally, Feldera downloads
   it from the primary read/write bucket.
3. **`read_bucket`** — if the checkpoint is also absent from `bucket`, Feldera
   falls back to `read_bucket` (when configured).
4. **Start fresh or fail** — if no checkpoint is found in any source, behavior
   is controlled by `fail_if_no_checkpoint`.

## S3 permissions

The following minimum permissions are required on the bucket being written to:

- `ListBucket`
- `DeleteObject`
- `GetObject`
- `PutObject`
- `PutObjectACL`

Example policy:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "AWS": "arn:aws:iam::USER_SID:user/USER_NAME"
            },
            "Action": [
                "s3:ListBucket",
                "s3:DeleteObject",
                "s3:GetObject",
                "s3:PutObject",
                "s3:PutObjectAcl"
            ],
            "Resource": [
                "arn:aws:s3:::BUCKET_NAME/*",
                "arn:aws:s3:::BUCKET_NAME"
            ]
        },
        {
            "Effect": "Allow",
            "Action": "s3:ListAllMyBuckets",
            "Resource": "arn:aws:s3:::*"
        }
    ]
}
```

For more details, refer to [rclone S3 permissions](https://rclone.org/s3/#s3-permissions).

These permissions also cover the `owner.json` ownership file stored at the
root of the configured `bucket` location.

## Google Cloud Storage permissions

With a `gs://` bucket, rclone authenticates through Application Default
Credentials, for example the Workload Identity of the pipeline's Kubernetes
service account on GKE. That identity needs:

- `roles/storage.objectAdmin` on `bucket`: checkpoints are listed, read,
  written, and deleted when retention removes old ones.
- `roles/storage.objectViewer` on `read_bucket`, if configured.

Access checks use bucket-level IAM only (rclone's `--gcs-bucket-policy-only`),
so buckets with uniform bucket-level access work and no per-object ACL is
ever set.

## Azure Blob Storage

With an `az://` bucket, checkpoints sync to a container of an Azure storage
account through the Azure Blob Storage API:

```json
"sync": {
  "bucket": "az://CONTAINER_NAME/DIRECTORY_NAME",
  "access_key": "STORAGE_ACCOUNT_NAME",
  "secret_key": "STORAGE_ACCOUNT_KEY",
  "start_from_checkpoint": "latest"
}
```

- `access_key` is the name of the storage account. It is required.
- `secret_key` is a shared key of the storage account. **Omit** it to load
  credentials from the environment instead:
  - If the environment of the pipeline has `RCLONE_AZUREBLOB_KEY`, Feldera
    uses that shared key.
  - If not, Feldera uses an identity, for example the
    [Workload Identity](https://learn.microsoft.com/en-us/azure/aks/workload-identity-overview)
    of the pipeline's Kubernetes service account on AKS, or a managed identity.
- The container must exist. Feldera does not create it.
- Do not put a key or a shared access signature (SAS) in `flags`. Feldera does
  not pass `flags` when it lists the container, so the credential has no
  effect there.
- `provider` and `region` are ignored.

An identity from the environment needs these roles:

- `Storage Blob Data Contributor` on the container of `bucket`: checkpoints
  are listed, read, written, and deleted when retention removes old ones.
- `Storage Blob Data Reader` on the container of `read_bucket`, if configured.

## IRSA

To use **IRSA** (IAM Roles for Service Accounts), **omit** the `access_key`
and `secret_key` fields. This loads credentials from the environment.

## Automatic checkpoint synchronization

Feldera can automatically synchronize checkpoints to the configured object store
at regular intervals by setting the `checkpoint_push_interval` field in the `sync`
configuration.

When enabled, Feldera periodically pushes the latest local checkpoint to the
object store every `checkpoint_push_interval` after the previous sync operation
completes.

Automatic sync is **disabled by default**.

The status of the most recent automatic sync operation can be queried with:

```bash
curl 'http://localhost/v0/pipelines/{PIPELINE_NAME}/checkpoint/sync_status' | jq '.periodic'
```

It is recommended to set `checkpoint_push_interval` greater than
`fault_tolerance.checkpoint_interval` to avoid syncing more frequently
than checkpoints are created.

### Trigger conditions

An automatic checkpoint synchronization is triggered only when all of the
following conditions are met:

- The configured `checkpoint_push_interval` has elapsed.
- No checkpoint sync is currently in progress.
- Checkpoint sync has not been manually requested.
- A valid checkpoint exists.
- The checkpoint has not already been synced.

## Triggering a checkpoint sync

A sync operation can be triggered by making a `POST` request to:

```bash
curl -X POST 'http://localhost/v0/pipelines/{PIPELINE_NAME}/checkpoint/sync'
```

This initiates the sync and returns the UUID of the checkpoint being synced,
along with the UUID of the pipeline process that accepted the request:

```json
{
    "checkpoint_uuid": "019779b4-8760-75f2-bdf0-71b825e63610",
    "incarnation_uuid": "019779b4-8760-75f2-bdf0-71b825e63611"
}
```

Pass `incarnation_uuid` to `sync_status` while waiting for the sync, as described
under [detecting a pipeline restart](#detecting-a-pipeline-restart).

Requesting a sync for a checkpoint that is already syncing joins the sync in
progress rather than starting a second one.  The response is `202 Accepted`
either way, so treat it as "a sync for this checkpoint is under way", not as
proof that a fresh one started; watch `running` in
[sync status](#checking-sync-status) to follow it.

## Checking sync status

The status of the sync operation can be checked with:

```bash
curl 'http://localhost/v0/pipelines/{PIPELINE_NAME}/checkpoint/sync_status'
```

### Response fields

| Field      | Type             | Description                                                                                                 |
| ---------- | ---------------- | ----------------------------------------------------------------------------------------------------------- |
| `success`  | `uuid \| null`   | UUID of the most recently successful manually triggered checkpoint sync (`POST /checkpoint/sync`).          |
| `failure`  | `object \| null` | Details of the most recently failed manually triggered checkpoint sync. Contains `uuid` and `error` fields. |
| `periodic` | `uuid \| null`   | UUID of the most recently successful automatic periodic checkpoint sync (configured via `checkpoint_push_interval`).   |
| `running`  | `uuid[]`         | UUIDs of the checkpoint syncs running right now.  Empty when none is in progress.                           |

`success` and `periodic` track different sync mechanisms:

- `success` is updated only by manual syncs triggered via `POST /checkpoint/sync`.
- `periodic` is updated only by automatic syncs configured via `checkpoint_push_interval`.

`success`, `failure` and `periodic` are sticky: each keeps naming the last sync
to reach that outcome, long after it finished.  `running` is the field that says
what is happening now, so a UUID that appears in both `running` and `failure` is
a sync in progress that failed on an earlier attempt.

If `success` and `failure` would otherwise name the same UUID, then
the most recent result is kept and the other is set to `null`.

`running` lists only manual syncs.  Automatic periodic syncs do not pass through
the endpoint that records it, so an in-flight periodic sync leaves `running`
empty; watch `periodic` for its result instead.

A pipeline older than the release that introduced `running` omits the field
entirely.  Absent means "this pipeline cannot report progress", which is not the
same as the empty list.

### Response examples

**No syncs yet:**

```json
{ "success": null, "failure": null, "periodic": null, "running": [] }
```

**Manual sync in progress:**

```json
{
    "success": null,
    "failure": null,
    "periodic": null,
    "running": ["019779b4-8760-75f2-bdf0-71b825e63610"]
}
```

**Successful manual sync:**

```json
{
    "success": "019779b4-8760-75f2-bdf0-71b825e63610",
    "failure": null,
    "periodic": null,
    "running": []
}
```

**Failed manual sync:**

```json
{
    "success": null,
    "failure": {
        "uuid": "019779c1-8317-7a71-bd78-7b971f4a3c43",
        "error": "Error pushing checkpoint to object store: ... SignatureDoesNotMatch ..."
    },
    "periodic": null,
    "running": []
}
```

**Automatic periodic sync only (no manual syncs):**

```json
{
    "success": null,
    "failure": null,
    "periodic": "019779c1-8317-7a71-bd78-7b971f4a3c43",
    "running": []
}
```

**Both manual and automatic syncs:**

```json
{
    "success": "019779b4-8760-75f2-bdf0-71b825e63610",
    "failure": null,
    "periodic": "019779c1-8317-7a71-bd78-7b971f4a3c43",
    "running": []
}
```

### Detecting a pipeline restart

If a pipeline restarts while a sync is in flight (e.g. because its pod
was evicted), the request dies with it.  The client can detect this by
passing the `incarnation_uuid` returned by `POST /checkpoint/sync`
back to `sync_status`:

```bash
curl 'http://localhost/v0/pipelines/{PIPELINE_NAME}/checkpoint/sync_status?incarnation_uuid=019779b4-8760-75f2-bdf0-71b825e63611'
```

If the pipeline has restarted since the sync was requested, the incarnation
no longer matches and the request fails with HTTP 400 and error code
`IncarnationUuidMismatch` instead of returning an ambiguous status:

```json
{
    "message": "Incarnation UUID mismatch (019779b4-8760-75f2-bdf0-71b825e63611 in request, expected 019779c1-8317-7a71-bd78-7b971f4a3c99)",
    "error_code": "IncarnationUuidMismatch",
    "details": {
        "requested": "019779b4-8760-75f2-bdf0-71b825e63611",
        "expected": "019779c1-8317-7a71-bd78-7b971f4a3c99"
    }
}
```

Trigger a new sync in response; the old one no longer exists. The parameter
is optional, so a client that omits it keeps the previous behavior and cannot
tell a restart apart from a sync in progress.

The same parameter and error apply to `POST /checkpoint` and
`GET /checkpoint_status`, which track local checkpoints the same way.

`Pipeline.sync_checkpoint(wait=True)` in the Python SDK does this for you: it
detects the restart and retries with a fresh sync. `Pipeline.checkpoint(wait=True)`
and `fda pipeline checkpoint` do the same for local checkpoints.

To poll status yourself instead, use `sync_checkpoint_response()`, or
`checkpoint_response()` for a local checkpoint. Only these return the
`incarnation_uuid` that the later status check needs; `sync_checkpoint()` and
`checkpoint()` return just the UUID or sequence number.

## Garbage collection

After each successful push, a single-host pipeline deletes from `bucket` the
checkpoints that retention no longer keeps: those older than `min_retention`,
beyond the newest `retention_min_count`. With them go the batch files that no
remaining checkpoint needs.

The garbage collection works in passes, oldest checkpoint first. A pass takes
expired checkpoints until their batch files exceed those of its oldest
checkpoint by `gc_pass_new_files`, keeps every file that another checkpoint in
the bucket needs, and deletes the rest in `rclone delete` runs of at most
`gc_files_per_delete` files. No pass starts after `gc_time_budget`. The next
push waits for the garbage collection, so the garbage collection of many
expired checkpoints, for example after `min_retention` was lowered, spreads
over several pushes. The checkpoints that it leaves for a later push can still
be restored, except one whose list of files the garbage collection cannot
read: nothing keeps that checkpoint's files. Each push can make another
checkpoint expire, so with a small `gc_time_budget`, such as `0s`, a backlog
shrinks only if a pass removes more than one checkpoint.

In a multihost pipeline, each host collects its own checkpoints in this way;
see [Multihost garbage collection](#multihost-garbage-collection).

## Multihost pipelines

In a multihost pipeline, each host pod maintains its own subdirectory inside
the shared bucket (`host0/`, `host1/`, …). The LSM tree reference files of all
hosts are stored at the bucket root. Each file belongs to one host: its name has
a new UUID in it, and a host refers only to the files that its own workers
wrote.

### Remote layout

```
storage-bucket/
├── owner.json                    # Pipeline that owns this checkpoint location
├── w0-[UUID].feldera             # LSM tree reference file (of one host)
├── w1-[UUID].feldera             # LSM tree reference file (of one host)
├── dependencies/                 # Per-checkpoint dependency manifests
│   ├── [UUID-host0-ckpt1].json
│   ├── [UUID-host1-ckpt1].json
│   └── ...
├── host0/
│   ├── checkpoints.feldera      # Checkpoint catalog for host 0
│   ├── [UUID-host0-ckpt1].zip   # Host 0 checkpoint data
│   └── ...
└── host1/
    ├── checkpoints.feldera      # Checkpoint catalog for host 1
    ├── [UUID-host1-ckpt1].zip   # Host 1 checkpoint data
    └── ...
```

### How sync works

The coordinator manages checkpoint sync for multihost pipelines. Before
triggering a sync, the coordinator selects the same logical step across all
host pods, ensuring their remote catalogs always represent a consistent
snapshot. Each pod then syncs its own subdirectory independently.

### How restore works

Before a multihost pipeline starts, the coordinator reads the catalogs of all
hosts and finds the newest checkpoint that all hosts published.  Then each host
pulls its own part of that checkpoint.  Thus all hosts restore the same
checkpoint, even if the hosts push a newer checkpoint during the pull, for
example when a standby pipeline is activated while the primary pipeline still
runs.  A host that has a checkpoint in local storage keeps it, as described in
[Checkpoint resolution priority](#checkpoint-resolution-priority).

If the hosts have no checkpoint in common in local storage, for example because
one host lost its storage, each host pulls from the bucket:

- If the bucket has a checkpoint that all hosts published, every host restores
  it.
- If it does not, the pipeline starts from scratch, or fails to start if
  `fail_if_no_checkpoint` is `true`.
- If the bucket cannot be read, the pipeline fails to start, and does not
  discard its state.

This behavior needs a pipeline runtime in which every host can pull a
checkpoint that the coordinator resolved.  With an older runtime, each host
finds the latest checkpoint in the bucket by itself, so the hosts can restore
different checkpoints.  Also, a pipeline that cannot read the bucket then
starts from scratch, unless `fail_if_no_checkpoint` is `true`.

:::important
The remote bucket must contain checkpoints written by a pipeline with the
**same number of hosts**. Restoring into a pipeline with a different host count
will cause the pipeline to fail.
:::

### Multihost garbage collection

At the end of each push, each host removes its own old checkpoints. It uses
the same retention settings (`retention_min_count` and `min_retention`) as a
single-host pipeline, applied to the checkpoints in its own `host{N}/`
directory. When a host removes a checkpoint, it also removes the files of that
checkpoint at the bucket root: its manifest in `dependencies/`, and the
`w*-[UUID].feldera` files that it refers to and that none of the checkpoints
that the host keeps refer to. Because the hosts do not share these files, the
bucket root does not grow without limit. The passes and the `gc_*` limits
work as for a single-host pipeline.

The older checkpoints that retention keeps are not yet useful for a restore,
because a multihost pipeline can restore only from the latest checkpoint (see
[Limitations](#limitations)).

A restore uses the newest checkpoint that all hosts published. If a push failed
on some hosts, this checkpoint can be older than the retention settings keep.
Each host keeps its part of this checkpoint, and all of its newer checkpoints,
whatever the retention settings are. If a host has not published a checkpoint
yet, or the hosts have no checkpoint in common, no host removes checkpoints.

### Limitations

- **`start_from_checkpoint` supports only `"latest"`** for multihost pipelines.
  Restoring from a specific checkpoint UUID is not supported.

## Buckets with server side encryption

If the bucket has server side encryption enabled, set the flag
[--s3-server-side-encryption](https://rclone.org/s3/#s3-server-side-encryption)
in the `flags` field.

Example:

```json
"sync": {
  "bucket": "BUCKET_NAME/DIRECTORY_NAME",
  "provider": "AWS",
  "start_from_checkpoint": "latest",
  "flags": ["--s3-server-side-encryption", "aws:kms"]
}
```

## Performance

Sync performance varies based on configuration and environment. The following
average speeds were observed in testing:

| Storage Type | Avg Upload Speed | Avg Download Speed | Avg Download Speed (Ignore Checksum) |
| ------------ | ---------------- | ------------------ | ------------------------------------ |
| GP3          | 650 MiB/s        | 650 MiB/s          | 850 MiB/s                            |
| GP2          | 125 MiB/s        | 125 MiB/s          | 250 MiB/s                            |
| NVMe         | 1.5 GiB/s        | 2.2 GiB/s          | 2.3 GiB/s                            |

- GP3 was configured with throughput of 1000 MB/s, and IOPS of 10,000.
- GP2 has a max throughput of 250 MB/s.
- Both GP2 and GP3 can briefly hit maximum download speeds of around 1 GiB/s, but performance drops off quickly.
- NVMe speeds were tested on an i4i.4xlarge instance type.
- Performance may improve by tuning sync parameters such as `transfers`, `checkers`, `upload_concurrency`, etc.
- Downloads already scale `transfers` and `checkers` to the memory that is free for the pipeline, up to 64 of each, and allow the download buffer to use up to half of that memory. Set `optimize_download_resources` to `false` to cap a download at the configured `transfers` and `checkers` instead, leaving memory for other work on the host.
