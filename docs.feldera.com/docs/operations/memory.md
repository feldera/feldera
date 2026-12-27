# Memory Usage

Feldera pipelines store most of their state in persistent storage (enabled by default).
To achieve high performance, pipelines use available physical memory to cache recently or
frequently accessed state and to accelerate index lookups.

For optimal performance, the system aims to fully utilize available memory without exceeding
it. This behavior is controlled by the `max_rss` setting in the pipeline [Runtime configuration].
When configured, the pipeline dynamically applies *backpressure* to the storage layer, flushing
in-memory state to disk more aggressively as memory usage approaches the limit.

If `memory_max` is also set in the `resources` section of [Runtime configuration], the
pipeline uses the smaller of the two as its memory cap. If only `memory_max` is set, the
pipeline uses it. We **strongly recommend** setting at least one of these parameters to
prevent out-of-memory failures.

On single-host deployments (for example, in Docker), if neither
parameter is set, `resources.memory_max` is set to the smaller
value of host memory size, and container memory limit.  In a
multi-host deployment each pipeline process that finds neither
parameter set derives `resources.memory_max` from its own host's
available memory at startup.

In every case, the pipeline caps its memory limit at the memory
available to it, which is the host's memory or the container's memory
limit, whichever is smaller.  The pipeline rechecks this every second,
so if the container's memory limit is lowered while the pipeline runs,
the pipeline adjusts its limit to match.  On a single host, if neither
`max_rss` nor `memory_max` is set, raising the container's memory limit
takes effect only after the pipeline starts again.

When [a running pipeline is resized](/pipelines/configuration#resizing-a-running-pipeline),
its memory limit becomes the smaller of `max_rss` and the new
`resources.memory_max`.

The pipeline reports its current memory pressure level (`low`,
`moderate`, `high`, or `critical`) via the
[`memory_pressure` metric](/operations/metrics), and its memory limit
via the [`max_rss_bytes` metric](/operations/metrics). High or critical
pressure indicates that memory usage is nearing the limit and may
result in significant performance degradation. In such cases,
increasing available memory is recommended.

## Pipeline memory breakdown

This section breaks down pipelines' memory usage in more detail.

- **Input** records ingested by connectors, but not yet processed by
  the circuit.

  The maximum queue length is controlled by the per-connector
  [`max_queued_records`] and [`max_queued_size`] properties.  These
  should be large enough to hide the latency of communication, but
  small enough to avoid wasting memory.  The defaults of 1,000,000
  records and 1,000,000,000 bytes limit the memory used by a connector
  to 1 GB.

  The web console shows the total number of records buffered across
  all connectors, which is also exposed as the
  [`records_input_buffered`] metric.  The number of bytes buffered is
  exposed as [`records_input_buffered_bytes`].  The web console also
  show the number of records and bytes buffered by individual connectors,
  which are also exposed as [`input_connector_buffered_records`] and
  [`input_connector_buffered_records_bytes`], respectively.

  Some input connectors can use substantial additional memory, beyond
  that needed to buffer records, for their internal operations.  This
  is particularly true of the [Kafka input connector].  These
  connectors report their additional memory use as
  [`input_connector_extra_memory_bytes`].

  [`max_queued_records`]: /connectors#max_queued_records
  [`max_queued_size`]: /connectors#max_queued_bytes
  [Kafka input connector]: /connectors/sources/kafka.md
  [`records_input_buffered`]: metrics.md#records_input_buffered
  [`records_input_buffered_bytes`]: metrics.md#records_input_buffered_bytes
  [`input_connector_buffered_records`]: metrics.md#input_connector_buffered_records
  [`input_connector_buffered_records_bytes`]: metrics.md#input_connector_buffered_records_bytes
  [`input_connector_extra_memory_bytes`]: metrics.md#input_connector_extra_memory_bytes

- **Output** records produced by the circuit, but not yet processed by
  connectors.  Output records can be in memory or on storage.

  As for input connectors, [`max_queued_records`] limits the maximum
  number of records buffered.  This should be large enough to avoid
  stalling the pipeline.  The value applies to output records whether
  in memory or on storage.  The default is 1,000,000.

  [`max_queued_size`] is not yet implemented for output connectors.

  The number of batches of buffered output records is exposed as
  [`output_buffered_batches`], but since each batch contains a
  variable number of records, this does not directly relate to memory
  use.  The number of records buffered by individual connectors are
  exposed as [`output_connector_buffered_records`].

  [`output_buffered_batches`]: metrics.md#output_buffered_batches
  [`output_connector_buffered_records`]: metrics.md#output_connector_buffered_records

- **Cache of index batches on storage**.  When a merge flushes an
  index batch to storage, it can later be cached in memory.  A
  pipeline's memory usage is mostly independent of the size of its
  state, so that a pipeline can have a 1 TB storage footprint, but
  only use a few GB or RAM.

  The maximum size of the cache can be configured with `cache_size`
  under `storage` in the pipeline [Runtime configuration].  The
  default is 512 MiB per worker, or 4 GiB for the default 8-worker
  configuration.  The default is usually a good choice unless a large
  number of workers would make it too large for the available memory.

  The current and maximum size of the cache are exposed as metrics
  [`storage_cache_usage_bytes`] and
  [`storage_cache_usage_limit_bytes_total`], respectively.

  [`storage_cache_usage_bytes`]: metrics.md#storage_cache_usage_bytes
  [`storage_cache_usage_limit_bytes_total`]: metrics.md#storage_cache_usage_limit_bytes_total

  [Runtime configuration]: /pipelines/configuration#runtime-configuration

- **Bloom filters** for batches on storage.  By default, these use
  approximately 19 bits of memory per key on storage (about 2.2 MiB
  per million keys).  Bloom filters stay in memory, rather than being
  part of the cache, so they can become a large cost when many records
  are in storage.

  The amount of memory used by Bloom filters is visible in circuit
  profiles.

  The number of bits per key can be tuned by setting
  `bloom_false_positive_rate` in `storage` in the pipeline [Runtime
  configuration].  Typical false-positive rates and their memory costs:

  | False-positive rate | Bits per key |
  |---------------------|--------------|
  | 0.1                 | 4.8          |
  | 0.01                | 9.6          |
  | 0.001               | 14.4         |
  | 0.0001 (default)    | 19.2         |

  Setting `bloom_false_positive_rate` to 0.0 (or any value outside
  the range (0, 1)) disables Bloom filters entirely.  Reducing the
  number of bits per key, or disabling Bloom filters, can reduce
  performance.

  A rate between two of the values above rounds to the nearest one in
  log space, so 5e-4 rounds to 1e-3 rather than to 1e-4.

  The rate applies to filters already on storage as well as to filters
  as they are written.  Lowering it and restarting a pipeline sheds
  Bloom filter memory immediately, without rewriting any batches, and
  raising it again restores the accuracy those batches were written
  with.

  Raising the rate past the rate a batch was written at is a no-op for
  that batch, which has no more accuracy to give.  Batches written
  afterwards, including the ones background merges produce, are written
  at the new rate, so a pipeline that keeps ingesting converges on it.

  Experimental: set `adaptive_bloom_filter` to `true` in `dev_tweaks`
  in the pipeline [Runtime configuration] to use adaptive Bloom
  filters.  Adaptive Bloom filters evict and restore Bloom filters
  while the pipeline runs, without a restart.  This setting is off by
  default.

  With this setting on, the pipeline evicts parts of large Bloom
  filters from memory at high memory pressure.  An evicted filter uses
  less memory, but its false-positive rate is higher, so more lookups
  read storage.  When pressure is low again, the pipeline restores the
  evicted parts from storage, and the false-positive rate goes back
  down.

  The `bloom_filter_max_modules` metric shows how much the pipeline
  evicts, as one value for all large filters.  A lower value means
  that more is evicted.  The pipeline reports it only when this
  setting is on.

- **Index batches in memory**.  The pipeline’s internal state is maintained as
  a set of indexes that are continuously updated as new data is processed. Updates
  are first accumulated in in-memory batches, which are then merged into larger
  batches in the background.

  When storage is enabled (the default), batches exceeding a configured size are written
  to persistent storage. The minimum batch size for spilling to disk is controlled by the
  `min_spill_size` parameter under `storage` in the pipeline [Runtime configuration].
  The default value is 10 MiB, which is typically a good balance. Lowering this value can
  reduce memory usage, but may negatively impact performance.

  In addition, users can bound the pipeline’s memory usage via the
  `max_rss` option described above. As memory consumption approaches this
  limit, the pipeline increasingly flushes index batches to storage to stay within the
  configured bound.

  Note that this backpressure mechanism only applies to memory used by state
  indexes and in-flight batches (see below). Other components—input/output buffers,
  Bloom filters, and caches—must be managed using the separate controls described above.

- **In-flight batches**.  As the pipeline processes a particular
  collection of input batches, it passes batches of data from one
  operator to another.  Several data batches can be in flight at any
  given time.  The number and size of these batches depends on the
  data, the number of records passed in by the input connectors, the
  SQL program, the query plan generated by Feldera's SQL compiler, and
  how Feldera schedules execution of the query plan.  Most data
  batches only live as long as it takes for them to be processed by an
  operator; they may be transformed into part of the operator's
  output, or be added to an index (see below), or be passed to an
  output connector, or simply be discarded.

  Since in-flight batches are transient, and because the pipeline
  internally breaks large batches into smaller batches, they do not
  usually become a memory problem.  If they do, one may reduce
  [`max_batch_size`] for input connectors, limiting the size of input
  batches.  Another approach is to set `min_step_spill_size` in
  `storage` in the pipeline [Runtime configuration], to force
  in-flight batches to storage, although this is likely to reduce
  performance.

  [`max_batch_size`]: /connectors#max_batch_size

## Summary of pipeline's memory usage

| Component | Description | Metrics | Control knobs |
| --- | --- | --- | --- |
| Input buffering | Records ingested by input connectors but not yet processed by the circuit. | [`records_input_buffered`], [`records_input_buffered_bytes`], [`input_connector_buffered_records`], [`input_connector_buffered_records_bytes`], [`input_connector_extra_memory_bytes`] | Connector [`max_queued_records`], [`max_queued_size`] |
| Output buffering | Records produced by the circuit but not yet consumed by output connectors; can be buffered in memory or storage. | [`output_buffered_batches`], [`output_connector_buffered_records`] | Connector [`max_queued_records`] |
| Index batches in memory | Index batches kept in memory before background merges and eventual flush to storage. |  | Runtime config `storage.min_spill_size`, [`max_rss`](#max_rss) |
| Storage cache | In-memory cache of index batches stored on disk; decouples working memory from total state size. | [`storage_cache_usage_bytes`], [`storage_cache_usage_limit_bytes_total`] | Runtime config `storage.cache_size` |
| Bloom filters | In-memory bloom filters for batches on storage; can become significant at large state sizes. | Visible in circuit profiles. | Runtime config `storage.bloom_false_positive_rate`; experimental `dev_tweaks.adaptive_bloom_filter` |
| In-flight batches | Transient batches moving between operators during execution; usually short-lived but workload-dependent. |  | Connector [`max_batch_size`], runtime config `storage.min_step_spill_size` |


<!-- ## Configuring available memory

When using Feldera Enterprise in the Kubernetes environment, the amount of memory available to
the pipeline can be configured via the [`values.yaml` file](/get-started/enterprise/helm-guide)
or via the `resources` section in the pipeline config, e.g.:

```json
"resources": {
    "memory_min": "32G",
    "memory_max": "32G"
}
```
 -->
<!-- ## Bounding pipeline's memory footprint `max_rss`
<a id="max_rss"></a>

Memory not used for input/output buffers, Bloom filters, and caches is available for temporary storage
of the pipeline’s state indexes and in-flight batches. For optimal performance, the system aims to utilize
as much of this memory as possible without exceeding available capacity.

This behavior is controlled via the `max_rss` setting in the pipeline [Runtime configuration]. When set,
the pipeline dynamically applies *backpressure* to the storage layer, flushing in-memory batches to disk more
aggressively as memory usage approaches the configured limit.

If `resources.memory_max` is also set, the pipeline uses the
smaller of the two as its memory cap. If only `resources.memory_max`
is set, the pipeline uses it. We **strongly recommend** configuring at least one of these settings to avoid
out-of-memory failures.

Note that the backpressure mechanism described here only applies to memory used by state indexes and in-flight
batches. Other components—input/output buffers, Bloom filters, and caches—must be managed using the separate
controls described above.

When either `max_rss` or `resources.memory_max` is configured, the pipeline exposes its current memory
pressure level (low, moderate, high, or critical) via the [`memory_pressure` metric](/operations/metrics). High
or critical pressure indicates that memory usage is approaching the configured limit and may lead to significant
performance degradation. In such cases, we recommend increasing the available memory. -->

## Advanced Usage

### jemalloc Configuration

You can fine-tune jemalloc with the `MALLOC_CONF` environment variable.
Possible values are documented in the
[jemalloc reference](https://jemalloc.net/jemalloc.3.html#tuning).

Feldera sets default `MALLOC_CONF` values to collect heap profile data:
`prof:true,prof_active:true,lg_prof_sample:19`.
When setting custom configuration, preserve these defaults and add your
own options.

Environment variables can be overridden by setting them in the pipeline runtime configuration in `env`:

```json
// ...
"env": {
  "MALLOC_CONF": "prof:true,prof_active:true,lg_prof_sample:19,background_thread:true,stats_print:true"
}
// ...
```

Some environment variable names are reserved and cannot be overridden through
`runtime_config.env` (for example names in the `FELDERA_`, `KUBERNETES_`,
`TOKIO_`, `BASH_FUNC_` and `LD_` namespaces, control variables such as
`RUST_LOG`, and variables that change how the shell or the C library start the
pipeline, such as `BASH_ENV` and `PATH`).

Python SDK example:

```python
from feldera import PipelineBuilder
from feldera.runtime_config import RuntimeConfig

pipeline = PipelineBuilder(
    client,
    name="my-pipeline",
    sql="CREATE TABLE t(i INT);",
    runtime_config=RuntimeConfig(
        env={
            "MALLOC_CONF": "prof:true,prof_active:true,lg_prof_sample:19,background_thread:true,stats_print:true"
        }
    ),
).create_or_replace()
```
