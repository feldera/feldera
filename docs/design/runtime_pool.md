# Shared runtime pool

## Summary

The runtime pool lets many single-worker DBSP circuits use one fixed set of
threads. A circuit does not start its own threads. The pool has N foreground
threads and M merger threads. All circuits share these threads.

Each circuit keeps its own state. This state is the circuit graph, the logical
clock, the storage namespace and the operator configuration. The pool does not
move a circuit to a different thread after registration.

## Background

Without a pool, each circuit has a dedicated `Runtime`. This runtime starts one
foreground thread for each worker. It also starts a Tokio runtime for the
background mergers. It makes its own buffer caches, slab allocators and RSS
monitor.

This is correct for a small number of large circuits. It is not efficient for a
large number of small circuits. For example, 10,000 single-worker circuits make
at least 10,000 foreground threads and more merger threads. Most of these
threads wait for most of the time. Each set of caches also uses memory.

The pool removes this cost. The number of threads and caches is a function of
the pool configuration. It is not a function of the number of circuits.

## Design

The pool is one parent `Runtime` with N foreground threads. Each foreground
thread is one physical worker. Each worker runs a loop that serves many
circuits.

![Each circuit runs on one fixed worker. All circuits share the mergers.](runtime_pool.svg)

A circuit stays on one worker. All circuits send their merge tasks to one shared
Tokio runtime.

### Placement

Registration selects the worker with the fewest registered circuits. The
circuit stays on that worker until removal. For each circuit, the logical worker
index is always 0 and the worker count is always 1. These values do not change
with the physical pool size.

### Scheduling

Each worker has a message channel and a FIFO ready queue. In each loop, the
worker reads a maximum of 64 messages. Then it runs one turn of the circuit at
the front of the queue. This limit prevents a high message rate from stopping
the steps.

The scheduling is cooperative. The worker does not interrupt a step. A slow step
holds the worker until the step is complete, also when it waits for I/O. Two
circuits on different workers can run at the same time. One circuit never runs
two commands at the same time.

### Context switch

Before each turn, the worker installs the context of the circuit on its thread.
The context is the circuit `Runtime`, worker index 0, the foreground buffer
cache and the slab pool. The worker keeps its own pool context: the parent
`Runtime` and its physical worker index. After the turn, the worker restores
this pool context.

The restore is necessary because the worker also does work between turns. It
reads messages, creates and removes circuits, and selects the next circuit.
This work does not belong to a circuit, thus it must use the pool context. The
restore also releases the reference to the circuit `Runtime`. The build and
the drop of a circuit use the same install and restore steps.

### Mergers

The pool has one Tokio runtime with M merger threads. All circuits send merge
tasks to this runtime. A Tokio task can move between threads, thus a merge task
cannot use the thread-local context. Each merge task uses task-local values
instead: the circuit `Runtime`, the worker index, the background buffer cache
and the slab pool.

Each circuit counts its active merge tasks. At removal, the worker waits until
this count is zero.

### Resources

| Resource | Owner |
| --- | --- |
| Foreground threads | Pool |
| Merger threads (one Tokio runtime) | Pool |
| Buffer caches | Pool, one foreground and background pair for each worker. The circuits on a worker share its pair. |
| Slab allocator | Pool, one for each worker |
| RSS monitor and memory pressure | Pool |
| Kill signal | Pool, with one child signal for each circuit |
| Circuit graph, logical clock and local executor | Circuit |
| Storage backend, namespace and directory lock | Circuit |
| Operator configuration | Circuit |

## Life cycle

### Registration

1. The caller calls `Runtime::init_circuit` with a `CircuitConfig` that contains
   the pool.
2. The pool validates the configuration. It rejects a configuration that is not
   supported (refer to [Limits](#limits-of-the-first-version)).
3. The pool selects the physical worker that has the fewest circuits. If two
   workers have the same count, the pool selects the lower index.
4. The pool makes a child `Runtime` for the circuit. This runtime points to the
   pool runtime and to the selected worker.
5. The pool sends a `Create` message to the worker. The worker builds the
   circuit graph on its own thread.
6. The caller gets a `DBSPHandle` and the input handles.

### Transactions

The handle sends a command to the circuit. Then it sends a `Wake` message to the
worker. The worker puts the circuit at the back of its ready queue. When the
circuit gets to the front, the worker runs one turn.

In one turn, the worker does one complete step or one administrative command. If
the transaction needs more steps, the worker puts the circuit at the back of the
queue again. When the commit is complete, the worker sends the response to the
handle.

Use `transaction_async()` to wait without a blocked thread. The synchronous
`transaction()` method is also available. Use `accumulate_output()` to read the
full delta of a transaction. One transaction can contain more than one step.

If the caller drops a transaction future, the work continues. The handle gets
the result of that transaction before it sends the next command.

### Removal

1. The caller drops the `DBSPHandle` or calls `kill()`.
2. The handle sends a `Remove` message to the worker.
3. The worker stops the circuit and drops its graph on the same thread.
4. The worker waits until all merger tasks of that circuit are complete. Then it
   clears the local store of the circuit.
5. The other circuits on the pool continue without interruption.

If the caller releases a handle on a pool thread, the pool does not wait for the
removal. A worker must not wait for its own queue.

### Shutdown

A call to `pool.shutdown()` stops all circuits and joins all threads. When the
last handle to the pool is released, the pool also shuts down. Each circuit
handle keeps a reference to the pool.

Shutdown is cooperative. An operator that does not return can prevent the
shutdown.

## Limits and failures

### Limits of the first version

- The pool accepts only single-host circuits with exactly one worker.
- Storage supports disk spill and compaction only. The pool rejects checkpoint,
  restore and bootstrap before it changes the circuit state.
- Set physical resources on `PoolConfig` only. The pool rejects per-circuit CPU
  pins, RSS limits, merger counts, cache budgets and allocator settings.
- Do not register a circuit or send a command from a thread of the same pool.
  The pool rejects this operation, because a worker must not wait for its own
  queue. Input handles are permitted.
- The low-level `Runtime::run` API cannot use a pool.
- The pool does not move circuits between workers. It has no priorities. It does
  not interrupt a step.

### Failures

| Failure | Result |
| --- | --- |
| Operator or scheduler returns an error | Only that circuit stops. The handle gets the original error. |
| Panic in a constructor | The whole pool stops. All callers that wait get an error. |
| Panic in a foreground operator | The whole pool stops. All callers that wait get an error. |
| Panic in a merger task | The whole pool stops. All callers that wait get an error. |
| Operator does not return | The worker stays blocked. Shutdown cannot complete. |

The pool does not try to recover from a panic. Make a new pool after a panic.

## API and configuration

```rust
use dbsp::{PoolConfig, Runtime, RuntimePool};
use dbsp::circuit::CircuitConfig;

let pool = RuntimePool::start(
    PoolConfig::with_threads(8)
        .with_merger_threads(4)
        .with_cache_mib(256),
)?;
let config = CircuitConfig::with_workers(1).with_runtime_pool(pool.clone());
let (mut query, input) = Runtime::init_circuit(config, |circuit| {
    let (stream, input) = circuit.add_input_zset::<u64>();
    stream.distinct().accumulate_output();
    Ok(input)
})?;
input.push(42, 1);
query.transaction_async().await?;
```

| `PoolConfig` method | Sets | Default |
| --- | --- | --- |
| `with_threads(n)` | Number of foreground threads (physical workers) | Required, must be more than 0 |
| `with_merger_threads(m)` | Number of shared merger threads | Same as `n`. Must be more than 0 and not more than 65,535 |
| `with_cache_mib(mib)` | Total buffer-cache budget for all workers, in MiB | 256 |
| `with_max_rss_bytes(bytes)` | RSS limit for the shared memory-pressure monitor | No limit |
| `with_pin_cpus(cpus)` | CPU pins for the foreground and merger threads | No pins |

The cache budget does not limit operator state, queued input or spill files.
Storage location, compression and spill thresholds stay in
`CircuitStorageConfig` for each circuit.

`RuntimePool::stats()` gives the number of circuits and the thread counts. It
also gives the number of completed steps, the total queue time and the total
execution time.
