# Shared runtime pool

## Summary

The runtime pool lets many single-worker DBSP circuits use one fixed set of
threads. A circuit does not start its own threads or its own local Tokio
runtime. The pool has N foreground threads and M merger threads. All circuits
share these threads.

Each circuit keeps its own state. This state is the circuit graph, the logical
clock, the storage namespace, the operator configuration, and its wait-time
counters. The pool does not move a circuit to a different thread after
registration.

## Background

Without a pool, each circuit has a dedicated `Runtime`. This runtime starts one
foreground thread for each worker. It also starts one local Tokio runtime for
each worker and one Tokio runtime for the background mergers. It makes its own
buffer caches, slab allocators, manager for adaptive Bloom filters, and RSS
monitor.

This works for a small number of large circuits. It is not efficient for a
large number of small circuits. For example, 10,000 single-worker circuits make
at least 10,000 foreground threads, 10,000 local Tokio runtimes, and more
merger threads. Most of these threads wait for most of the time. Each set of
caches also uses memory.

The pool removes this cost. The number of threads, Tokio runtimes, and caches
depends on the pool configuration. It does not depend on the number of
circuits.

## Design

The pool owns one root `Runtime` and N foreground threads. The root runtime
holds the shared physical resources: the merger Tokio runtime, the buffer
caches, and the slab allocators. It also holds the RSS monitor, the manager for
adaptive Bloom filters, the shared panic state, and the root kill signal. A
dedicated circuit owns its own `Runtime`. A pooled circuit gets a lightweight
`Runtime` that points to the pool's root `Runtime` and stores its assigned
physical worker index, delegating shared resources and deriving a child kill
signal from the pool.

Each foreground thread is one physical worker that runs a loop serving many
circuits. Each worker owns one lightweight `current_thread` Tokio runtime (no
extra OS thread, no I/O or timer driver) to drive DBSP's async circuit
scheduler inline on that thread.

![Each circuit runs on one fixed worker. All circuits share the mergers.](runtime_pool.svg)

A circuit stays on one worker. All circuits send their merge tasks to one shared
Tokio runtime.

### Placement

Registration selects the worker with the fewest registered circuits. If two
workers have the same count, registration selects the worker with the lower
total run time. If two workers still tie, registration selects the lower index.
The circuit stays on that worker until removal. For each circuit, the logical
worker index is always 0 and the worker count is always 1. These values do not
change with the physical pool size.

### Scheduling

Each worker has a message channel and a FIFO ready queue. In each loop, the
worker reads a maximum of 64 wake messages. It also handles at most one message
that creates or removes a circuit. Before the worker builds a circuit, it reads
the kill signal so that shutdown does not build queued circuits. Then the
worker runs one turn of the circuit at the front of the ready queue. This limit
stops a high message rate or many control messages from starving circuit steps.

An idle worker blocks on its message channel. When a message arrives, when the
pool shuts down, or when a panic stops the pool, the worker wakes. An idle
worker does not wake on a periodic timer.

The scheduling is cooperative (the worker waits until a step finishes). The
worker does not interrupt a step. A slow step holds the worker until the step
finishes. This includes time spent on I/O or merge backpressure. Two circuits
on different workers can run at the same time. One circuit never runs two
commands at the same time.

### Context switch

DBSP operators, storage, allocators, profiling guards, and the panic hook do
not take a context parameter; they read ambient thread-local state instead
(assuming one circuit per thread). To let many circuits share one thread
without modifying that code, the worker swaps those thread-locals to the active
circuit before each turn: the circuit `Runtime`, logical worker index 0, the
thread type (`Foreground`, which distinguishes worker threads from background
merger threads for stats, worker lookup, and panic slots), the foreground
buffer cache, the slab pool, and `RuntimeIdle` (the wait-time counter of the
circuit).

All circuits on a worker share its local Tokio runtime. The park and unpark
hooks of that Tokio runtime read the active thread-local `RuntimeIdle`. As a
result, the pool charges both async park time and blocking storage system calls
to the active circuit. After the turn, the worker restores its own pool
context.

The restore is necessary because the worker also does work between turns. It
reads messages, creates and removes circuits, and selects the next circuit.
This work does not belong to a circuit, thus it must use the pool context. The
restore also releases the references to the circuit `Runtime` and
`RuntimeIdle`. The build and the drop of a circuit use the same install and
restore steps.

### Mergers

The pool has one Tokio runtime with M merger threads. All circuits send merge
tasks to this runtime. A Tokio task can move between threads, thus a merge task
cannot use the thread-local context. Each merge task uses task-local values
instead: the circuit `Runtime`, the worker index, the background buffer cache,
and the slab pool.

Each merge task watches the cancellation token of its circuit along with slot
and memory-pressure notifications. It also reads the kill signal between merge
steps. When a circuit or the pool stops, its merge tasks exit without waiting
for the shared Tokio runtime to shut down.

Each circuit counts its active merge tasks. At removal, cleanup waits until
this count is zero outside the foreground worker thread. Removal of one circuit
does not stall other circuits on the same worker.

### Resources

| Resource                                                                    | Owner                                                                                              |
| --------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Foreground threads                                                          | Pool                                                                                               |
| Local `current_thread` Tokio runtime (no extra thread, no I/O/timer driver) | Pool, one for each foreground worker                                                               |
| Merger threads (one Tokio runtime)                                          | Pool                                                                                               |
| Buffer caches                                                               | Pool, one foreground and background pair for each worker. The circuits on a worker share its pair. |
| Slab allocator                                                              | Pool, one for each worker                                                                          |
| RSS monitor, memory pressure, and manager for adaptive Bloom filters        | Pool                                                                                               |
| Panic state (panic info, panic signal, and panic token)                     | Pool                                                                                               |
| Kill signal                                                                 | Pool, with one child signal for each circuit                                                       |
| Circuit graph, logical clock, and `RuntimeIdle`                             | Circuit                                                                                            |
| Storage backend, namespace, directory lock, and auxiliary threads           | Circuit                                                                                            |
| Operator configuration                                                      | Circuit                                                                                            |

## Life cycle

### Registration

1. The caller calls `pool.init_circuit(config, constructor)` with a single-worker
   `CircuitConfig`.
2. The pool makes sure that the configuration is valid. It rejects an
   unsupported configuration (refer to [Limits](#limits-of-the-first-version)).
3. The pool selects the physical worker with the fewest circuits. It breaks ties
   by lower total run time, and then by lower index.
4. The pool makes a circuit `Runtime` attached to the pool's root `Runtime` and
   the selected physical worker.
5. The pool sends a `Create` message to the worker. The worker builds the
   circuit graph on its own thread with the local Tokio runtime of the worker.
6. The caller gets a `DBSPAsyncHandle` and the input handles.

### Commands and transactions

Pooled circuits are controlled through `DBSPAsyncHandle`, where each command
carries a per-command oneshot reply channel. The handle sends the command to
the circuit and wakes the worker. The worker puts the circuit at the back of
its ready queue. When the circuit gets to the front, the worker runs one turn.

In one turn, the worker runs one full step or one administrative command. For
`Transaction`, the first turn starts the transaction, starts the commit, and
runs the first step. If the transaction requires more steps, the worker puts
the circuit at the back of the ready queue again. When the command finishes,
the worker sends the reply on the command's oneshot reply channel.

Use `DBSPAsyncHandle` methods such as `transaction().await` and
`retrieve_profile().await` to wait without a blocked thread. Use
`accumulate_output()` to read the full delta of a transaction. One transaction
can contain more than one step.

If the caller drops a `DBSPAsyncHandle` command future, the submitted work
continues. When it finishes, the worker discards the reply on the closed
oneshot channel without blocking or corrupting later commands. Commands execute
in FIFO order on each worker, so subsequent commands naturally run after any
dropped command finishes.

For a pooled circuit, `runtime_elapsed()` counts step and transaction run time
on the foreground worker, multiplied by 2 to account for background merger
work, mirroring the dedicated handle's foreground-plus-background factor.
It does not count queue wait time or administrative commands.

This value may be inaccurate: merger threads are shared across the pool, so
the merger share is an estimate, not measured merger time. It overstates merger
work for circuits that merge little and understates it for merge-heavy
circuits.

### Removal

1. The caller drops the `DBSPAsyncHandle` or calls `kill()`.
2. The handle stops the circuit. Stopping the circuit raises its child kill
   signal, cancels its merger tasks, and wakes its auxiliary threads. Then the
   handle sends a `Remove` message to the worker.
3. The worker removes the circuit and drops its graph on the worker thread.
   Even if `clock_end` panics, `CircuitHandle::drop` breaks the `Rc` cycles of
   the circuit.
4. Outside the worker thread, removal waits until all merger tasks of that
   circuit exit. Then it joins the auxiliary threads and clears the local store.
5. The other circuits on the pool continue without interruption.

If the caller releases a handle on a pool thread, the pool does not wait
synchronously for removal. The worker drops the circuit graph on its next turn
and moves merger, auxiliary thread, and local store cleanup to a background
task. As a result, a worker thread never blocks on its own queue.

### Shutdown

A call to `pool.shutdown()` stops all circuits, wakes all workers, and joins
all foreground threads, auxiliary threads, and the shared merger Tokio runtime.
It returns `Result<(), Error>`. If a caller calls `pool.shutdown()` from a
thread of the same pool, it returns `UnsupportedPoolOperation`. Calls after the
first shutdown return `Ok(())`. When the last handle to the pool is released,
the pool also shuts down. Each circuit handle keeps a reference to the pool.

Shutdown is cooperative. An operator that does not return can prevent the
shutdown.

## Limits and failures

### Limits of the first version

- The pool accepts only single-host circuits with one worker.
- Storage supports disk spill and compaction only. The pool rejects
  `Mode::Persistent`, checkpoint, restore, and bootstrap before it changes the
  circuit state.
- Set physical resources on `PoolConfig` only. The pool rejects per-circuit CPU
  pins, RSS limits, reserved memory, merger counts, cache budgets, buffer-cache
  strategies, allocator configuration, and adaptive Bloom filter flags.
- Do not register a circuit or send a command from a thread of the same pool.
  The pool rejects this operation because a worker must not wait for its own
  queue. Input handles are permitted.
- The low-level `Runtime::run` API cannot use a pool.
- The pool does not move circuits between workers. It has no priorities. It does
  not interrupt a step.

### Failures

| Failure                                | Result                                                                           |
| -------------------------------------- | -------------------------------------------------------------------------------- |
| Operator or scheduler returns an error | Only that circuit stops. The handle gets the original error.                     |
| Panic in a constructor                 | The whole pool stops. The caller and all waiting peer callers get `WorkerPanic`. |
| Panic in a foreground operator         | The whole pool stops. All callers that wait get `WorkerPanic`.                   |
| Panic in a merger task                 | The whole pool stops. All callers that wait get `WorkerPanic`.                   |
| Operator does not return               | The worker stays blocked. Shutdown cannot finish.                                |

The shared panic state records the first panic for each slot before it raises
the panic signal and cancels the panic token. As a result, waiters always see
the panic info and secondary teardown panics cannot overwrite it.

The pool does not try to recover from a panic. Make a new pool after a panic.

## API and configuration

```rust
use dbsp::{PoolConfig, RuntimePool};
use dbsp::circuit::CircuitConfig;

let pool = RuntimePool::start(
    PoolConfig::with_threads(8)
        .with_merger_threads(4)
        .with_cache_mib(256),
)?;
let config = CircuitConfig::with_workers(1);
let (mut query, input) = pool.init_circuit(config, |circuit| {
    let (stream, input) = circuit.add_input_zset::<u64>();
    stream.distinct().accumulate_output();
    Ok(input)
})?;
input.push(42, 1);
query.transaction().await?;
```

| `PoolConfig` method                               | Sets                                                      | Default                                                   |
| ------------------------------------------------- | --------------------------------------------------------- | --------------------------------------------------------- |
| `with_threads(n)`                                 | Number of foreground threads (physical workers)           | Required, must be more than 0                             |
| `with_merger_threads(m)`                          | Number of shared merger threads                           | Same as `n`. Must be more than 0 and not more than 65,535 |
| `with_cache_mib(mib)`                             | Total buffer-cache budget for all workers, in MiB         | 256                                                       |
| `with_max_rss_bytes(bytes)`                       | RSS limit for the shared memory-pressure monitor          | No limit                                                  |
| `with_reserved_memory_bytes(bytes)`               | Memory reserved outside DBSP for the RSS limit            | 0                                                         |
| `with_pin_cpus(cpus)`                             | CPU pins for the foreground and merger threads            | No pins                                                   |
| `with_buffer_cache_strategy(strategy)`            | Buffer-cache eviction strategy (`s3_fifo` or `lru`)       | Default `DevTweaks` strategy                              |
| `with_buffer_max_buckets(buckets)`                | Maximum shard buckets for sharded buffer caches           | Default `DevTweaks` value                                 |
| `with_buffer_cache_allocation_strategy(strategy)` | Assignment of caches to foreground and background threads | Default `DevTweaks` value                                 |
| `with_fbuf_slab_size_per_class(size)`             | Target retained size for each `FBuf` slab size class      | Default `DevTweaks` value                                 |
| `with_adaptive_bloom_filter(enabled)`             | Flag for the shared manager for adaptive Bloom filters    | `false`                                                   |

The cache budget does not limit operator state, queued input, or spill files.
Storage location, compression, and spill thresholds stay in
`CircuitStorageConfig` for each circuit.

`RuntimePool::stats()` gives the number of circuits and the thread counts. It
also gives the number of finished steps, the total queue time, and the total
run time.

## Follow-up

### Unifying the two `Runtime` roles

Today, `dbsp::Runtime` (`RuntimeInner`) serves two different roles inside a
pool:

- The **pool's root `Runtime`** owns the shared physical resources (worker
  threads, merger Tokio runtime, buffer caches, slab allocators, RSS monitor,
  adaptive Bloom filter manager, panic state, and root kill signal).
- Each **pooled circuit's `Runtime`** owns per-circuit state (layout, storage,
  local store, auxiliary threads, child kill signal) and forwards shared
  resource access to the root `Runtime` via `pool: PoolRole`,
  leaving unused placeholder fields for the shared resources on each child
  instance.

Keeping both roles on the same `RuntimeInner` struct is an intentional tradeoff
to stay close to upstream `feldera/dbsp` and minimize rebase conflicts in a
fork. At some point—especially if this design is upstreamed—these two roles
should be unified into one cleaner ownership model by extracting the shared
physical resources out of `RuntimeInner` (for example into an `Arc<SharedResources>`
owned privately by a dedicated circuit and shared by a pool), removing the
unused fields and per-accessor forwarding branches.

### Per-circuit panic isolation

Today, a panic in a circuit constructor, a foreground operator, or a background
merger task stops the entire pool and fails all peer circuits with
`WorkerPanic`. As a follow-up, panics in these paths should fail and tear down
only the affected circuit while keeping peer circuits running. Doing this safely
requires per-circuit panic reporting/tokens and ensuring that an unwind inside
one circuit cannot poison shared pool state (buffer caches, slab allocators,
the adaptive Bloom filter manager, or the worker's shared local Tokio runtime).

### Detecting and handling hung operators

Today, scheduling and shutdown are strictly cooperative: an operator that never
returns wedges its foreground worker indefinitely, stalling all peer circuits on
that worker and preventing `pool.shutdown()` from finishing. Detecting a hung
turn (for example, via a watchdog that tracks step duration) is straightforward,
but recovering from one is difficult: Rust cannot safely terminate a thread
mid-execution, and peer circuits on that worker hold non-`Send` `Rc` state that
cannot be migrated to another thread while the worker is stuck.
