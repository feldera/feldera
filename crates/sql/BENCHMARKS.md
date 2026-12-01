# Compiler boundary measurements

These experiments compare direct Java compilation with compiler stages split
across Java and Rust. P3 requires hybrid p95 latency of at most 1.2× direct
Java p95 on representative workloads.

## Standalone classic Rust code generation

Build the compiler and emit a DBSP circuit with typed input and output handles.
The single `sql2dbsp` process parses and binds the SQL, lowers its relational
plan, optimizes the in-memory circuit and writes Rust source to standard output.

```sh
cargo build --locked --release -p sql2dbsp
target/release/sql2dbsp --emit-rust-handles ../WORKER.sql > circuit.rs
```

To time that process, give the benchmark an unused output directory. It keeps
each generated source file, compiler log, artifact digest, elapsed time and
peak compiler-process RSS in bytes.
For a first run of a large program use one sample to check the artifact size
before choosing a repetition count.

```sh
python3 crates/sql/scripts/benchmark_rust_handles.py ../WORKER.sql \
    .bench-results/worker-source --warmups 0 --samples 1
```

The harness requests incremental circuits from both compilers. Add
`--classpath "$CLASSPATH"` to include direct Java. Add
`--build-target /path/to/cargo-cache` to warm the
shared runtime dependencies and link a fresh release executable for each
sample. SQL-defined functions are part of the generated source. Supply
`--udf /path/to/udf.rs` when linking a program that declares external
functions. Pass `--udf-toml /path/to/udf.toml` if they declare Cargo dependencies.
The handles benchmark resolves these dependencies before the timed builds.
Their required Rust signatures are available with
`sql2dbsp --emit-udf-stubs FILE`.

The source and linked-cycle measurements cover the classic typed-handle API.
Java uses its classic optimizer schedule. The standalone Rust path resolves
recursion, prunes unused operators, incrementalizes the graph, and lowers
expressions and aggregates. The two schedules can produce different DBSP
graphs and different amounts of work for rustc.
The executable constructs a circuit when run. The linked-cycle timer starts
at compiler launch and stops when Cargo exits after linking. The benchmark
hashes the generated source after that interval. The hybrid and Gen-2
comparisons below use separate compiler paths.

To verify a linked pair, supply a Rust main that uses `sql_pipeline::circuit`
and prints deterministic observations. The harness executes both binaries
outside the timed interval, retains their stdout and stderr, and fails on a
nonzero exit, empty stdout or differing outputs. The grouped-sum fixture
checks every signed output row and the error stream across four transactions.

```sh
python3 crates/sql/scripts/benchmark_rust_handles.py \
    crates/sql/sql2dbsp/tests/replay/grouped_sum.sql /tmp/grouped-sum-trial \
    --replay crates/sql/sql2dbsp/tests/replay/grouped_sum.rs \
    --classpath "$CLASSPATH" --build-target /path/to/cargo-cache --samples 1 --warmups 0
```

For an expensive input, `benchmark_bound_gen2.py --single-pair` runs one
measured pair with no warmups. Use `--deadline-seconds` to set the supervisor
deadline for `--supervised`. The classic `--pipeline-profile` build accepts
`--udf FILE` with `--classic-build-target` and installs it in both workspaces'
globals crates before invoking Cargo.

To benchmark the pipeline manager's multi-crate output against standalone Rust,
use a connector replay with expected insert and delete updates. Both executables
must produce the expected updates. The harness also compares public schemas and
the resolved runtime dependencies.

```sh
python3 crates/sql/scripts/benchmark_pipeline_workspace.py "$SQL" "$RESULTS" \
    --driver target/release/sql2dbsp --classpath "$CLASSPATH" \
    --udf "$UDF_DIR/udf.rs" --udf-toml "$UDF_DIR/udf.toml" \
    --build-target "$CARGO_CACHE" --replay "$REPLAY"
```

Set `UDF_DIR` to the directory containing the workload's `udf.rs` and
`udf.toml` from the same revision as the SQL. The benchmark records the
SHA-256 of each input in the local run's `profile.json`.

Each side saves compiler wall time and peak RSS in `sql-timing.json` before
starting Cargo. `cargo-timing.json` records each completed Cargo invocation,
including its exit status. With separate final-link flags, Cargo builds the
server and its transitive dependencies together. If any generated libraries
are outside that dependency graph, a second invocation builds those packages.

Both classic compilers write a diagnostic report during the measured SQL
compilation. The harness compares the diagnostics, including source positions
and snippets, after the builds finish.

For a classic pair, `plan-comparison.json` records both physical operator
histograms, recursive circuit counts, missing persistent IDs and the first
difference between the profiler reports. It also counts streams with matching
operator kinds and persistent IDs across both graphs, including recursive
bodies. This count is independent of stream numbering. Add `--require-matching-dataflow`
when the experiment requires identical plans, stream IDs and SQL origins.
The build receipts give the generated crate counts and linked executable sizes.
After the timed link, the harness counts Rust files in those crates' source
directories, including the installed UDFs. It records their total bytes,
the largest Rust file in bytes, and the size of any embedded `wiring.bin`.
These measurements show how much source each code generator supplies to rustc.

On the 64 GB Apple Silicon host, Apple's linker crashed while placing branch
islands in the 982-crate WORKER build. LLVM's Mach-O linker linked the same
rustc objects. Stripping local symbols and hiding Rust's mangled symbols kept
the executable within Mach-O's 32-bit file offsets. The signed executable was
3,292,648,064 bytes. This was a recovery of the final link and does not supply
a fresh SQL-to-executable timing.

To use that linker in a fresh paired run, export an SDK that the selected LLVM
version can read. Rust 1.99's linker worked with the installed macOS 26.5 SDK.
For the Java-generated WORKER server, the linker also needed identical-code
folding and string tail merging to keep file offsets representable. The replay
used a 128 MiB worker stack to construct the generated circuit. The following
settings apply to both sides of a paired build. The libraries use the release
profile and the final server crate uses optimization level zero.

```sh
export SDKROOT="$(xcrun --sdk macosx26.5 --show-sdk-path)"
export RUST_MIN_STACK=134217728
RUST_LLD="$(rustc --print sysroot)/lib/rustlib/aarch64-apple-darwin/bin/rust-lld"
python3 crates/sql/scripts/benchmark_pipeline_workspace.py "$SQL" "$RESULTS" \
    --driver target/release/sql2dbsp --classpath "$CLASSPATH" \
    --udf "$UDF_DIR/udf.rs" --udf-toml "$UDF_DIR/udf.toml" \
    --build-target "$CARGO_CACHE" --replay "$REPLAY" \
    --bin-rustc-arg=-Copt-level=0 \
    --bin-rustc-arg=-Clinker-flavor=ld64.lld \
    --bin-rustc-arg="-Clinker=$RUST_LLD" \
    --bin-rustc-arg='-Clink-args=-S -x -unexported_symbol __R* --icf=all --tail-merge-strings'
```

For a standalone Gen-2 comparison of a program that calls external functions,
build its UDF library with the target Forge SDK. Build
`scripts/check_forge_udf_output.rs` as an example in Forge's `udf-native`
crate. Pass the resulting executable to `benchmark_bound_gen2.py --standalone`
with `--forge-reader` and the library with `--forge-udf-library`. Forge binds
both compilers' function signatures against that library before the benchmark
compares the artifacts. The standalone benchmark validates each circuit in turn
and compares the canonical node records byte for byte using a temporary file.
Set `TMPDIR` to a volume with room for the canonical reference graph.
Use `--reference-java` to select the JDK. For the full WORKER reference run,
`--reference-jvm-arg=-Xmx32g --reference-jvm-arg=-Xss8m` sets the heap and
thread stack sizes used in the recorded Java Gen-2 compilation.
Each side's elapsed time is saved when the compiler
finishes. A pair enters `samples.jsonl` only after its comparisons pass.

To execute both Gen-2 graphs, also pass `--forge-server` with Forge's
`pipeline` executable and `--replay` with the transaction fixture. For
programs with UDFs, pass the library's source checksum with
`--forge-udf-source-checksum`. The server checks the library file's SHA-256.
The harness compares every output field after each transaction and keeps
replay outside the SQL compilation timer.

## Standalone Cranelift compilation

The release driver lowers the SQL in memory, emits native row kernels with
Cranelift, and invokes the host linker to publish a shared library. The
library contains the physical DBSP graph, SQL function signatures, and
machine code. The host loads it with `feldera_sql_native::runtime::Program::load`.
Functions declared without SQL bodies are imports. Bind their implementations
with `Program::bind_external` before running data that calls them.

```sh
cargo build --locked --release -p sql2dbsp
python3 crates/sql/scripts/benchmark_rust_handles.py ../WORKER.sql \
    .bench-results/worker-native --backend cranelift --warmups 0 --samples 1
```

Each sample measures compiler launch through publication of the linked library.
The benchmark records elapsed time, peak compiler RSS, and the library path,
size, and SHA-256. Loading the library and starting DBSP are separate operations.
For direct compilation, run `sql2dbsp --emit-native LIBRARY FILE`.

To compile SQL, link its external Rust functions, and run the same transactions
as the multi-crate pipeline benchmark, provide the workload's UDF source
and Cargo dependencies. The replay holds `NOW()` at the same instant on both
sides. Use the Java pipeline's replay transcript to compare all output fields,
including fields omitted from a fixture's projected expectations.

```sh
python3 crates/sql/scripts/benchmark_native_pipeline.py --source "$SQL" "$RESULTS" \
    --driver target/release/sql2dbsp --udf "$UDF_DIR/udf.rs" --udf-toml "$UDF_DIR/udf.toml" \
    --build-target "$CARGO_CACHE" --replay "$REPLAY" --reference-transcript "$JAVA_TRANSCRIPT"
```

`build.json` records SQL-to-library and SQL-through-host-link times. A successful
replay writes `verified.json` and the complete row changes in `transcript.json`.
To rerun transactions against the same compiled circuit, replace `--source "$SQL"`
with `--bundle "$RESULTS/bundle"` and choose a fresh output directory.
Use `--checkpoint-after N` to run the first N transactions in persistent mode,
save a DBSP checkpoint, reload the native library and its UDF bindings, and
restore the circuit before the next transaction. The replay checks updates on
both sides of the restart. The output directory retains the checkpoint.

For a fresh comparison with direct Java, run the multi-crate benchmark
with `--backend cranelift`. Both compilers consume the same SQL and UDF sources.
Java generates a Cargo workspace and rustc links the catalog server. Cranelift
emits a circuit library and rustc links the UDF replay host. The native build
receipt records SQL-to-library and SQL-through-host-link time separately.
The harness compares diagnostics, public schemas and every output field across
the requested transactions at the same fixed clock. Each pair records physical
operator counts and the number of matching persistent IDs. Use
`--require-matching-dataflow` to require equality of the complete profiler
reports for either backend. The server uses its JSON connectors and the host
drives DBSP directly.

```sh
python3 crates/sql/scripts/benchmark_pipeline_workspace.py "$SQL" "$RESULTS" \
    --backend cranelift --driver target/release/sql2dbsp --classpath "$CLASSPATH" \
    --udf "$UDF_DIR/udf.rs" --udf-toml "$UDF_DIR/udf.toml" \
    --build-target "$CARGO_CACHE" --replay "$REPLAY"
```

On 2026-11-30, standalone compiler `14122da30` built a 22,446,600-byte
Cranelift library from the full WORKER SQL in 1,084.48 seconds with 44.42 GiB
peak compiler RSS on macOS ARM64. SQL through linking the replay executable
with the five workload UDFs took 1,121.07 seconds. An insert and its
retraction produced matching 276-field rows and an empty error stream against
an earlier independent build of the native circuit. These are single
feasibility measurements with a Java compiler and a rustc build running
concurrently. A separate program that calls each of the five UDFs produced
identical updates on the Java-generated and Rust-generated classic pipelines.

A second replay used the same WORKER library and the five UDFs from QA PR 494
at `bf8185e`. Six transactions across both driving tables produced 2, 1, 0,
2, 1 and 2 updates respectively. The replay checked the expected worker IDs,
the empty error stream, and cancellation of all 276 fields after retracting
every input. On 2026-12-01 the direct Java executable returned the same complete
rows and empty error stream as both standalone Rust backends on all six
transactions. The Java server linked from 8,143 previously compiled generated
libraries into a 3,770,652,800-byte executable. This replay establishes output
parity for the fixture. A fresh paired SQL-to-executable timing is still open.

The Rust catalog and Cranelift bundle writers now consume the same optimized
classic circuit. They produced matching schemas, diagnostics and profiler
reports on the five-UDF fixture and the 22-operator WORKER driving-table
slice. All 22 operators had persistent IDs. Direct Java and Cranelift also
matched all five persistent IDs, the complete profiler report and all three
transactions on the UDF fixture. A native restore test rebuilt
a grouped join from SQL, restored its DBSP checkpoint and processed a new row
against the saved join and aggregate state. This test used native libraries
on both sides of the restore.

On the same host, the standalone classic compiler emitted a catalog workspace
of 773 crates in 950.06 seconds. Cargo used cached runtime dependencies and
linked the full server in a further 4,797.76 seconds, for 5,747.81 seconds
from SQL to executable. The first generated server needed a wiring correction
to replay the workload. On the two driving tables alone, the corrected native
and Java artifacts agreed on both public schemas, including 80 unused input
columns, and on all six transactions.

Revision `36c4e` emitted and linked the full 691-crate Rust catalog server.
SQL compilation took 2,712.03 seconds and Cargo took 5,958.35 seconds while
other compiler jobs ran. The 2,471,681,312-byte executable and the Cranelift
pipeline returned identical full rows and error streams for all six transactions.

Direct Java generated the full incremental classic workspace in 1,077.86
seconds. A second compilation with the profiler enabled took 769.43 seconds.
All 16,291 generated files, the schema and the diagnostics matched the
workspace submitted to Cargo. Two direct Java profiler captures differed in
three SQL source ranges on one flat-map operator. In Gen-2 mode Java took
1,014.26 seconds with 16.66 GiB peak RSS.
It emitted 495,730,200 bytes of optimized circuit JSON, 121,554,488 bytes of
dataflow, 3,923,914 bytes of schema, and 4,193,430,875 bytes of diagnostics.
Forge loaded all 54,722 operators with the workload UDF library. These times
come from individual runs under concurrent load. A paired result requires the
full output checks described above.

The Forge server ran a separate five-UDF insert/retract fixture on both
compilers' Gen-2 outputs. Their circuits, schemas, diagnostics, dataflow
reports, and transactions matched. On 2026-12-01 revision `220ac4b18`
matched direct Java on the WORKER driving-table slice. The canonical Gen-2
circuit, schema, diagnostics and complete profiler report agreed, including
all 22 persistent IDs and SQL origins. Forge replayed six transactions on
both artifacts and returned identical output changes. On the full Java
graph the Forge server reached runtime construction and rejected the first
`DBSPNestedOperator`. The full-workload Forge result above covers IR loading.

On that same slice, the Cranelift runtime checkpointed after updates to both
driving tables, reloaded the bundle, and completed the remaining four
transactions. All six transactions matched the uninterrupted Java classic
server's transcript. Its schema, diagnostics and profiler report also matched.

Three larger branches feeding the WORKER output compiled with both Gen-2
compilers at the same revision. For branches with 24, 80 and 170 SQL
declarations, Java emitted 83, 270 and 631 operators and Rust emitted
100, 345 and 869. The canonical circuits, schemas, diagnostics and profiler
reports differed on each branch. These runs do not establish equivalent
optimizer workloads for a full compiler speed comparison.

On 2026-12-01, standalone revision `e87beff8b` compiled the complete WORKER
input to a 29,338,552-byte Cranelift library in 4,734.96 seconds. Peak compiler
RSS was 31.05 GiB. With cached dependencies, linking the host with the five
UDFs took 3.64 seconds. All six transactions matched the direct Java
transcript, including every output field and the error stream. Checkpoint
creation after the second transaction failed. The final map and sink lacked
persistent IDs. A Cargo build ran concurrently with this single sample.

An earlier standalone run at `d966b` emitted 426,638,612 bytes of optimized
Gen-2 circuit JSON for WORKER. Forge rejected a deeply nested expression at
byte column 251,437,995. The schema, diagnostics, profiler report, and canonical
circuit also differed from Java. At `41e892b7b`, Forge loaded the reduced
expression with zero through four levels of upstream views. Java and Rust
each emitted 57 operators on the largest reduction. Full-workload Gen-2
parity remains open.

A separate join replay checked the array-filter projection on signed BIGINT
limits, NULL elements, duplicate output rows, and retractions. Direct Java,
the Rust-generated catalog server, and Cranelift matched on all four
transactions. The native host checkpointed after the second transaction and
restored before both retractions. On a 76-table WORKER reduction the change
reduced the number of input fields with different unused flags from 82 to 39.
Projecting the inputs of computed `UNION ALL` readers reduced that count to
six. On seven smaller union queries, the complete physical operator reports
matched, including the persistent IDs. Both compilers produced the same
output schema for the 76-table reduction.

## Repeated Nexmark queries, 2026-11-29

Each copy declares three independent input tables and runs Q1, Q2, Q3, Q4,
Q10, Q17 and Q20. Generate the 224-view program with
`python3 crates/sql/scripts/generate_nexmark_scale.py 32 > scale.sql`.
The workload increases the size of a single compilation while keeping each
query's join depth and expressions fixed.

| Views | Gen-2 S2 bytes | SQL to S2, previous (s, one run) | SQL to S2, indexed lowering (s, three runs) | SQL to Gen-2 artifact, direct Java / hybrid (s, medians) |
|---:|---:|---:|---:|---:|
| 7 | 501,260 | 0.06 | 0.020–0.023 | |
| 56 | 3,921,470 | 1.57 | 0.133–0.138 | |
| 224 | 15,733,201 | 17.62 | 0.530–0.541 | 2.544 / 6.183 |
| 896 | 63,419,781 | 240.46 | 2.356–2.407 | 6.514 / 26.620 |

The release Rust driver ran `--engine gen2 --pipeline-profile --emit-s2` on
macOS ARM64 with rustc 1.99.0. Every S2 output matched the earlier driver's
bytes. Joins and aggregates previously decoded the growing circuit at each
insertion. Indexed lowering reads each appended definition once and builds
each new operator using its input ports and type dependencies.

The artifact measurements used `benchmark_bound_gen2.py` with
`--pipeline-profile --rust-lowering --rust-optimizer-passes --warmups 1 --samples 3`.
The hybrid starts a JVM for optimization. Each pair passed the circuit, schema,
dataflow and diagnostic comparisons. The 896-view run overlapped background
compilation, and its direct Java samples ranged from 6 to 15 seconds.
Three pairs support a scaling check only. Experiments on more complex queries
and with a standalone Rust optimizer remain open.

## Cold compilation across output modes, 2026-11-25

Build `21022dda5` compiled all eight frozen SQL workloads with direct Java and
the packaged hybrid. Each mode ran two warmup pairs and 21 measured pairs per
workload, alternating compiler order on one CPU of the shared ARM64 devcontainer
VM. Timing ends at artifact emission, before compiling the generated workspace
or starting a pipeline. Diagnostics and artifacts matched in all 552 pairs.
The raw records reproduced every reported p95. [Build identities, absolute times, and sample digests](evidence/p3-cold-emission-modes.json)

| Workload | Single-file classic p95 ratio | Workspace p95 ratio | Gen-2 p95 ratio |
|---|---:|---:|---:|
| Aggregate | 0.810× | 1.020× | 1.215× |
| Correlated array subquery | 0.833× | 0.797× | 1.182× |
| ASOF join | 0.858× | 0.782× | 1.232× |
| Connector | 0.859× | 1.173× | 1.098× |
| Keyed update | 0.818× | 0.884× | 1.160× |
| Nexmark suite | 1.111× | 1.189× | 1.840× |
| Outer join | 0.882× | 0.767× | 1.154× |
| Set operations | 0.910× | 0.880× | 1.194× |

On Nexmark, direct Java and hybrid p95 were 6.461 s and 7.179 s for single-file
classic output, 6.967 s and 8.285 s for workspace output, and 6.569 s and
12.084 s for Gen-2. The Gen-2 result exceeded the 1.2× ceiling on three workloads.

The Gen-2 rerun used the single-request JVM settings from `01cad538c` with
the optimizer from `d8147d2ce`. It ran two warmup pairs and 21 measured pairs
per workload on CPU 14 of the same VM. All 184 pairs matched through emission.
Every workload met the 1.2× ceiling. [Timings, build identities, and raw sample digests](evidence/p3-cold-gen2-c1.json)

| Workload | Direct Java p95 (s) | Hybrid Gen-2 p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Aggregate | 2.653 | 2.197 | 0.828× |
| Correlated array subquery | 2.790 | 2.260 | 0.810× |
| ASOF join | 2.835 | 2.262 | 0.798× |
| Connector | 2.495 | 1.951 | 0.782× |
| Keyed update | 2.572 | 1.979 | 0.769× |
| Nexmark suite | 6.178 | 6.627 | 1.073× |
| Outer join | 2.666 | 2.065 | 0.774× |
| Set operations | 2.424 | 2.002 | 0.826× |

A same-build repeat on `b4e9ddc15` matched artifacts and diagnostics in all
552 pairs. Single-file classic and Gen-2 met the 1.2× ceiling on all eight
workloads. Nexmark had the largest ratio in both modes, at 1.103× (6.574 s
hybrid, 5.962 s Java) and 1.051× (6.276 s hybrid, 5.974 s Java), respectively.
Classic workspace output passed on seven workloads. Its Nexmark p95 reached
10.499 s hybrid and 6.973 s Java, or 1.506×. The three modes ran concurrently
on separate pinned CPUs in the shared VM. Repeating Nexmark alone on its
original CPU gave 6.628 s hybrid and 6.083 s Java at p95 (1.090×). The
workspace files matched in all 23 repeat pairs. A subsequent complete
eight-workload workspace rerun on CPU 13, without the other benchmark modes
running, met the ceiling on all eight. Nexmark had the highest ratio at
1.122× (6.005 s hybrid, 5.350 s Java). All 184 repeat pairs reproduced the
original artifact hashes. [Paired measurements](evidence/p3-ordered-integer-cold.json)

Build `d325a41b8` passed the 1.2× p95 ceiling on all eight workloads in all
three output modes. The modes ran sequentially on CPU 15. Artifacts and
diagnostics matched in all 552 cold compilation pairs. Nexmark had the highest
ratio in each mode. Single-file classic took 5.606 s for Java and 6.303 s for
hybrid (1.124×), classic workspace took 5.921 s and 6.587 s (1.112×), and
Gen-2 took 5.346 s and 5.667 s (1.060×). This build predates the temporal
column-default fixes. [Build identities and paired measurements](evidence/p3-asof-window-cold.json)

Build `10a4d9029` includes the February 30 timestamp and signed three-digit
DATE fixes. It matched Java's diagnostics and artifacts in all 552 cold
compilation pairs and met the 1.2× p95 ceiling in every workload and mode.
Nexmark had the highest ratio in each mode on CPU 15 of the shared VM.
[Build identities, absolute times, and paired measurements](evidence/p3-constant-views-cold.json)

| Nexmark output | Direct Java p95 | Hybrid p95 | Hybrid / Java |
|---|---:|---:|---:|
| Single-file classic | 5.377 s | 6.209 s | 1.155× |
| Classic workspace | 5.470 s | 6.258 s | 1.144× |
| Gen-2 | 4.318 s | 4.640 s | 1.075× |

## Unary output projections, 2026-11-25

Each pair compiled the same SQL with direct Java and the packaged hybrid
compiler through classic artifact emission. For each build, artifacts and
diagnostics matched in all 69 pairs. Each workload used two warmup pairs and
21 measured pairs with alternating execution order on CPU 15 of the ARM64
devcontainer VM. Optimizer verification ran on other CPUs.
[Antijoin timings and build identities](evidence/p3-antijoin-readers-cold.json) · [Unary output timings and build identities](evidence/p3-unary-output-operators-cold.json)

| Build | Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---|---:|---:|---:|
| `a72edad02` | Correlated array subquery | 2.240 | 1.806 | 0.806× |
| `a72edad02` | Nexmark suite | 5.223 | 5.620 | 1.076× |
| `a72edad02` | Outer join | 2.133 | 1.642 | 0.770× |
| `de6b20ee5` | Correlated array subquery | 2.393 | 1.891 | 0.790× |
| `de6b20ee5` | Nexmark suite | 4.978 | 5.714 | 1.148× |
| `de6b20ee5` | Outer join | 2.101 | 1.685 | 0.802× |

## Indexed waterline propagation, 2026-11-25

On `46cbf6890`, the hybrid and direct compilers produced identical classic
artifacts in all 69 pairs. Each workload ran two warmup pairs and 21 measured
pairs, alternating compiler order on CPU 15 of the shared ARM64 VM. Frozen
replay and runtime checks ran on other CPUs.
[Timings and build identities](evidence/p3-indexed-waterline-propagation-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.550 | 2.215 | 0.869× |
| Nexmark suite | 6.082 | 6.672 | 1.097× |
| Outer join | 2.607 | 1.908 | 0.732× |

## MIN accumulator output shapes, 2026-11-24

Build `fccd64201` matched diagnostics and classic source artifacts on all 69
cold compile pairs. Each workload ran two warmup pairs and 21 measured pairs
in alternating order on CPU 15 of the shared ARM64 VM. Corpus and runtime
verification ran on other CPUs during the measurement.
[Timings and build identities](evidence/p3-minimum-output-shapes-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.801 | 2.269 | 0.810× |
| Nexmark suite | 6.161 | 6.506 | 1.056× |
| Outer join | 2.386 | 2.013 | 0.844× |

## Static literal reuse, 2026-11-24

On `9f227a1c5`, diagnostics and classic source artifacts matched in all 69
pairs. Each workload ran two warmup pairs and 21 measured pairs in alternating
order, with a fresh compiler process on CPU 15 of the shared ARM64 VM.
Corpus and runtime verification ran concurrently on other CPUs.
[Timings and build identities](evidence/p3-static-literal-pool-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.889 | 2.150 | 0.744× |
| Nexmark suite | 6.619 | 6.874 | 1.038× |
| Outer join | 2.587 | 2.251 | 0.870× |

## Temporal merge diagnostics, 2026-11-23

On `654b713e7`, direct Java and the hybrid emitted matching classic artifacts
and diagnostics in all 69 pairs. Each workload used two warmup pairs and 21
measured pairs with alternating execution order. Fresh compiler processes ran
on CPU 15 of the shared ARM64 VM while verification used other CPUs.
[Timings and build identities](evidence/p3-copied-temporal-diagnostics-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.097 | 1.792 | 0.854× |
| Nexmark suite | 4.567 | 5.376 | 1.177× |
| Outer join | 2.008 | 1.629 | 0.812× |

## Nested flatmap waterlines, 2026-11-23

On `3f11d9be3`, each workload ran two warmup pairs and 21 measured pairs
in alternating order. Both compilers started fresh processes pinned to CPU 15
on the shared ARM64 VM. Diagnostics and classic source artifacts matched
in all 69 pairs. [Paired measurements and build identities](evidence/p3-nested-flatmap-closure-facts-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.007 | 1.543 | 0.769× |
| Nexmark suite | 4.322 | 4.957 | 1.147× |
| Outer join | 1.814 | 1.733 | 0.955× |

## Shared-index replacement, 2026-11-23

On `4e5dead2f`, direct Java and the hybrid produced equal diagnostics and
classic source artifacts in all 69 pairs. Each invocation started a fresh
process pinned to CPU 15 of the shared ARM64 VM. Each workload ran two warmup
pairs and 21 measured pairs in alternating order.
[Paired measurements and build identities](evidence/p3-index-and-waterline-diagnostics-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.872 | 1.425 | 0.761× |
| Nexmark suite | 4.282 | 4.365 | 1.020× |
| Outer join | 1.549 | 1.351 | 0.873× |

## Temporal filter merging, 2026-11-23

On `1d9449cb8`, direct Java and the hybrid produced equal diagnostics and
classic source artifacts in all 69 pairs. Each compilation started a fresh
process on CPU 15 of the shared ARM64 VM. Execution order alternated across
two warmup pairs and 21 measured pairs per workload. All three empirical
p95 ratios met the 1.2× ceiling. [Paired measurements and build identities](evidence/p3-live-temporal-merge-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.055 | 1.684 | 0.819× |
| Nexmark suite | 4.853 | 5.396 | 1.112× |
| Outer join | 2.211 | 1.630 | 0.737× |

## Computed row weights, 2026-11-23

On `d393a3e03`, all 69 cold pairs matched at classic source emission.
Each compiler ran in a new process on CPU 15 of the shared ARM64 VM. Each
workload used two warmup pairs and 21 measured pairs, alternating order.
[Paired measurements and build identities](evidence/p3-computed-row-weights-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.493 | 1.929 | 0.774× |
| Nexmark suite | 4.971 | 5.792 | 1.165× |
| Outer join | 2.117 | 1.777 | 0.839× |

## Nested constant rows, 2026-11-23

On `091f41bcb`, all 69 paired invocations produced equal diagnostics and
classic source artifacts. The compiler ran in a fresh process on CPU 15 of
the shared ARM64 VM, alternating execution order across two warmup pairs and
21 measured pairs per workload. [Paired measurements and build identities](evidence/p3-nested-constant-rows-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.406 | 2.031 | 0.844× |
| Nexmark suite | 5.149 | 6.116 | 1.188× |
| Outer join | 2.298 | 1.889 | 0.822× |

## Declaration-based column lineage, 2026-11-23

On `001cd0637`, direct Java and the hybrid produced equal artifacts and
diagnostics in all 69 pairs. Each compiler started in a fresh process on CPU
15 of the shared ARM64 VM. Each workload used two warmup pairs and 21 measured
pairs in alternating order. The timer ended at classic source emission.
[Build identities and paired measurements](evidence/p3-lineage-declarations-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.719 | 2.201 | 0.809× |
| Nexmark suite | 5.727 | 6.426 | 1.122× |
| Outer join | 2.442 | 2.111 | 0.864× |

## Waterline failure diagnostics, 2026-11-23

On `fbe698516`, direct Java and the hybrid emitted equal classic artifacts
in all 69 alternating pairs. Each workload ran two warmup pairs and 21
measured pairs in fresh processes pinned to CPU 15. Other verification jobs
shared the ARM64 VM. Times cover SQL compilation through source emission.
[Paired measurements](evidence/p3-waterline-failures-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.771 | 2.125 | 0.767× |
| Nexmark suite | 5.962 | 6.588 | 1.105× |
| Outer join | 2.529 | 1.994 | 0.788× |

## Unified temporal waterline analysis, 2026-11-23

On `3d4fd14a0`, all 92 direct and hybrid pairs emitted equal classic
artifacts. Each workload used two warmup pairs and 21 measured pairs.
The shared-window program exercised four clock comparisons on CPU 14.
The other workloads ran on CPU 15 of the same ARM64 VM during corpus
verification. Times cover cold compilation through source emission.
[Paired measurements and workload identity](evidence/p3-temporal-waterline-analysis-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.927 | 1.504 | 0.780× |
| Nexmark suite | 4.151 | 4.629 | 1.115× |
| Outer join | 1.690 | 1.312 | 0.776× |
| Shared temporal windows | 3.455 | 3.262 | 0.944× |

## Binary operand waterlines, 2026-11-23

On the sources committed in `d84964f28`, all 69 paired compilations emitted
equal classic artifacts. Each workload ran in fresh compiler processes on
CPU 15 of the shared ARM64 VM, with two warmup pairs and 21 measured pairs
in alternating order. The timer stopped at source emission, before Cargo.
[Paired measurements](evidence/p3-binary-operand-waterlines-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.137 | 1.868 | 0.874× |
| Nexmark suite | 4.910 | 5.440 | 1.108× |
| Outer join | 2.117 | 1.760 | 0.832× |

## Waterlines for scalar function arguments, 2026-11-23

On `5951efa75`, all 69 pairs matched through classic source emission. The
shared ARM64 VM ran each compiler on CPU 15 in alternating order, with two
warmup pairs and 21 measured pairs per workload. [Paired measurements](evidence/p3-call-argument-waterlines-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.233 | 1.915 | 0.857× |
| Nexmark suite | 4.985 | 5.381 | 1.079× |
| Outer join | 2.088 | 1.687 | 0.808× |

## Waterlines for uninitialized locals, 2026-11-23

On `b72c1de73`, all 69 direct and hybrid compilation pairs emitted equal
classic artifacts. Each workload had two warmup pairs and 21 measured pairs
with alternating process order. The benchmark ran on CPU 15 of the shared
ARM64 VM during corpus replay and stopped at source emission, before Cargo.
[Paired measurements](evidence/p3-discarded-local-waterlines-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.104 | 1.697 | 0.807× |
| Nexmark suite | 4.369 | 5.192 | 1.188× |
| Outer join | 1.832 | 1.516 | 0.827× |

## Block-scoped map fusion keys, 2026-11-23

On `31a6547e4`, all 69 paired compilations produced equal classic artifacts.
Each workload used two warmup pairs and 21 measured pairs, alternating which
compiler ran first. Fresh compiler processes ran on CPU 15 of the ARM64 VM.
Concurrent corpus replay could use the same CPU. The timer stopped at classic
source emission, before Cargo. [Paired measurements](evidence/p3-fusion-block-keys-cold.json)

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.154 | 1.813 | 0.842× |
| Nexmark suite | 4.809 | 5.146 | 1.070× |
| Outer join | 2.087 | 1.786 | 0.856× |

## Map fusion with SQL NULL keys, 2026-11-23

On `a0fa0123b`, all 69 Java and hybrid compilation pairs produced equal
classic artifacts. Each workload used two warmup pairs and 21 timed pairs,
alternating compiler order in fresh processes on CPU 15 of the shared ARM64
verification VM. The timer covered SQL through source emission and stopped
before Cargo built the pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.881 | 1.618 | 0.860× |
| Nexmark suite | 4.235 | 5.012 | 1.184× |
| Outer join | 2.050 | 1.639 | 0.799× |

The preceding build measured 0.901× on Nexmark, with direct Java at 5.504 s
and hybrid at 4.958 s. Both runs met the 1.2× ceiling. The direct Java tail
latency varied by more than a second between runs on this VM.
[SQL NULL keys](evidence/p3-fusion-cast-keys-cold.json) · [Preceding build](evidence/p3-map-fusion-scan-cold.json)

## Field reads and references, 2026-11-22

Build `4b4e71762` matched classic artifact emission in all 69 cold compile
pairs. Each workload ran two warmup pairs and 21 measured pairs, alternating
compiler order in fresh processes pinned to CPU 15. Frozen corpus replays
shared the ARM64 VM and could run on that CPU. These times cover SQL through
artifact emission and exclude the subsequent Cargo build.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.500 | 2.140 | 0.856× |
| Nexmark suite | 6.369 | 6.100 | 0.958× |
| Outer join | 2.456 | 2.021 | 0.823× |

[Paired timings and build identities](evidence/p3-structural-reads-cold.json)

## Lazy CSE reads, 2026-11-22

On `17681d65a`, all 69 cold compile pairs matched through classic artifact
emission. Each workload ran two warmup pairs and 21 timed pairs with
alternating compiler order on CPU 14 of the ARM64 devcontainer. Frozen corpus
replays ran on the same VM during measurement.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 3.157 | 2.522 | 0.799× |
| Nexmark suite | 6.585 | 7.656 | 1.163× |
| Outer join | 2.485 | 2.497 | 1.005× |

[Paired timings and build identities](evidence/p3-lazy-cse-reads-cold.json)

## Partially bounded row casts, 2026-11-22

Build `cb578c70d` matched direct Java through classic artifact emission in
all 69 pairs. Each workload ran two warmup pairs and 21 measured pairs,
alternating compiler order in fresh processes pinned to CPU 15 on the ARM64
devcontainer. The machine ran no concurrent verification during measurement.
The timer stopped before Cargo built the generated pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.404 | 1.119 | 0.797× |
| Nexmark suite | 3.126 | 3.609 | 1.154× |
| Outer join | 1.331 | 1.056 | 0.793× |

[Paired timings and build identities](evidence/p3-partial-row-cast-cold.json)

## Decimal window keys, 2026-11-22

On `3160a9fce`, all 69 pairs matched through classic artifact emission.
Each workload ran two warmup pairs and 21 measured pairs in fresh JVMs on
CPU 15, with alternating compiler order and no concurrent verification.
The timer ended before Cargo built the generated pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.512 | 1.181 | 0.781× |
| Nexmark suite | 3.363 | 3.830 | 1.139× |
| Outer join | 1.415 | 1.123 | 0.793× |

[Timings and build identities](evidence/p3-decimal-window-keys-cold.json)

## Deep checkpoint expressions, 2026-11-22

All 69 pairs on `0c136c3eb` matched through classic artifact emission.
Each workload used two warmup pairs and 21 measured pairs in fresh JVMs on
CPU 15, alternating compiler order. The frozen-corpus replay ran concurrently
on the same ARM64 VM. The timer stopped before Cargo built the pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.080 | 1.771 | 0.852× |
| Nexmark suite | 4.847 | 5.758 | 1.188× |
| Outer join | 1.944 | 1.601 | 0.824× |

[Workload timings and build identities](evidence/p3-deep-checkpoint-cold.json)

## Weigh limiter inputs, 2026-11-22

Build `b1cc5637e` met the 1.2× ceiling on all three workloads. Each
workload ran two warmup pairs and 21 measured pairs in fresh JVMs on CPU
15 of the ARM64 devcontainer, alternating compiler order. All 69 pairs
matched through classic artifact emission. The timer stopped before Cargo
built the pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.470 | 1.162 | 0.790× |
| Nexmark suite | 3.277 | 3.790 | 1.156× |
| Outer join | 1.398 | 1.090 | 0.780× |

[Per-workload timings, input hashes, and build identities](evidence/p3-weigh-limiter-input-cold.json)

## Compact snapshot strings, 2026-11-22

On `29f71e8ea`, all three workloads met the 1.2× ceiling. The ARM64
devcontainer ran two warmup and 21 measured pairs per workload in fresh
JVMs on CPU 15 with no concurrent verification, alternating which
compiler ran first. All 69 pairs matched through classic artifact emission.
Timing ends before Cargo builds the generated pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.408 | 1.102 | 0.783× |
| Nexmark suite | 3.171 | 3.586 | 1.131× |
| Outer join | 1.321 | 1.043 | 0.790× |

Three Nexmark JFR captures identified string escaping in the optimizer
snapshot writer. In ten alternating pairs, median optimizer CPU time
fell from 1,650.597 ms to 1,552.712 ms when the writer copied ordinary
strings directly. Jackson still escapes quotes, backslashes and control
characters.

[Paired timings and build identities](evidence/p3-compact-snapshot-strings-cold.json) · [Optimizer CPU measurements](evidence/p3-compact-snapshot-strings.json)

## Unchanged simplifications, 2026-11-22

On `a98a0ce96`, the ARM64 devcontainer ran two warmup and 21 measured
pairs per workload in fresh JVMs on CPU 15, alternating which compiler
ran first. All 69 pairs matched through classic artifact emission. Timing
ends before Cargo builds the pipeline. Nexmark exceeded the 1.2× ceiling.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.430 | 1.121 | 0.784× |
| Nexmark suite | 3.164 | 3.866 | 1.222× |
| Outer join | 1.367 | 1.072 | 0.784× |

[Paired timings and build identities](evidence/p3-simplify-unchanged-roots-cold.json)

## Deep optimizer expressions, 2026-11-22

On `955f165ae`, Nexmark exceeded the 1.2× ceiling. The ARM64 devcontainer
ran two warmup and 21 measured pairs per workload on CPU 15, alternating
which compiler ran first. All 69 pairs matched through classic artifact
emission. Timing ends before Cargo builds the generated pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.421 | 1.115 | 0.785× |
| Nexmark suite | 3.162 | 3.843 | 1.215× |
| Outer join | 1.327 | 1.037 | 0.781× |

[Paired timings and build identities](evidence/p3-lowering-expression-batches-cold.json)

## Declared column waterlines, 2026-11-22

On `432124575`, all three workloads met the 1.2× ceiling. The devcontainer
ran 69 fresh-process pairs on CPU 15 with the same isolation and sample
counts as the aggregate field-use build. All artifacts matched through
classic source emission.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.425 | 1.110 | 0.779× |
| Nexmark suite | 3.160 | 3.728 | 1.180× |
| Outer join | 1.308 | 1.029 | 0.786× |

[Paired timings and build identities](evidence/p3-declared-column-waterlines-cold.json)

## Aggregate field uses, 2026-11-22

On `5c6c0cd5b`, the hybrid compiler met the 1.2× direct Java p95 ceiling
on all three workloads. The ARM64 devcontainer ran each pair on CPU 15,
with two warmups and 21 measured pairs per workload. All 69 pairs produced
matching compiler artifacts. Timing ends when the compiler emits classic
source, before the pipeline's Cargo build.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.401 | 1.104 | 0.788× |
| Nexmark suite | 3.174 | 3.761 | 1.185× |
| Outer join | 1.331 | 1.026 | 0.770× |

[Paired timings and build identities](evidence/p3-aggregate-field-uses-cold.json)

## Projected candidate keys, 2026-11-22

On `63dbe7a9f`, all 69 cold SQL-to-classic-artifact pairs matched. Each
workload ran two warmup pairs and 21 measured pairs on CPU 15 of the ARM64 VM.
Key analysis comparisons, corpus replay and runtime tests shared the VM.
Nexmark exceeded the 1.2× p95 ceiling on this run.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.841 | 3.136 | 1.104× |
| Nexmark suite | 5.967 | 8.205 | 1.375× |
| Outer join | 2.777 | 2.930 | 1.055× |

[Paired timings and build identities](evidence/p3-projected-candidate-keys-cold.json)

## Compound window expressions, 2026-11-22

On `9c0cd1ed9`, all 69 cold SQL-to-classic-artifact pairs produced matching
output. Each workload ran two warmup pairs and 21 measured pairs on CPU 15
of the ARM64 VM while corpus verification ran on the same machine. Timing
ends when the compiler emits the artifacts, before Cargo builds the pipeline.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.439 | 1.962 | 0.804× |
| Nexmark suite | 5.516 | 6.551 | 1.187× |
| Outer join | 2.311 | 1.915 | 0.829× |

[Paired timings and build identities](evidence/p3-interval-window-projections-cold.json)

## Shared window indexes, 2026-11-22

On `59f09c271`, each workload ran two warmup pairs and 21 measured cold
pairs on CPU 15 of the shared ARM64 verification VM. All 69 pairs produced
matching classic artifacts. Timing ends at source emission, before Cargo
builds the pipeline. Corpus replay and decoder verification ran concurrently.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.611 | 2.262 | 0.866× |
| Nexmark suite | 5.523 | 6.135 | 1.111× |
| Outer join | 2.650 | 2.228 | 0.841× |

[Paired timings and build identities](evidence/p3-indexed-row-window-keys-cold.json)

## Nested empty rows, 2026-11-22

On `bf609aab1`, all 69 paired SQL compilations produced matching classic
artifacts. Each workload ran two warmup pairs and 21 measured pairs on CPU 15.
Corpus replay, runtime tests and decoder verification shared the ARM64 VM.
The timings end at artifact emission, before Cargo compilation.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 5.184 | 4.271 | 0.824× |
| Nexmark suite | 11.418 | 13.412 | 1.175× |
| Outer join | 5.557 | 4.211 | 0.758× |

[Paired timings and build identities](evidence/p3-empty-row-clock-inputs-cold.json)

## Fixed-point scheduling, 2026-11-22

On `a291991c6`, the hybrid compiler ran repeated optimizer passes under Rust
control. Both paths used the same packaged jar and CPU 15 on the shared Linux
ARM64 verification VM. Each workload ran two warmup pairs and 21 measured
pairs. All 69 pairs produced matching classic artifacts. Timing ends before Cargo.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.485 | 2.117 | 0.852× |
| Nexmark suite | 5.929 | 7.008 | 1.182× |
| Outer join | 2.315 | 1.856 | 0.802× |

[Paired timings and build identities](evidence/p3-repeat-scheduler-cold.json)

## Positive column lineage, 2026-11-22

On `61105fd2c`, all 69 cold pairs matched through classic artifact emission.
Both paths used the packaged compiler jar. CPU 15 ran the benchmark while
other verification ran on the same Linux ARM64 VM. Each workload had two
warmup pairs and 21 measured pairs. The timings end before Cargo compilation.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 2.305 | 1.929 | 0.837× |
| Nexmark suite | 5.160 | 6.065 | 1.175× |
| Outer join | 2.171 | 1.793 | 0.826× |

[Compilation timings and build identities](evidence/p3-positive-lineage-cold.json)

## Shared row types, 2026-11-22

On `19f82bffc`, CPU 15 ran the cold compiler benchmark in its own container.
Concurrent verification used CPUs 0–14 on the same VM. Each workload had two
warmup pairs and 21 measured pairs. All 69 pairs matched through artifact publication.

| Workload | Direct Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 4.370 | 3.538 | 0.810× |
| Nexmark suite | 9.974 | 11.529 | 1.156× |
| Outer join | 4.214 | 3.278 | 0.778× |

[Compilation timings and build identities](evidence/p3-shared-row-cold.json)

## Expression value numbering, 2026-11-22

Each cell is hybrid p95 divided by direct Java p95 for 21 cold pairs on CPU 15.
The two implementations ran separately while corpus verification shared the VM.
All 69 pairs per build matched on diagnostics and classic artifacts, including
the two warmups per workload.

| Implementation | Array subquery | Nexmark | Outer join |
|---|---:|---:|---:|
| Intermediate build returning all value numbers | 0.823× | 1.155× | 0.710× |
| Shared uses only (`7d54ab029`) | 0.831× | 1.231× | 0.744× |

On the shared-use build, Nexmark took 9.736 s at p95 against 7.910 s for
direct Java, above the 1.2× ceiling. [Paired measurements](evidence/p3-value-numbering-cold.json)

## Comparator declarations, 2026-11-22

Batching the selected index functions reduced median calling-thread CPU time
on classic Nexmark from 82.18 ms to 5.72 ms for this pass. Nine alternating
pairs ran in fresh JVMs on CPU 13 during full corpus and runtime replay.
The medians use the final eight pairs.
[Measurements and replay receipts](evidence/p3-ordered-index-functions.json)

## Scalar row waterlines, 2026-11-22

On `b81436777`, all 69 cold pairs matched through classic source emission.
Each workload ran two warmup pairs and 21 measured pairs on CPU 15 with
the devcontainer replay idle. Direct Java used its deployed JVM flags and
the hybrid worker used tier 1. The timings end before Cargo compilation.

| Workload | Java p95 (s) | Hybrid p95 (s) | Hybrid / Java |
|---|---:|---:|---:|
| Correlated array subquery | 1.436 | 1.301 | 0.906× |
| Nexmark suite | 3.224 | 3.781 | 1.173× |
| Outer join | 1.352 | 1.028 | 0.760× |

[Cold timings and compiler identities](evidence/p3-scalar-row-cold.json)

## Shared trace edits, 2026-11-22

On classic Nexmark, sending the operator topology to Rust reduced median
calling-thread CPU time for `MergeNoops` from 57.98 ms to 7.32 ms. Nine
alternating pairs ran in fresh JVMs on CPU 13 during corpus replay. The
medians use the final eight pairs.
[Pass timings and verification](evidence/p3-shared-trace-edits.json)

## Single-request JVM, 2026-11-22

The classic hybrid worker now limits its one-request JVM to tier 1 of the
HotSpot compiler. Direct Java used the deployed JVM settings. On CPU 15, each
workload ran two warmup pairs and 21 measured pairs in alternating order.
All 69 pairs produced matching diagnostics, schema, dataflow and classic source.

| Workload | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|
| Correlated array subquery | 1.437 | 1.097 | 0.764× |
| Nexmark suite | 3.177 | 3.893 | 1.225× |
| Outer join | 1.354 | 1.036 | 0.765× |

In a separate sensitivity check, both JVMs used tier 1. Median direct and
hybrid times over five measured pairs were 0.914 and 1.092 s for the array
subquery, 1.878 and 3.804 s for Nexmark, and 0.872 and 1.005 s for the outer
join. The shorter JVM startup accounts for much of the gain over the deployed
baseline. These measurements end at source emission and exclude Cargo.
[Paired results and executable identities](evidence/p3-single-request-jvm.json)

## Flat integral edits, 2026-11-22

On the integral-planner build, median main-thread CPU time for
Nexmark's two integral-pushing passes fell from 182.73 to 4.43 ms. Each
build ran in nine alternating fresh-JVM pairs on CPU 13 during corpus
verification. The medians exclude the first pair.
[Integral pass profiles](evidence/p3-flat-integral-edits.json)

## Fixed filter keys, 2026-11-22

On `4e8cc5856`, all 69 cold pairs matched through classic source emission.
Each workload ran two warmup pairs and 21 measured pairs on CPU 15. Twenty
cancellations of workers waiting for SQL measured 5.73 ms p95. Peak combined
driver and waiting JVM RSS was 72.4 MiB.

| Workload | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|
| Correlated array subquery | 1.527 | 1.843 | 1.207× |
| Nexmark suite | 3.376 | 6.736 | 1.995× |
| Outer join | 1.427 | 1.728 | 1.211× |

[Cold compilation and worker measurements](evidence/p3-filter-key-latency.json)

## Join key build, 2026-11-22

On `c15e725ac`, all 69 cold pairs matched through classic source emission.
Each workload ran two warmup pairs and 21 measured pairs on CPU 15.
Twenty worker cancellations measured 5.08 ms p95, with a peak combined driver
and waiting JVM RSS of 72.3 MiB.

| Workload | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|
| Correlated array subquery | 1.415 | 1.761 | 1.245× |
| Nexmark suite | 3.192 | 6.501 | 2.037× |
| Outer join | 1.344 | 1.600 | 1.190× |

[Cold compilation and cancellation measurements](evidence/p3-join-key-latency.json)

## Selected expression roots, 2026-11-22

Four optimizer passes now send Rust only the expression roots they may change.
On classic Nexmark, median main-thread CPU time fell from 40.46 to 11.62 ms for
`SimplifyConditionals`, 45.60 to 3.99 ms for `AdjustSqlIndex`, and 43.52 to
11.81 ms for `ExpandUnsafeCasts`. `ExpandSafeCasts` rose from 1.34 to 1.63 ms.
Each build ran in nine alternating fresh-JVM pairs on CPU 14 with concurrent
corpus replay. The medians use the last eight pairs.
[Pass profiles and replay digests](evidence/p3-selected-expression-roots.json)

## HOP expansion build, 2026-11-22

On `e177acab4`, each workload ran two warmup pairs and 21 measured pairs
in fresh processes on CPU 15. All 69 pairs produced equal diagnostics and
classic artifacts. Nexmark exceeded the 1.2× ceiling.

| Workload | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|
| Correlated array subquery | 1.459 | 1.729 | 1.185× |
| Nexmark suite | 3.357 | 7.137 | 2.126× |
| Outer join | 1.352 | 1.596 | 1.180× |

[Paired timing results](evidence/p3-hop-window-fragments.json)

## Relation waterline build, 2026-11-22

After the frozen-corpus replay finished, all 69 cold pairs matched through
classic Rust source emission, schema, dataflow and diagnostics. Each workload
ran two warmup pairs and 21 measured pairs in alternating order on CPU 15.

| Workload | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|
| Correlated array subquery | 1.443 | 1.759 | 1.219× |
| Nexmark suite | 3.176 | 7.605 | 2.394× |
| Outer join | 1.351 | 1.608 | 1.190× |

Four concurrent waiting workers took 5.77 ms at p95 to cancel in isolation,
below the approved 25 ms. The largest combined driver and JVM RSS was
72.3 MiB. [Timing and worker measurements](evidence/p3-relation-waterlines.json)

## Column initializer build, 2026-11-22

On `4f84a9cf6`, each workload ran two warmup pairs and 21 measured pairs
in alternating order on CPU 15. Each process compiled from SQL through
classic Rust source emission. All 69 direct/hybrid pairs produced equal
diagnostics and artifacts.

| Workload | Java p50 (s) | Hybrid p50 (s) | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|---:|---:|
| Correlated array subquery | 1.399 | 1.715 | 1.437 | 1.743 | 1.213× |
| Nexmark suite | 3.128 | 6.975 | 3.146 | 7.062 | 2.245× |
| Outer join | 1.322 | 1.589 | 1.336 | 1.608 | 1.204× |

All three ratios exceeded 1.2×. A separate run on the same build measured
4.89 ms cancellation p95 across five rounds of four concurrent workers.
The largest combined driver and waiting JVM high-water RSS was 72.4 MiB.
[Timing and resource evidence](evidence/p3-metadata-latency.json)

The later clock-source build at `4bfcbf28b` ran the same 69 pairs while
frozen-corpus and runtime verification shared the VM. All diagnostics and
artifacts matched. Java/hybrid p95 was 3.793/4.516 s for the array subquery
(1.191×), 7.429/18.016 s for Nexmark (2.425×), and 3.072/3.733 s for the
outer join (1.215×). [Paired measurements](evidence/p3-clock-source-cold-latency.json)

On the window and clock build (`2c8dd594e`), all 69 cold pairs matched again.
Frozen-corpus verification shared the VM. Java/hybrid p95 was 3.520/3.757 s
for the array subquery (1.067×), 6.578/14.999 s for Nexmark (2.280×), and
2.970/3.997 s for the outer join (1.346×).
[Window and clock build timings](evidence/p3-window-clock-cold-latency.json)

## Packaged mixed optimizer, 2026-11-21

The opt-in compiler ran 106 Rust pass kinds. Each timing starts a fresh
process and ends when it publishes the classic Rust source, UDF stubs,
schema and dataflow. The hybrid starts one JVM and an isolated Rust worker.
The baseline runs direct Java from the same Maven JAR. Cargo compilation of
the generated Rust and pipeline startup fall outside these times.

| Workload | Java p50 (s) | Hybrid p50 (s) | Java p95 (s) | Hybrid p95 (s) | p95 ratio |
|---|---:|---:|---:|---:|---:|
| Correlated array subquery | 1.413 | 1.705 | 1.438 | 1.740 | 1.211× |
| Nexmark suite | 3.161 | 7.055 | 3.296 | 7.256 | 2.202× |
| Outer join | 1.327 | 1.561 | 1.353 | 1.595 | 1.179× |

The table measures the limiter projection and stream antijoin build at
`45ffbdba0` with no concurrent compiler verification. Each workload ran two
warmup pairs and 21 measured pairs on CPU 15. All 69 pairs matched on
diagnostics and emitted artifacts. Only the outer join met the 1.2× ceiling.
The preceding expression-reader build at `11fefc9af` measured 1.215×, 2.191×
and 1.325× in workload order. [Raw pair digests and results](evidence/p3-hybrid-latency.json)

A separate decoder benchmark
replayed the 554 projection requests captured from one Nexmark compile. Across
21 alternating pairs, median decode time for the full sequence was 53.035 ms
with the tree reader and 25.604 ms with the streaming reader. Both readers
produced identical root identities and expression graphs. [Projection benchmark](evidence/p3-expression-batch-reader.json)

A Nexmark compile sent 34 full circuit snapshots totaling 62.6 MB. Four
consecutive repeats accounted for 7.0 MB. Reusing the validated arena on
byte-identical input reduced median sequence decode time from 432.346 to
390.186 ms over 21 paired runs. All 34 graphs re-encoded identically. The
median paired reduction was 47.560 ms (95% bootstrap interval 35.363–54.279
ms). Peak RSS including buffered input rose from 105,548 to 107,572 KiB.
A compiler build and verification overlapped part of this microbenchmark.
[Decoder measurements and sample digests](evidence/p3-live-decoder-reuse.json)

On the preceding deindex build (`3baee479d`), the p95 ratios were 1.418×,
2.262× and 1.376× in workload order.
On the preceding typed NULL waterline build at `c03c4fcee`, the p95 ratios
were 1.281×, 2.326× and 1.129× in workload order.
Under the same profile, the earlier chain-topology build at `72183b58e`
measured 1.094×, 2.346× and 1.221× in workload order.
The earlier filter-trimming build measured 1.239×, 2.119× and 1.183× in
workload order, with concurrent corpus verification.
The EMIT FINAL window build at `88ee907de` measured 1.223×, 2.306× and 1.118×
in workload order. [Pair digests and summaries](evidence/p3-hybrid-latency.json)

Skipping indentation work for compact JSON and writing fixed punctuation directly
reduced mean thread CPU time from 17.08 to 14.42 ms for two Nexmark optimizer
snapshots. Both writers produced the original bytes. Across 31 alternating
pairs, the 95% bootstrap interval for the candidate-to-baseline CPU ratio was
0.822–0.866. This timing covers serialization through UTF-8 encoding.
[Writer trials and detached replay](evidence/p3-compact-json-writer.json)

Sending only the expression roots visited by `SimplifyWaterline` reduced the
pass's mean main-thread CPU time from 51.60 ms to 7.48 ms on Nexmark. Each
of the 12 pairs ran the full classic hybrid optimizer in fresh JVMs on CPU
13 with alternating build order. The 95% paired bootstrap interval for the
CPU ratio was 0.133–0.159. Corpus verification shared the VM during the run.
[Waterline pass measurements](evidence/p3-waterline-root-transport.json)

Sending the aggregate list and its live bindings reduced mean main-thread
CPU in `ExpandStreamAggregates` from 271.54 ms to 27.88 ms on classic Nexmark.
The 12 cold JVM pairs alternated build order on CPU 13 while corpus verification
shared the VM. [Aggregate pass measurements](evidence/p3-stream-aggregate-lists.json)

A chain-topology run at `72183b58e` overlapped ASOF corpus and runtime verification.
All 69 pairs agreed on artifacts and diagnostics. Direct/hybrid p95 was
6.752/12.263 s on the array subquery, 22.529/46.318 s on Nexmark and
8.039/16.439 s on the outer join. These timings include contention.
[Chain-topology benchmark](evidence/p3-hybrid-latency.json)

On the earlier ASOF build (`54c227440`), the ratios were 0.961×, 2.551× and 1.369× in workload order. Compiler verification overlapped part of that run. The circuit lowering build at `99f23c273` measured 1.301×, 2.387× and 1.187×, respectively. The preceding checked waterline build at `5a92a1eb3` measured 1.247×, 2.521× and 1.117×. The earlier compact consumer graph build at `f08e3eb5d` measured 1.072×, 2.394× and 1.131× in workload order. The circuit-writer build at `5472764d0` measured 1.246×, 2.112× and 1.214×. [Pair digests and summaries](evidence/p3-hybrid-latency.json)

The static-declaration build at `a039e2fda` measured 1.237×, 2.435× and 1.198× in workload order. The directed limiter comparisons overlapped the beginning of that run. The full corpus and restore runs started after that benchmark.

The isolated snapshot join build at `65fbccc7f` measured 1.239×, 2.843× and 1.189× in workload order.

Reusing lexical scopes during common subexpression elimination reduced the time to
compute alias maps for all 24 rounds of one Nexmark compilation. Across 14 paired
processes the median fell from 32.86 ms to 27.60 ms. The 95% paired bootstrap
interval for the median reduction was 5.09–5.47 ms. Each timed repetition checked
all 24 alias maps. The timer started after decoding the graphs. [CSE measurements](evidence/p3-cse-scopes.json)

On a captured Nexmark fanout rewrite, tracking emitted nodes in a preallocated
hash set reduced the median from 92.26 ms to 85.54 ms. The 95% paired bootstrap
interval for the reduction was 6.49–6.85 ms. Sixteen pairs used identical Cargo
features and produced byte-identical graph replies. This timer covers the
Rust rewrite inside one optimizer pass. [Paired measurements](evidence/p3-fanout-membership.json)

The expression-cache build at `632a0670f` measured 1.277×, 2.235× and 1.236× in workload order.
The shared-expression build at `eb580978e` measured 1.058×, 2.187× and 1.120× in workload order.
The map grouping build at `6db65a1a9` measured 1.350×, 2.334× and 1.074× in workload order.
The preceding decoder build at `b3a0afd8c` measured 1.208×, 2.428× and
1.228× in workload order. On the earlier ASOF retainer build at `fbff97a54`, the ratios were
1.419×, 2.275× and 1.176× in workload order.

On the join-filter build at `77879893f`, all 69 pairs matched. The array subquery took 1.92 s hybrid and 1.57 s direct at p95 (1.223×), Nexmark took 6.40 s and 2.62 s (2.442×), and the outer join took 1.58 s and 1.37 s (1.152×). This run allowed CPUs 0–15. The earlier pinned runs and this run have different scheduling conditions.

The UDF and aggregate eligibility build exceeded the 1.2× ceiling on all three workloads. The earlier build with relational snapshots retained in the JVM measured 1.177×, 2.061× and 1.180× in workload order. Before that change, a separate run measured 1.312×, 1.994× and 1.248× in workload order. Host load varied between runs. The 97-pass build measured 1.175×, 1.980× and 1.241× in workload order. The 96-pass build measured 1.290×, 2.367× and 1.171× in workload order.
The 94-pass build measured 1.303×, 2.693× and 1.230× in workload order. The 91-pass build with live graph encoding reuse measured 1.273×, 2.449× and 1.259×. Before the live codec change, the
91-pass build measured 1.270×, 2.774× and 1.158×. The 89-pass build measured 1.211×,
2.606× and 1.271× in workload order. The corrected 88-pass build measured
1.161×, 3.221× and 1.403×. The 86-pass build measured
1.293×, 2.781× and 1.289× in workload order. The 84-pass build measured
1.344×, 2.995× and 1.017× in workload order. The 83-pass build measured 1.315×,
2.560× and 1.222× in workload order. The 81-pass build measured
1.057×, 3.139× and 1.008× in workload order. The 79-pass build measured
1.079×, 2.470× and 1.218× in workload order. The 78-pass build measured
1.269×, 2.626× and 1.135× in workload order.

Each workload has two warmup pairs and 21 measured pairs. All 69 pairs
matched on diagnostics and output artifacts. The harness alternated compiler
order and rotated workload order. The map grouping, decoder and ASOF retainer runs each used one pinned Linux ARM64 CPU with a warm
filesystem cache on a shared host. The p95 is the twentieth ordered observation out of 21.

The earlier twelve-pass run used Java class directories on a bind mount. The
packaged JAR changed direct Java latency substantially. The gate uses the
packaged comparison. The results retain both classpath profiles, all measured
ratios, artifact and binary identities and the archive paths for raw pairs.
[Paired measurements](evidence/p3-hybrid-latency.json)

On the captured Nexmark input to `CloneOperatorsWithFanout`, reusing unchanged
inner-node field maps reduced median Rust rewrite time from 441.19 ms to 322.27 ms.
Six alternating pairs on one pinned Linux CPU gave a 95% bootstrap interval of
0.690–0.755 for the mean paired ratio. Both versions produced identical serialized
output. The timer covered only the Rust fixed-point rewrite.
[Isolated fanout rewrite](evidence/p3-fanout-rewrite-latency.json)

On the same fanout input, checking shared field maps by identity and moving the
encoded graph into its reply reduced the median time to construct the live
graph from 19.20 ms to 9.33 ms (median of eight process medians). Both binaries
produced the same 621,760 bytes. These timings exclude the JNI envelope and
SQL compilation. [Live graph construction](evidence/p3-live-codec-latency.json)

On the captured Nexmark fanout input, parsing directly into the Rust circuit arena
reduced median decode and validation time from 42.61 ms to 30.42 ms. Both paths
produced identical serialized circuits. Ten alternating pairs on one pinned
Linux ARM64 CPU gave a 95% bootstrap interval of 0.703–0.735 for the ratio of
mean process medians. This measurement excludes JNI and the optimizer passes.
[Decoder timings](evidence/p3-stream-decode-latency.json)

On the same fanout input, borrowing the JSON header strings and reserving space
for each node’s fields reduced the median streaming decode from 22.48 ms to
14.99 ms across 12 alternating pairs. The 95% paired bootstrap interval for the
ratio of mean process medians was 0.654–0.672. Both decoders produced the same
serialized circuit. [Decoder header measurements](evidence/p3-decoder-headers.json)

Writing the Nexmark S3 checkpoint with compact JSON reduced its size from
3,491,925 to 2,624,668 bytes. The median of seven JVM medians was 186.2 ms
with formatted JSON and 156.7 ms with compact JSON on CPU 12. The paired
95% bootstrap interval for the ratio of mean write times was 0.759–0.892.
Each pair produced equal decoded checkpoints. In a separate Nexmark run on CPU 15,
the hybrid compiler with compact checkpoints took 15.657 s at p95 from SQL
to artifacts. Direct Java took 7.567 s (2.069×). The schema, dataflow, Rust
source and stubs matched in both warmups and all 21 measured pairs.
[Checkpoint write measurements](evidence/p3-checkpoint-write.json)

On Nexmark, the five read-only expression analyses can omit replay metadata,
and the two retention analyses can compare unrelated policies from the operator
graph alone. In a paired capture on the 97-pass build, request traffic at the
pass adapter fell from 143,617,231 to 128,736,618 bytes. All five emitted files
matched byte for byte. [JNI byte counts](evidence/p3-analysis-payloads.json)

On the 99-pass compiler, keeping relation snapshots in the calling JVM reduced
request bytes from 135,781,212 to 120,454,899 and reply bytes from 22,830,197
to 11,459,152 across 325 calls for Nexmark. The four compiler artifacts and
the result manifest matched byte for byte. [Paired capture](evidence/p3-retained-relations.json)

On Nexmark, sending the filter predicates reduced the input to
`DecomposeExpensiveFilters` from 2,597,371 bytes across two requests to 89,873
bytes in one request. Median filter-pass time fell from 739 ms to 15 ms over six
alternating pairs. The next pass requiring a full snapshot, `PropagateEmptySources`,
rose from 262 ms to 798 ms. The sum of timed pass calls had medians of 7.16 s
and 7.01 s respectively. All twelve compiles produced byte-identical artifacts and
result manifests. [Paired filter profiles](evidence/p3-filter-predicate-profile.json)

On the same Nexmark input, the UDF and array-aggregate eligibility checks reduced
request bytes from 120,454,899 to 114,217,010. The candidate made 323 calls
against 325 for the baseline. All five files matched. [JNI byte counts](evidence/p3-aggregate-udf-probes.json)

In a separate Nexmark run on the 18-pass compiler, Java Flight Recorder captured 1,054 main-thread
stack samples. Of those, 340 were inside a Rust JNI call, 170 were encoding
or applying pass results in Java and 386 were in the Java Rust printer.
The samples include waits for file writes.

To reproduce, build the release driver and JNI library together, package the
Java compiler with Maven, then run the following on Linux with the three
frozen SQL inputs.

```sh
taskset -c "$BENCH_CPU" python3 crates/sql/scripts/benchmark_live_optimizer.py \
  --compiler target/release/sql2dbsp --classpath "$COMPILER_JAR" \
  --producer "$(git rev-parse HEAD)" --output "$NEW_RESULT_DIR" \
  "$INPUTS"/array-subquery.sql "$INPUTS"/nexmark-suite.sql "$INPUTS"/outer-join.sql
```

## Initial cold-process measurement, 2026-11-16

The baseline uses one fresh Java process. The hybrid uses two sequential fresh
Java processes: SQL to S2, then S2 to the generated Rust workspace. Both paths
include process startup and file I/O. No generated SQL runtime is executed.
Every pair must produce byte-identical workspace files, schema and diagnostics.

| Workload | Direct mean (s) | Hybrid mean (s) | Hybrid/direct mean | Paired bootstrap 95% interval |
|---|---:|---:|---:|---:|
| Outer join | 0.725 | 1.224 | 1.688 | 1.677–1.699 |
| Correlated array subquery | 0.758 | 1.264 | 1.668 | 1.657–1.680 |
| Nexmark suite | 1.421 | 2.378 | 1.673 | 1.664–1.682 |

Each workload has two warmup pairs and eleven measured pairs, alternating which
path runs first. All 39 pairs match. Ratios divide summed costs; the paired
bootstrap uses 10,000 resamples with seed zero. The empirical nearest-rank p95
equals the maximum with eleven samples: direct/hybrid values are 0.737/1.232 s,
0.769/1.274 s and 1.438/2.419 s, respectively. These small samples do not establish
the population's tail latency.

The outer-join, array and Nexmark S2 files contain 81,246, 121,258 and 4,080,189
bytes. Their maximum direct/hybrid child RSS is 209,184/197,784 KiB,
212,764/201,392 KiB and 332,276/435,960 KiB. Sequential child maxima do not measure
the memory of a concurrent service.

The experiment used the Linux ARM64 devcontainer, JDK 21, four allowed CPUs via
`taskset`, and `-Xms128m -Xmx1g`. Every JVM is fresh, but filesystem caches are
warm. VM host load and CPU frequency are uncontrolled. The three selected
workloads use default CLI language options, not their JUnit option matrix.
They do not represent the full corpus.

The measured compiler is frozen at `$SCRATCH/p0-seam-tools-v45`. Raw commands,
resource measurements, outputs, classpath/input hashes and environment details
are in `$SCRATCH/p0-seam-benchmark-v1`. The complete host archive is
`.bench-results/seam-cli/2026-16-11-14-12-c6ede/`, including the base commit,
working-tree diff, untracked sources, inputs and raw results. This archive is
gitignored. `results/summary.json` is the original summary;
`results/summary-quantiles.json` adds quantiles from the same raw observations.

## Reproduction

Prepare a fresh archive under `.bench-results/seam-cli/`, recording the commit,
working-tree diff, untracked source files, environment and description before
running. Keep failed runs. Prepare an input directory containing three `.sql`
files from `$SCRATCH/p0-determinism-v3-input.jsonl`:

- `org.dbsp.sqlCompiler.compiler.sql.simple.OuterJoinTests#testMix/0`
- `org.dbsp.sqlCompiler.compiler.sql.simple.AggregateTests#testArrayConstructor/0`
- `org.dbsp.sqlCompiler.compiler.sql.suites.nexmark.NexmarkTest#testCompile/0`

Require every submission's batch to be zero and join its original SQL with
`\n;\n`. Preserve the case identities and original options alongside the SQL.
In the devcontainer, run:

```sh
python3 $REPO/crates/sql/scripts/benchmark_seams.py \
  $SCRATCH/p0-seam-benchmark-input-v1 $SCRATCH/NEW-RESULT-DIRECTORY \
  --classpath $SCRATCH/p0-seam-tools-v45/classes:$SCRATCH/p0-seam-tools-v6/dependencies.jar \
  --runtime $REPO --samples 11 --warmups 2
```

Use a new output directory and a frozen classpath for each run. Copy the inputs
and complete output directory into the archive. The runner rejects changed
inputs, changed classpaths, failed compilation and differing outputs before
writing its completion record.

## Replay context without SQL initialization

A diagnostic run attributed 329 ms of the small workload's replay to compiler
setup. The replay factory now omits the SQL front end. SQL compilation retains
its original initialization order. Replay rejects accidental front-end access;
removing an internal table updates metadata without touching absent INSERT-test
contents. The first test attempt exposed that cleanup dependency and remains
recorded in `$SCRATCH/p0-replay-context-java-v1.log`. The repair passes 53 Java tests,
including five generated Rust runtime tests.

The same experiment with frozen compiler `$SCRATCH/p0-seam-tools-v46` gives:

| Workload | Direct mean (s) | Hybrid mean (s) | Hybrid/direct mean | Paired bootstrap 95% interval |
|---|---:|---:|---:|---:|
| Outer join | 0.733 | 1.071 | 1.460 | 1.442–1.476 |
| Correlated array subquery | 0.768 | 1.132 | 1.474 | 1.459–1.489 |
| Nexmark suite | 1.427 | 2.249 | 1.575 | 1.565–1.586 |

All 39 pairs match workspace bytes, schema and diagnostics. The empirical
p95 direct/hybrid times are 0.792/1.104 s, 0.787/1.162 s and 1.451/2.281 s.
Maximum direct/hybrid child RSS is 201,436/204,584 KiB, 202,520/199,204 KiB and
331,932/445,980 KiB. S2 file sizes are unchanged. The direct and hybrid paths
are paired within each run; the two compiler versions were measured in
successive runs, not randomized across versions.

The second archive is `.bench-results/seam-cli/2026-16-11-14-26-c6ede/`; raw
container output is `$SCRATCH/p0-seam-benchmark-v2`. The inputs, affinity, JVM limits,
warmups and sample counts match the first run. Both runs finished before the
full-corpus correctness jobs started. The same workload and environment
limitations apply. The remaining measured overhead still warrants a process
lifetime/transport design decision before committing to the production target.

## Native BIGINT keys, 2026-11-16

The [key experiment](native-probe/README.md#key-sortmerge-measurement) completed
594 paired observations: 31 measured pairs and two warmups for each of eighteen
configurations. Every stable sort and merge output matches. The release binary
ran on one allowed CPU; replay workers were suspended for eight seconds and
resumed automatically. Their resident memory remained allocated. VM host load
and frequency were uncontrolled.

The table reports mean **component sums**: direct sort plus merge, versus key
encoding plus byte-key sort plus merge. Input/oracle preparation, initial index
allocation and key destruction are excluded. It is not an end-to-end pipeline
latency. Ratios below one favor normalized keys. The paired bootstrap uses
10,000 resamples with seed zero. Do not aggregate these distributions into one
speedup.

| Rows | Fields | Distribution | Direct total (ms) | Encoded total (ms) | Encoded/direct | Paired 95% interval |
|---:|---:|---|---:|---:|---:|---:|
| 4,096 | 1 | CommonPrefix | 0.179 | 0.175 | 0.982 | 0.963–1.001 |
| 4,096 | 1 | Duplicates | 0.129 | 0.106 | 0.824 | 0.800–0.849 |
| 4,096 | 1 | Uniform | 0.178 | 0.177 | 0.993 | 0.977–1.013 |
| 4,096 | 4 | CommonPrefix | 0.498 | 0.201 | 0.404 | 0.399–0.409 |
| 4,096 | 4 | Duplicates | 0.198 | 0.138 | 0.697 | 0.691–0.703 |
| 4,096 | 4 | Uniform | 0.206 | 0.207 | 1.004 | 0.993–1.019 |
| 4,096 | 12 | CommonPrefix | 1.303 | 0.294 | 0.226 | 0.223–0.228 |
| 4,096 | 12 | Duplicates | 0.365 | 0.189 | 0.517 | 0.512–0.522 |
| 4,096 | 12 | Uniform | 0.209 | 0.268 | 1.282 | 1.264–1.301 |
| 65,536 | 1 | CommonPrefix | 3.609 | 3.426 | 0.949 | 0.936–0.961 |
| 65,536 | 1 | Duplicates | 2.029 | 1.496 | 0.737 | 0.727–0.751 |
| 65,536 | 1 | Uniform | 3.569 | 3.403 | 0.953 | 0.947–0.960 |
| 65,536 | 4 | CommonPrefix | 9.946 | 4.068 | 0.409 | 0.407–0.411 |
| 65,536 | 4 | Duplicates | 3.128 | 2.356 | 0.753 | 0.748–0.758 |
| 65,536 | 4 | Uniform | 4.229 | 4.137 | 0.978 | 0.974–0.983 |
| 65,536 | 12 | CommonPrefix | 25.977 | 6.154 | 0.237 | 0.236–0.238 |
| 65,536 | 12 | Duplicates | 5.747 | 3.338 | 0.581 | 0.576–0.586 |
| 65,536 | 12 | Uniform | 4.357 | 5.149 | 1.182 | 1.172–1.193 |

The twelve-field uniform workloads lose 18–28% after paying for encoding,
despite faster sort comparisons with reused keys. Common prefixes make the
field comparator examine more fields and favor normalized keys. Several small
workloads have intervals spanning one, so no gain is resolved there. Single-field
CommonPrefix and Uniform use identical input generation. The baseline is a
dynamic field comparator over the same batch storage, not generated typed Rust
tuples. These measurements cannot select a universal key representation.

The twelve-field, 65,536-row key buffer adds **6.75 MiB** to **6.5 MiB** of batch
payload/NULL storage; vector metadata, sort scratch and outputs are additional.
No total RSS or archive/checkpoint measurement is claimed. Per-phase means,
reused-key ratios, source/binary hashes and limitations are in the
[certificate](evidence/native-key-sort-merge.json).

Raw samples, build provenance, the replay pause record and the source snapshot
are archived at `.bench-results/native-keys/2026-16-11-14-56-c6ede/`. The earlier
14:45 archive records a cancelled deferred wait; it contains no benchmark run.
The experiment does not close N1/N2: ten-program C7, strings/decimals and other
key types, DBSP integration, archive comparison and checkpoint restore remain.

## Warm-process file seam, 2026-11-18

The [warm-process certificate](evidence/seam-warm.json) executes direct and
split compilation in one JVM, constructing a fresh compiler for each command.
It removes JVM startup from command latency but retains S2 and output file I/O.
Five warmup pairs precede 31 measured pairs per workload; the order alternates.
All **108 pairs** match workspace files, schema, and diagnostics exactly.

| Workload | Direct mean (ms) | Split mean (ms) | Split/direct | Paired 95% interval |
|---|---:|---:|---:|---:|
| Outer join | 9.315 | 19.226 | 2.064 | 1.939–2.211 |
| Correlated array subquery | 12.234 | 27.671 | 2.262 | 2.062–2.485 |
| Nexmark suite | 191.296 | 1,318.328 | 6.892 | 6.112–7.696 |

Empirical p95 direct/split values are 14.185/30.372 ms, 15.359/44.276 ms,
and 246.765/1,945.506 ms. The shared JVM's maximum RSS is 800,308 KiB;
it cannot be attributed separately to either path. These samples do not
establish production tail latency. The measured split path exceeds the plan's
1.2× target on all three workloads, but this file experiment is not the actual
production Rust/Java architecture or an approved G7/G10 evaluation.

The Nexmark head averages 1,000.245 ms and its tail 318.083 ms. GC collection
time totals 693 ms across the 31 measured heads, so GC alone does not explain
the roughly 31 seconds spent there. The follow-up JFR profile identifies the
shared SQL-renderer's alias allocation as a source of growing work; it is a
separate diagnostic run, not a benchmark observation.

Timing ran after the full S1 replay and archive jobs finished, while other
container work was paused. The host is an Apple M5 Pro (18 cores, 64 GiB RAM);
the Linux ARM64 guest used JDK 21, four allowed CPUs and `-Xms128m -Xmx1g`.
VM host scheduling and frequency remain uncontrolled. Inputs use CLI defaults,
and the experiment measures no Rust mid-end or IPC. The fixed warmup count
cannot establish JIT/GC stationarity.

The complete archive is `.bench-results/seam-warm/2026-18-11-00-54-c6ede/`,
including raw per-command times, GC and heap counters, inputs, source/classes,
dependency JAR, environment, working-tree snapshots, and exact equality
artifacts. The frozen compiler predates the later diagnostic-capture and ROW
selector repairs. Historical cold and warm runs remain separate evidence.

## Renderer lifetime repair

The follow-up [certificate](evidence/seam-warm-renderer.json) records a fresh
`RelToSqlConverter` for each complete SQL conversion. The old JVM-wide converter
retained aliases between unrelated renderings. Two regression tests fail on the
old build with changing alias names and pass after the repair; 35 current-source
Maven tests also pass, including S2/S3 replay and metadata preservation.
Independent review confirmed that alias uniqueness remains scoped to the whole
query and each entry point preserves its formatting and fallback behavior.

A diagnostic JFR recording of the old build contains 433 execution samples,
320 with `SqlValidatorUtil.uniquify` on the stack. This profile ran separately
from timing. It supported the lifetime repair; its latency is not used in the
benchmark results.

Repeating the same schedule on a frozen build with only the two production
renderer classes changed gives:

| Workload | Direct mean (ms) | Split mean (ms) | Split/direct | Paired 95% interval |
|---|---:|---:|---:|---:|
| Outer join | 8.052 | 14.077 | 1.748 | 1.622–1.894 |
| Correlated array subquery | 10.862 | 19.623 | 1.807 | 1.764–1.853 |
| Nexmark suite | 182.455 | 385.329 | 2.112 | 2.085–2.141 |

All 108 pairs remain byte-equal. Nexmark's head falls from 1,000.245 ms to
87.972 ms; its tail averages 297.357 ms. Empirical direct/split p95 values are
10.351/17.472 ms, 13.201/24.058 ms, and 210.774/449.988 ms. Shared-process maximum
RSS is 678,912 KiB. The two versions ran in successive idle windows, not a
randomized version comparison; the other workload/environment limitations
still apply. Ratios remain above 1.2×, so this experiment does not pass the
production target or approve a budget.

The follow-up archive is
`.bench-results/seam-warm/2026-18-11-01-55-c6ede/`. Its `raw.tar.gz` contains
50,884 files, including all results, frozen sources/classes, dependency JAR,
profile, failed old-control tests, repaired tests, and setup-attempt evidence.
A single-pass verifier checks the archive hash, all classpath hashes, and
rechecks all 108 output/schema/diagnostic pairs. `verify.py` reproduces that
verification without extracting the archive.

## Eight-workload standalone Java baseline

The standalone CLI compiled eight fixed programs in classic and Gen-2 modes.
The suite adds ASOF, decimal and string aggregation, a CSV connector, a keyed
table, and EXCEPT ALL to the original outer-join, correlated-array and Nexmark
programs. Each mode ran 31 measured compilations and five warmups per
workload, both in fresh JVMs and in a warmed JVM. All 1,152 compilations
matched their mode and workload's cold reference on schema and diagnostics,
and on exact classic Rust bytes or canonical Gen-2 graphs.

| Program | Classic cold p50/p95 (ms) | Classic warm p50/p95 (ms) | Gen-2 cold p50/p95 (ms) | Gen-2 warm p50/p95 (ms) |
|---|---:|---:|---:|---:|
| Decimal and string aggregate | 737.2 / 745.3 | 7.2 / 9.2 | 735.9 / 743.8 | 6.7 / 8.4 |
| Correlated array | 753.3 / 765.5 | 8.4 / 11.0 | 735.7 / 749.8 | 7.1 / 10.7 |
| ASOF | 754.0 / 768.9 | 9.1 / 11.4 | 748.4 / 757.7 | 7.4 / 10.0 |
| CSV connector | 686.9 / 701.7 | 4.0 / 5.2 | 680.0 / 711.6 | 3.5 / 4.7 |
| Keyed table | 694.3 / 700.6 | 4.5 / 5.6 | 690.0 / 701.2 | 3.4 / 4.5 |
| Nexmark suite | 1,331.1 / 1,345.2 | 124.7 / 157.0 | 1,333.4 / 1,350.5 | 111.9 / 164.8 |
| Outer join | 715.6 / 736.1 | 6.3 / 9.1 | 711.5 / 725.9 | 6.1 / 9.2 |
| EXCEPT ALL | 674.5 / 685.2 | 3.7 / 5.5 | 675.4 / 683.0 | 3.4 / 6.3 |

Peak cold child RSS was 361,300 KiB for classic and 440,592 KiB for Gen-2.
The shared warm JVMs peaked at 556,488 and 656,768 KiB. The Linux ARM64
devcontainer used four CPUs per JVM and a 1 GiB heap limit. Filesystem caches
were warm and VM scheduling and CPU frequency were uncontrolled. The
standalone profile uses CLI defaults and stops at artifact emission. It leaves
pipeline resource usage, concurrency, cancellation, runtime throughput and
state size to separate experiments.

Reproduce via `scripts/benchmark_java_baseline.py` using the archived inputs,
classpath and comparator. The [archive index](evidence/java-baseline-archive.json)
pins the raw schedule, observations, outputs and the initial smoke-test failure
caused by malformed quoting in the connector input. The remaining resource
budgets still require approval.

## Eight-workload incremental Java baseline

The same suite ran with the pipeline manager's incremental flags and
dataflow output. Classic emitted the multi-crate Rust workspace and Gen-2
emitted circuit IR. All 1,152 compilations matched the mode and workload's
cold reference on schema, diagnostics, dataflow and output artifacts. The
run used 31 measured trials and five warmups per mode, lifetime and workload.

| Program | Classic cold p50/p95 (ms) | Classic warm p50/p95 (ms) | Gen-2 cold p50/p95 (ms) | Gen-2 warm p50/p95 (ms) |
|---|---:|---:|---:|---:|
| Decimal and string aggregate | 783.4 / 864.1 | 11.3 / 15.8 | 781.2 / 798.7 | 7.3 / 9.6 |
| Correlated array | 798.1 / 854.2 | 12.9 / 18.0 | 791.5 / 809.6 | 8.7 / 12.6 |
| ASOF | 823.0 / 957.6 | 16.8 / 21.8 | 808.3 / 824.7 | 9.9 / 12.6 |
| CSV connector | 721.0 / 787.0 | 6.5 / 10.8 | 723.0 / 747.2 | 4.2 / 6.1 |
| Keyed table | 729.3 / 911.9 | 7.0 / 9.1 | 732.1 / 748.6 | 4.2 / 5.7 |
| Nexmark suite | 1,781.6 / 1,916.7 | 364.7 / 444.4 | 1,595.0 / 1,628.1 | 217.0 / 255.5 |
| Outer join | 764.0 / 848.5 | 10.5 / 14.6 | 754.8 / 779.1 | 7.3 / 9.4 |
| EXCEPT ALL | 704.4 / 810.8 | 6.4 / 9.1 | 707.8 / 722.2 | 3.8 / 5.4 |

Peak cold child RSS was 432,328 KiB for classic and 447,432 KiB for Gen-2.
The separate warm JVMs peaked at 747,688 and 668,576 KiB. The run retained
all samples, including the interval during which a verified archived
capture was removed from the devcontainer to free disk space. The maintenance
log gives the time and free space. These timings end at artifact emission,
before `rustc` or circuit execution.

Use `--pipeline-runtime $REPO` with the baseline runner to
reproduce this profile. The [completion record](evidence/java-pipeline-baseline.json)
links the suite, output and classpath.

### Concurrent workers and cancellation

A cold-worker pilot ran 96 incremental compilations across four workloads
and both output modes. The groups used one, two or four process slots on
the same four CPUs. Every output matched its cold baseline. Peak RSS is a
sampled sum of per-process RSS and can count shared pages more than once.

| Mode | Slots | Batches | Median batch (s) | Peak summed RSS (KiB) |
|---|---:|---:|---:|---:|
| Classic | 1 | 16 | 0.817 | 423,332 |
| Classic | 2 | 8 | 1.547 | 438,432 |
| Classic | 4 | 4 | 2.846 | 831,508 |
| Gen-2 | 1 | 16 | 0.799 | 440,748 |
| Gen-2 | 2 | 8 | 1.448 | 456,520 |
| Gen-2 | 4 | 4 | 2.605 | 833,988 |

Twelve Nexmark compilations were cancelled by process group, at 50 or 300 ms
after Java started. Kill-to-reap time ranged from 3.68 to 9.56 ms and each
process group was gone after reaping. These are CLI worker measurements.
G7 still needs the deployment and generated-circuit measurements and
approved budgets.

## G10 resource calibration

With a 1 GiB virtual-address-space limit and a 128 MiB per-file limit,
the parser processed 27,560 corpus-derived inputs in 0.90 CPU seconds
and peaked at 17,676 KiB child RSS. The A binder processed 20,480 input
programs in 0.17 CPU seconds and peaked at 15,516 KiB. The circuit decoder
accepted 50 original graphs and rejected all 50 duplicate-identity variants.
These runs use a finite deterministic mutation set and include worker launch
overhead in the resource observations.

The first combined parser run hit its 120-second deadline on the depth
fixtures. Isolated runs with a two-second deadline narrowed the cause to
stock sqlparser 0.62. It timed out on nested arrays at depths 128, 512,
1,024 and 4,096. Stock 0.64 and Feldera's 0.64 parser returned on all 15
depth fixtures. The Feldera parser was exercised through the A binder entry
point. It returned an explicit recursion-limit error on the deeper inputs.
The comparative failure remains part of the result.

The structural calibration accepted all 100 original circuits and rejected
600 mutations covering operator identities, output ports and malformed JSON.
The earlier comparator accepted the nonexistent output-port fixture. The
strict decoder also accepted 13,776 archived optimizer observations.
The 700 local debug-build checks used 1.02 child CPU seconds and 46,180 KiB
peak child RSS under a 1 GiB address-space limit.
[Decoder calibration](evidence/decoder-port-validation.json)

The release-mode CPU-minute pilots processed 5,930,944 parser inputs,
5,350,592 binder inputs and 84,640 circuit inputs. All workers exited
normally and completed their batches within the two-second cap.
Peak worker RSS ranged from 17,884 to 26,508 KiB. Each request in
this run contains 32 mutations, and the maximum observed request latency
was 32.8 ms.
[CPU-minute run](evidence/resource-calibration-extended.json)

The CPU-hour run used one pinned CPU per release worker and the same
two-second batch deadline. All targets reached 3,600 worker CPU seconds
and exited normally. Attempts include repeated controls and mutations.

| Target | Attempts | Peak worker RSS (KiB) | Longest batch (ms) |
|---|---:|---:|---:|
| Feldera parser | 351,746,464 | 22,656 | 13.5 |
| Scoped A binder | 310,597,696 | 17,676 | 13.1 |
| Canonical circuit decoder | 4,993,344 | 26,312 | 50.2 |

The run covers the archived probe worker, including its then-current binder
scope. Budget approval, deployment worker validation, the engine-build matrix
and artifact consumer tests remain open.
[CPU-hour run](evidence/resource-calibration-cpu-hour.json)

The calibration record lists the inputs, outputs, measured limits and
executables. [Calibration record](evidence/resource-calibration.json)

## Mixed text, decimal and BIGINT keys

The mixed-key prototype encodes nullable UTF-8, fixed-scale decimal mantissas
and BIGINT in one ordered key. A separate devcontainer test compares
1,742,400 pairs against the runtime's typed order, including Unicode,
embedded NULs, text-prefix boundaries, signed extrema and all 64 direction
and NULL-placement policies.

The release benchmark ran on one allowed CPU and verified each stable sort
and merge against field-by-field comparison. The six workloads use 31 measured
pairs and two warmups apiece. Costs include encoding for the normalized path.
They exclude input preparation and key destruction.

| Rows | Distribution | Direct sort + merge (ms) | Encode + sort + merge (ms) | Normalized/direct | Paired 95% interval |
|---:|---|---:|---:|---:|---:|
| 4,096 | Common prefix | 0.336 | 0.422 | 1.255 | 1.242–1.270 |
| 4,096 | Duplicates | 0.173 | 0.197 | 1.135 | 1.120–1.150 |
| 4,096 | Uniform | 0.212 | 0.286 | 1.353 | 1.326–1.381 |
| 65,536 | Common prefix | 7.684 | 8.965 | 1.167 | 1.141–1.191 |
| 65,536 | Duplicates | 2.958 | 3.492 | 1.181 | 1.136–1.210 |
| 65,536 | Uniform | 4.556 | 5.918 | 1.299 | 1.289–1.311 |

Total component cost rose 13–35% in these synthetic workloads. The report
separately records reused-key sort and merge, encoding time and payload bytes.
The [certificate](evidence/native-mixed-keys.json) links the raw measurements,
runtime ordering test and executable archive.
Run `scripts/benchmark_keys.py --mixed` against the release `key_benchmark`
example to reproduce the measurements.

### Index-key types from the ten frozen cases

All 858 paired sorts and merges agree with typed field ordering for the
five explicit index-key types. The 26 synthetic workloads each ran 31
measured pairs and two warmups at 4,096 or 65,536 rows. The normalized path
includes encoding.

| Selected key type | Workloads | Normalized/direct total range |
|---|---:|---:|
| Empty tuple | 2 | 4.028–5.030 |
| Single INTEGER | 6 | 3.284–4.873 |
| Two INTEGERs | 6 | 1.822–2.702 |
| Nullable DECIMAL(6,2) | 6 | 2.462–3.498 |
| Unsigned time | 6 | 3.420–4.926 |

The first run's validator rejected a zero-duration encode sample for the
empty tuple. The repaired validator accepts sub-tick timing for that
zero-byte operation and preserves the positive timing checks elsewhere.
End-to-end DBSP performance remains open. Reproduce with
`scripts/benchmark_keys.py --corpus` and the release example.
[Index-key evidence](evidence/native-corpus-index-keys.json)

## Paired native Unicode projection

The [measurement archive](evidence/native-runtime-benchmark-archive.json)
holds 31 paired runs per batch size and 15 generated-crate rebuilds. Each
runtime sample starts a fresh process pinned to the same Linux ARM64 CPU with
one worker. Both engines use full steps and accumulate through the same DBSP
output reader. The harness verifies every weighted output row before five
warmup steps. It times the remaining 200 or 50 steps, including input append
and output consolidation.

| Rows per step | Engine | Throughput p50, rows/s | Mean step latency per run, p50 / p95 (ms) | Peak RSS p50 (MiB) |
| ---: | --- | ---: | ---: | ---: |
| 64 | Classic | 245,075 | 0.261 / 0.264 | 36.4 |
| 64 | Native | 276,631 | 0.231 / 0.233 | 41.0 |
| 4,096 | Classic | 521,492 | 7.854 / 7.926 | 38.5 |
| 4,096 | Native | 697,532 | 5.872 / 5.928 | 43.1 |

Native circuit initialization takes 8.39–8.68 ms median, including Cranelift
code generation, system linking, loading and circuit startup. Classic starts
an already-loaded circuit in 1.79–1.87 ms. Building the classic shared object
with warm dependencies takes 1.599 s median and 1.619 s empirical p95, including
Cargo, rustc and linking. All results use the unoptimized Rust dev profile
with debug info disabled. These results cover a stateless Unicode projection.
The optimized deployment suite and its state-size measurements remain open
for C13. [Measurement certificate](evidence/native-runtime-benchmark.json)

## Paired incremental COUNT DISTINCT

The frozen `emptyAggregate` program seeds 16,384 distinct keys. Half of each
update changes an existing weight and the rest adds or removes distinct keys.
Two steps return the circuit to its starting state. Both engines verify every
signed output delta and the empty error output. After six warmup steps, each
sample times 40 or 20 full transactions, including input append and output
consolidation. Setup, seed loading, and checkpoint creation have separate costs.

The run uses 31 pairs per batch size, alternating engine order on one Linux
ARM64 CPU. Both engines use one worker and force spill with zero thresholds.
The test uses the Rust dev profile with debug info and incremental compilation
disabled. The native probe compiles the predicate at initialization and reuses
DBSP's aggregate operators.

| Updates per step | Engine | Throughput p50, rows/s | Mean step latency per run, p50 / p95 (ms) | Peak RSS p50 (MiB) |
| ---: | --- | ---: | ---: | ---: |
| 256 | Classic | 49,066 | 5.217 / 5.249 | 40.9 |
| 256 | Native | 43,604 | 5.871 / 5.936 | 46.8 |
| 2,048 | Classic | 64,678 | 31.665 / 33.037 | 46.7 |
| 2,048 | Native | 58,185 | 35.198 / 35.538 | 54.9 |

Median paired latency is 12.8% higher at 256 updates and 10.8% higher at
2,048. Native initialization takes 8.43–8.89 ms median, compared with
2.79–2.81 ms in the already-compiled classic circuit. Both engines commit
a checkpoint after every sample. The sorted storage file sizes agree in
all 62 pairs, totaling 255,639 and 282,775 bytes for the two batch sizes.
This measures the forced-spill storage footprint for the selected circuit.
Optimized production performance and byte-level checkpoint parity remain
separate requirements.
[Measurement certificate](evidence/native-count-benchmark.json)

## Optimized native calibration

The release-profile run pins both engines to one Linux ARM64 CPU and uses
one DBSP worker. Each row summarizes 31 paired fresh processes with
alternating engine order. Latency is the mean full-step duration within a
process, then summarized across processes. Both workloads check their
expected output. COUNT DISTINCT forces spill and checks every signed update.

| Workload | Rows per step | Classic / native throughput p50 (rows/s) | Classic / native step p95 (ms) | Classic / native peak RSS p50 (MiB) | Paired native/classic median step time (95% bootstrap interval) |
|---|---:|---:|---:|---:|---:|
| Unicode projection | 64 | 1,570,980 / 1,665,828 | 0.042 / 0.040 | 11.22 / 13.16 | 0.942 (0.934–0.947) |
| Unicode projection | 4,096 | 5,614,311 / 6,625,436 | 0.737 / 0.623 | 13.35 / 15.16 | 0.845 (0.844–0.848) |
| COUNT DISTINCT | 256 | 275,676 / 242,824 | 0.998 / 1.104 | 27.78 / 32.29 | 1.132 (1.126–1.138) |
| COUNT DISTINCT | 2,048 | 671,139 / 592,886 | 3.120 / 3.547 | 33.28 / 40.29 | 1.135 (1.132–1.138) |

Native Unicode initialization, including code generation, linking, loading
and circuit startup, takes 6.84–6.91 ms at p50. Classic initialization
takes 1.29–1.36 ms with the circuit code already loaded. Fifteen warm-dependency
rebuilds of the optimized classic shared library take 14.28 s at p50 and
15.46 s at empirical p95. These timings exclude the common SQL front end.

At the two COUNT DISTINCT sizes, the classic checkpoint directories are
259,493 and 285,481 bytes. The corresponding native directories are each
20 bytes smaller in all pairs. A follow-up file inventory attributes the
difference to `dependencies.json` and shows identical spill file lengths.
Peak RSS comes from a small native parent process. Earlier samples with
an inherited Python process RSS floor are retained in the archive.

[Measurement certificate](evidence/native-c13-optimized.json)

### Nullable SUM accumulator

The forced-spill SUM benchmark uses the original generated SQL circuit and
changes only the accumulator's archive adapter on the native path. It alternates
insertion and retraction of distinct input rows, half of which have a NULL
aggregate argument. Both engines check exact signed output and the empty error
stream on every transaction. All 124 fresh-process samples use an optimized
build, one pinned Linux ARM64 CPU and one DBSP worker.

| Rows per step | Classic / native throughput p50 (rows/s) | Classic / native step p95 (ms) | Classic / native peak RSS p50 (MiB) | Paired native/classic median step time (95% bootstrap interval) |
|---|---:|---:|---:|---:|
| 256 | 112,315 / 111,975 | 2.333 / 2.348 | 23.59 / 24.85 | 1.002 (0.996–1.007) |
| 2,048 | 807,421 / 807,133 | 2.628 / 2.576 | 27.29 / 28.60 | 1.002 (0.997–1.008) |

Each checkpoint directory is 10,721 bytes, with identical spill file lengths.
Startup through the first output takes 3.43–3.55 ms at p50 for classic and
9.19–9.20 ms for native, including generation of the native archive writer.
The owner approved C13 limits for the measured Linux ARM64 profile and kept Track N open. The deployed workload mix and target hardware remain open. [Approved limits](P0-REBASELINE.md#approved-devcontainer-budgets)
[Nullable SUM measurement certificate](evidence/native-c13-nullable-sum.json)

The four-worker follow-up uses four pinned ARM64 CPUs and the same force-spill
configuration. The 124 optimized fresh-process measurements use the same
input batches and per-transaction assertions. Step p95 is the 95th
percentile of each process's average step latency.

| Rows per step | Classic / native throughput p50 (rows/s) | Classic / native step p95 (ms) | Classic / native peak RSS p50 (MiB) |
|---|---:|---:|---:|
| 256 | 19,252 / 19,263 | 15.014 / 13.680 | 54.27 / 55.59 |
| 2,048 | 150,228 / 149,753 | 18.621 / 17.836 | 66.88 / 68.22 |

Checkpoint directories are 1,514 bytes for each sample, and every pair
has identical spill-file lengths. Startup through first output is
6.41–6.52 ms at p50 for classic and 12.62–12.69 ms for native.
[Four-worker SUM measurement](evidence/native-c13-sum-four-workers.json)

### Four-worker COUNT DISTINCT

The four-worker COUNT DISTINCT follow-up uses the same four pinned CPUs and
force-spill configuration. All 124 optimized fresh-process samples pass the
signed-bag and error-stream assertions for every transaction.

| Rows per step | Classic / native throughput p50 (rows/s) | Classic / native step p95 (ms) | Classic / native peak RSS p50 (MiB) |
|---|---:|---:|---:|
| 256 | 10,041 / 8,834 | 44.082 / 46.584 | 98.48 / 106.49 |
| 2,048 | 88,015 / 79,183 | 35.069 / 42.384 | 106.72 / 118.29 |

At 2,048 rows per step, the p95 ratio is 1.209 against the approved
1.20 limit. These percentiles describe process means. Native checkpoint
directories are consistently 89 bytes smaller. The sorted spill lengths
in each pair differ only by one byte in the smallest file.
[Four-worker COUNT DISTINCT measurement](evidence/native-c13-count-four-workers.json)

The same binary, CPU set and 124-sample protocol produced a replication.
Native median throughput was 88.5% and 90.2% of classic at 256 and 2,048 rows,
respectively. The p95 ratios were 1.095 and 1.091. At 2,048 rows the two runs
straddle the approved p95 limit, so the current data do not establish a
consistent pass. Both sets of raw measurements are retained.
[Four-worker COUNT DISTINCT replication](evidence/native-c13-count-four-workers-replication.json)

The median of the paired process latency ratios is 1.108–1.111 across both
batch sizes and runs. A four-pair block resample puts the original
2,048-row p95 ratio at 0.935–1.209 and the replication at 1.073–1.120
over the central 95% of draws. These intervals describe the observed
devcontainer runs. The original tail leaves the approved 1.20 ceiling
unresolved.
[Paired latency analysis](evidence/native-count-paired-uncertainty.json)

### COUNT DISTINCT transaction latency

The earlier samples summarized each process's mean step time. In this
follow-up each process records all measured transactions after warmup.
Both profiles use paired release binaries and the same four CPUs, input
batches, forced-spill settings and signed-bag assertions.

| Profiling | Rows per step | Classic / native transaction p95 (ms) | Native p95 / classic |
|---|---:|---:|---:|
| Generated default | 256 | 44.008 / 53.180 | 1.208 |
| Generated default | 2,048 | 35.236 / 43.118 | 1.224 |
| Disabled in both engines | 256 | 31.969 / 34.211 | 1.070 |
| Disabled in both engines | 2,048 | 25.107 / 28.146 | 1.121 |

The generated default exceeds 1.20 at both batch sizes. The unprofiled
repeat meets the limit on this workload. The Java generator enables heap profiling in its Rust preamble. The
profiled result remains relevant to that default configuration.

A sampled allocator profile identified per-row allocation while packaging
native inputs. A fixed-width batch candidate reduced transaction p95 by
1.6% at 256 rows and 1.1% at 2,048 rows in 21 paired triples per size.
The paired bootstrap intervals include equal latency at both sizes, so
the candidate was reverted. All timed processes preserve signed outputs
and the native checkpoint sizes. [Measurement and experiment record](evidence/native-count-transaction-latency.json)

The DBSP runtime counters attribute approximately 64–67% of summed worker
runtime to storage metadata waits in the profiled host-bind cases. The
native input adapter records about 0.48–0.49 seconds of inclusive operator
time across four workers over 87 transactions, including warmup. This
attribution run enables DBSP CPU profiling and serves to locate costs.

Changing where the same executable writes forced-spill state gives these
transaction p95 ratios. Each cell uses 21 fresh-process pairs.

| State location | Profiling | 256 rows | 2,048 rows |
|---|---|---:|---:|
| Linux overlay storage | Generated default | 1.041× | 1.052× |
| Linux overlay storage | Disabled | 1.069× | 1.037× |
| Linux tmpfs | Generated default | 1.020× | 1.056× |
| Linux tmpfs | Disabled | 1.041× | 1.046× |

All four storage and profiling combinations meet the approved p95 ratio
for this forced-spill workload. Both engine outputs match on every
transaction. The original host-bind results remain in the record.
[Storage sensitivity measurements](evidence/native-count-storage-sensitivity.json)

The host-bind repeat with the current layer reader and writer meets the
limits for both batch sizes. Native transaction p95 was 1.097× classic
at 256 rows and 1.083× at 2,048 rows. The upper bounds of the paired
95% bootstrap intervals were 1.112× and 1.108×, respectively. Both engines
ran faster on the repeat. The two runs therefore establish variation in
the host-bind profile. The earlier threshold excursions remain part of
the calibration record. [Host-bind repeat](evidence/native-count-storage-recheck.json)

## Warm 24-placement optimizer replay

Three set-output programs run through S3 in one warm JVM per engine on a
single pinned Linux ARM64 CPU. Each workload and engine has six warmup and 31
measured triples. Each triple compiles with direct Java, Java with the replay
codec, and Rust replacing the 24 selected placements with Java between them.
The schedule rotates the order. The measurement starts before SQL submission
and ends at S3. All 444 graph and diagnostic comparisons pass outside the
measurement.

| Engine | Workload | Direct p50 / p95 (ms) | Java codec p50 / p95 (ms) | Rust replay p50 / p95 (ms) |
|---|---|---:|---:|---:|
| Classic | Integer union | 7.56 / 14.32 | 60.13 / 86.87 | 563.15 / 598.43 |
| Classic | Lateness | 8.59 / 16.97 | 68.56 / 104.41 | 593.37 / 646.63 |
| Classic | Two tables with weight validation | 5.95 / 11.81 | 49.70 / 84.58 | 527.64 / 618.30 |
| Gen-2 | Integer union | 6.87 / 13.62 | 53.58 / 89.22 | 570.28 / 620.21 |
| Gen-2 | Lateness | 9.59 / 13.99 | 70.90 / 119.88 | 595.89 / 662.19 |
| Gen-2 | Two tables with weight validation | 5.22 / 11.03 | 48.55 / 80.87 | 537.10 / 583.87 |

Rust replay p95 is 38.1–52.9 times direct. Both replay variants include
intermediate graph writes and Java decoding. The Rust variant launches a
dev-profile process for each replaced invocation. The benchmark measures this
traced replay path up to S3. Generated artifact emission and the production hybrid
1.2× gate remain separate. Raw timings, paired median ratios with bootstrap
intervals and every graph are archived.
[Scheduled optimizer measurements](evidence/scheduled-optimizer-benchmark.json)

### Reused Rust process

The four-way follow-up adds a reused Rust process and uses the same release
binary for both Rust paths. Each warm JVM runs eight warmup and 32 measured
groups for each workload. The schedule rotates the four modes. Per-pass
graph files and Java decoding remain in the timed region. The run verifies
all 720 graph and diagnostic pairs outside the timed region.

| Engine | Workload | Direct p50 / p95 (ms) | Java codec p50 / p95 (ms) | One-shot Rust p50 / p95 (ms) | Reused Rust p50 / p95 (ms) |
|---|---|---:|---:|---:|---:|
| Classic | Integer union | 6.53 / 12.67 | 53.12 / 85.97 | 142.30 / 157.97 | 128.76 / 173.55 |
| Classic | Lateness | 6.35 / 13.33 | 60.35 / 87.36 | 162.15 / 217.18 | 143.85 / 159.90 |
| Classic | Two tables with weight validation | 3.95 / 8.44 | 41.26 / 80.99 | 133.19 / 172.35 | 119.95 / 158.43 |
| Gen-2 | Integer union | 6.38 / 10.05 | 49.30 / 79.16 | 143.61 / 168.69 | 126.90 / 164.65 |
| Gen-2 | Lateness | 6.70 / 13.05 | 60.22 / 85.47 | 160.67 / 185.43 | 140.11 / 163.95 |
| Gen-2 | Two tables with weight validation | 3.72 / 10.70 | 43.11 / 79.80 | 134.04 / 193.87 | 118.23 / 196.58 |

Median paired latency falls 11–12% across all six workload and engine
combinations. The paired bootstrap intervals exclude parity with one-shot Rust
in each combination. Empirical p95 improves in four and increases in two.
The Java codec control also spends several times the direct compile latency.
The measurements cover the traced test harness. The production hybrid 1.2×
gate remains open.
[Reused worker evidence](evidence/reused-optimizer-worker.json)

## Warm 44-placement optimizer replay

The same three workloads run in both engine modes with 44 replaced placements.
Each storage profile contains 768 measured and 192 warmup compilations across
direct Java, Java codec replay, one-shot Rust and a reused Rust worker.
All 1,440 graph and diagnostic comparisons pass. The devcontainer pins each
warm JVM and its child processes to one CPU.

| Per-pass file storage | Reused Rust p95 divided by direct Java p95 | Java codec p95 divided by direct Java p95 |
|---|---:|---:|
| Host-backed files | 53.7–73.6× | 39.4–51.4× |
| Devcontainer memory-backed files | 42.7–57.4× | 32.4–45.6× |

The replay pays for a wire crossing, graph validation and Java reconstruction
at every replaced placement. It exceeds 1.2× in both storage profiles. These
measurements cover warm S3 replay. The production hybrid still needs a
measurement with its complete typed prefix and Java tail.
[44-placement measurements](evidence/optimizer-44-warm-benchmark.json)

### Four passes in one Rust handoff

The early set-output group executes four consecutive passes at their original
position. It tracks generated names across the handoff and preserves the
exact resulting graphs and final outputs for 45 programs per engine. Five
directed fixtures from the 44-placement run inject an extra pass inside
the grouped region and remain covered by the individual-pass results.

The memory-backed benchmark ran 768 measured and 192 warmup compilations,
with 720 matching final graph and diagnostic comparisons. Grouping brought
median latency to 45.2–49.7% of separate Rust handoffs for the same outputs.
Grouped p95 still ranged from 4.57× to 8.32× direct Java. This timing
predates Rust validation between the grouped passes.
[Grouped early optimizer replay](evidence/optimizer-early-set-segment.json) ·
[Stream-kind validation replay](evidence/optimizer-stream-kinds.json)

### Stream and early-set groups together

Grouping the stream passes as well reduces the 45 individual handoffs to
34. The benchmark covers 768 measured and 192 warmup compilations across
both engines. All 720 graph and diagnostic comparisons match. Across the
three workloads and two engine modes, median latency is 69.7–79.1% of the
same passes with separate handoffs. Grouped p95 ranges from 36.5× to 48.9×
direct Java. The grouped Java codec control is 22.7× to 36.8× direct Java
at p95.
[Combined warm optimizer benchmark](evidence/optimizer-stream-groups-warm.json)

### Persistent four-worker SUM

The optimized nullable SUM adapter clears the C13 runtime ratios at 256
and 2,048 rows per transaction on both Linux overlay and host-bind
storage. Each configuration uses 21 paired processes on CPUs 0, 1, 6
and 7. This rerun enables persistent mode, whereas the earlier
COUNT DISTINCT storage comparison used ephemeral mode. Transaction p95
ratios range from 0.992× to 1.011×, and every checkpoint is 3,794 bytes.
The run leaves end-to-end artifact build and the remaining persistent
workloads open. [Persistent SUM evidence](evidence/native-persistent-sum-latency.json)

### Persistent four-worker COUNT DISTINCT

The direct native builder and the archive adapter both pass the four
C13 runtime ratios with forced spill on Linux overlay and host-bind
storage at 256 and 2,048 rows per transaction. The direct builder reaches
1.175× classic transaction p95 at 2,048 rows on overlay storage, with a
minimum throughput ratio of 0.896× across the four configurations. The
archive adapter peaks at 1.0114× classic transaction p95. The final runs
use 21 paired processes per configuration and run sequentially on the
same reserved CPUs. The archive retains the initial samples that overlapped.
[COUNT DISTINCT evidence](evidence/native-persistent-count-latency.json)

Fifteen paired startup measurements on the same four-worker persistent
circuit also meet the artifact-build budget. Native emits, links and loads
its predicate and starts the runtime in 11.63 ms at p50 and 13.34 ms at p95.
The classic warm-dependency shared-library build, load and startup take
20.84 s at p50 and 24.83 s at p95. The native measurement starts with its
prebuilt runtime executable. The classic measurement includes the generated
circuit crate build, and its loader verifies a transaction after the timed
entry point. Both measurements exclude the common SQL front end.

The classic library uses private jemalloc with dynamic TLS. The archive
retains the preceding loader failures and the replacement for one sample
that waited on a competing Cargo build. These are local measurements for
the measured COUNT DISTINCT program.
[Artifact-build evidence](evidence/native-count-artifact.json)

### Persistent four-worker rolling decimal

The generated decimal rolling COUNT runs on classic DBSP and with the
native nullable DECIMAL join-key archive adapter. Each configuration
uses 21 paired processes on CPUs 0, 1, 6 and 7. Every timed transaction
checks its signed output and empty error stream. Both engines start with
2,048 rows and write a checkpoint after each run.

| Storage | Rows per step | Native/classic median throughput | Transaction p95 | Peak RSS p50 | Checkpoint bytes |
|---|---:|---:|---:|---:|---:|
| Linux overlay | 256 | 0.992× | 1.022× | 1.012× | 1.000× |
| Linux overlay | 2,048 | 0.936× | 1.030× | 1.006× | 1.000× |
| Host bind | 256 | 1.006× | 1.075× | 1.013× | 1.000× |
| Host bind | 2,048 | 0.989× | 0.984× | 1.004× | 1.000× |

The initial adapter reached 0.827× throughput at 2,048 rows on overlay.
The revised adapter encodes each archive into a stack buffer and caches
weak encoder references per thread. Every final configuration meets the
four C13 runtime ratios, with identical checkpoint sizes in all 84 pairs.
The archives retain the initial failure and two builds of the optimized
adapter. [Rolling runtime evidence](evidence/native-rolling-runtime.json)

The build with the descriptor-aware reader and one-column writer repeated
the same 84 pairs. Every profile met the approved limits. Total checkpoint
bytes and the sorted spill-file sizes matched in each pair.
[Storage recheck](evidence/native-rolling-storage-recheck.json)

| Storage | Rows per step | Native/classic median throughput | Transaction p95 | Peak RSS p50 | Checkpoint bytes |
|---|---:|---:|---:|---:|---:|
| Linux overlay | 256 | 0.985× | 1.024× | 1.012× | 1.000× |
| Linux overlay | 2,048 | 0.923× | 1.047× | 1.006× | 1.000× |
| Host bind | 256 | 1.001× | 0.996× | 1.013× | 1.000× |
| Host bind | 2,048 | 0.992× | 1.011× | 1.004× | 1.000× |

The build that shares parsed DBSP layer blocks and the list merger repeated
the 84 pairs within all four limits. The lowest native throughput ratio
was 0.937×, the highest transaction p95 ratio was 1.041×, and the highest
median peak RSS ratio was 1.012×, rounded to three decimals. Checkpoint
and spill-file sizes matched in every pair.
[Shared layer and merger repeat](evidence/native-rolling-raw-layer.json)

The next repeat, after extracting the rolling operator for the owned-input
replay, met all runtime ratios. One of the 84 pairs exceeded the checkpoint
ratio. At 2,048 rows on overlay storage, the native checkpoint had two extra
spill files and occupied 262,774 bytes against 242,990 classic bytes. The
other 83 checkpoint sizes matched.
[Uncompacted checkpoint measurements](evidence/native-rolling-owned-input-update.json)

The follow-up waited for DBSP to compact each worker's state after the
timed transactions. All 84 pairs matched in checkpoint bytes and spill-file
sizes. Transaction p95 was 1.057× classic at most, and the lowest median
throughput ratio was 0.924×. The uncompacted excursion remains in the
calibration record.
[Compacted checkpoint measurements](evidence/native-rolling-checkpoint-compacted.json)


### Persistent four-worker VARCHAR join

The reference VARCHAR row and native archive adapter use the same DBSP join.
Every process checks signed output batches with NULL, inline and long UTF-8
keys, including embedded NUL. Each configuration has 21 paired processes.
DBSP compacts the checkpoint outside the timed transactions. The measurement
records manifest-referenced bytes and total allocated bytes.

| Storage | Rows per step | Native/classic median throughput | Transaction p95 | Peak RSS p50 | Checkpoint bytes |
|---|---:|---:|---:|---:|---:|
| Linux overlay | 256 | 0.984× | 1.032× | 1.030× | 1.000× |
| Linux overlay | 2,048 | 0.980× | 0.971× | 1.021× | 1.000× |
| Host bind | 256 | 0.998× | 0.964× | 1.029× | 1.000× |
| Host bind | 2,048 | 0.995× | 1.010× | 1.021× | 1.000× |

All 84 pairs have equal manifest-referenced and allocated checkpoint bytes.
The initial adapter measured 0.570× throughput at 2,048 rows on overlay.
The final adapter writes the root directly after the string serializer has
written its payload and shares encoder ownership across the circuit.
[Paired results and attempt history](evidence/native-persistent-varchar-runtime.json)


### Decimal rolling artifact build and startup

Fifteen warm pairs compare a freshly rebuilt classic shared library with the
native join-key archive adapter for the same generated rolling COUNT program.
The classic measurement includes the warm-dependency Cargo build, `dlopen`
and circuit startup. The native measurement includes Cranelift emission,
linking, loading and circuit startup. Both paths verify signed transactions
outside the startup clocks. The Linux ARM64 overlay profile uses four workers
with forced spill.

| Path | p50 | p95 |
|---|---:|---:|
| Classic | 36.49 s | 38.71 s |
| Native | 10.13 ms | 11.25 ms |

The native p95 meets the approved C13 ceiling for this workload. The retained
warm pairs use an isolated Cargo cache. The toolchain emitted jemalloc
profiling-configuration warnings during classic compilation.
[Artifact timings and raw attempts](evidence/native-rolling-artifact.json)
