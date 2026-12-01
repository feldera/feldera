#!/usr/bin/env python3
"""Compare direct Java with a linked standalone Rust workspace or Cranelift bundle."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess

from benchmark_classic_build import build
from benchmark_bound_gen2 import replay_diagnostic
from benchmark_json import compare_dataflow, compare_diagnostics, dataflow_counts, DataflowDifference
from benchmark_native_pipeline import build_native, replay_native
from benchmark_rust_handles import timed
from compile_bound_gen2 import CompilationProfile
from replay_pipeline import DEFAULT_REPLAY_CLOCK, read_steps, record_json, replay
from run_determinism import classpath_digest, file_digest


def write_record(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def measure(args, side, trial):
    artifacts = trial / side
    artifacts.mkdir()
    if side == "cranelift":
        bundle = artifacts / "bundle"
        receipt = build_native(artifacts, bundle, args.build_target, args.udf, args.udf_toml,
                               source=args.source, driver=args.driver)
        return receipt, json.loads((bundle / "schema.json").read_bytes())
    profile = CompilationProfile("classic", pipeline=True)
    if side == "java":
        project = profile.circuit_output(artifacts)
        schema = artifacts / "schema.json"
        command = [args.java, *args.jvm_arg, "-cp", args.classpath, "org.dbsp.sqlCompiler.CompilerMain",
                   *profile.flags(rust=False), "--js", schema, "--dataflow", artifacts / "dataflow.json",
                   "--errors", artifacts / "diagnostics.json", "-o", project, args.source]
    else:
        project = artifacts / "rust"
        schema = project / "schema.json"
        command = [args.driver, "--emit-rust-workspace", "sql_pipeline", Path(__file__).resolve().parents[3],
                   project, args.source]
    write_record(artifacts / "command.json", [str(arg) for arg in command])
    with (artifacts / "compiler.log").open("xb") as log:
        compilation = timed(command, log)
    # Keep the SQL measurement even if Cargo or the final system link fails hours later.
    sql_timing = {"sql_ns": compilation.elapsed_ns, "sql_peak_rss_bytes": compilation.peak_rss_bytes}
    write_record(artifacts / "sql-timing.json", sql_timing)
    finished, receipt = build(None, artifacts, args.build_target, trial / "linked" / side, args.profile,
                              udf=args.udf, udf_toml=args.udf_toml, bin_rustc_args=args.bin_rustc_arg)
    receipt.update(sql_timing, end_to_end_ns=finished - compilation.start_ns, schema_sha256=file_digest(schema))
    write_record(artifacts / "build.json", receipt)
    return receipt, json.loads(schema.read_bytes())


def observations(args, trial, side, build, schema, steps):
    if side == "cranelift":
        artifacts = trial / side
        rows, stats = replay_native(artifacts, build["host"]["executable"], artifacts / "bundle",
                                    args.replay, steps, args.replay_clock)
        write_record(artifacts / "replay-timing.json", stats)
        return rows
    return replay(Path(build["executable"]), args.replay, trial / side / "replay",
                  timeout=args.replay_timeout, clock=args.replay_clock, schema=schema)


def compare_plans(trial, candidate, reports):
    java = trial / "java/dataflow.json"
    rust = reports / "dataflow.json"
    java_ids, rust_ids = Counter(), Counter()
    comparison = {"java": dataflow_counts(java, stream_ids=java_ids),
                  candidate: dataflow_counts(rust, stream_ids=rust_ids)}
    comparison["streams_with_matching_persistent_ids"] = (java_ids & rust_ids).total()
    try:
        compare_dataflow(java, rust)
        comparison["dataflow_equal"] = True
    except DataflowDifference as difference:
        comparison.update(dataflow_equal=False, first_difference=str(difference))
    write_record(trial / "plan-comparison.json", comparison)
    return comparison


def compare_outputs(args, trial, candidate, schemas, builds, steps):
    reports = trial / ("cranelift/bundle" if candidate == "cranelift" else "rust/rust")
    plans = compare_plans(trial, candidate, reports)
    differences = {}
    try:
        compare_diagnostics(trial / "java/diagnostics.json", reports / "diagnostics.json", replay_diagnostic)
    except ValueError as error:
        differences["diagnostics"] = str(error)
    if candidate == "rust" and builds["java"]["runtime_dependencies_sha256"] != builds["rust"]["runtime_dependencies_sha256"]:
        differences["runtime_dependencies"] = "Runtime package versions or features differ"
    if schemas["java"] != schemas[candidate]:
        differences["schema"] = "Public schemas differ"
    if args.require_matching_dataflow and not plans["dataflow_equal"]:
        differences["dataflow"] = plans["first_difference"]
    # Preserve each compiler's replay evidence even when its schema or warnings differ.
    # A replay uses that compiler's own schema to decode its connector records.
    comparison = {"differences": differences, "replays": {}}
    comparison_path = trial / "comparison.json"
    write_record(comparison_path, comparison)
    transcripts = {}
    for side in builds:
        try:
            rows = observations(args, trial, side, builds[side], schemas[side], steps)
            transcripts[side] = record_json(rows)
            comparison["replays"][side] = {"transactions": len(rows)}
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            differences[f"{side}_replay"] = str(error)
        write_record(comparison_path, comparison)
    if len(transcripts) == 2:
        comparison["runtime_output_equal"] = transcripts["java"] == transcripts[candidate]
        if not comparison["runtime_output_equal"]:
            differences["runtime_output"] = "Output changes differ"
        write_record(comparison_path, comparison)
    if differences:
        raise ValueError(f"Pipeline comparison failed ({', '.join(differences)}). See {comparison_path}")
    return plans


def benchmark(args):
    if args.pairs < 1:
        raise ValueError("--pairs must be positive")
    if args.replay_timeout <= 0:
        raise ValueError("--replay-timeout must be positive")
    if args.udf_toml and not args.udf:
        raise ValueError("--udf-toml requires --udf")
    native = args.backend == "cranelift"
    if native and args.profile != "release":
        raise ValueError("The Cranelift replay host requires --profile release")
    candidate = "cranelift" if native else "rust"
    steps = read_steps(args.replay)
    args.output.mkdir()
    write_record(args.output / "profile.json", {
        "source_sha256": file_digest(args.source), "udf_sha256": file_digest(args.udf) if args.udf else None,
        "udf_toml_sha256": file_digest(args.udf_toml) if args.udf_toml else None,
        "replay_sha256": file_digest(args.replay), "driver_sha256": file_digest(args.driver),
        "classpath": classpath_digest(args.classpath), "jvm_args": args.jvm_arg,
        "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
        "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
        "java": subprocess.run([args.java, "-version"], capture_output=True, text=True, check=True).stderr,
        "host": platform.platform(), "cargo_profile": args.profile, "pairs": args.pairs,
        "bin_rustc_args": args.bin_rustc_arg, "sdkroot": os.environ.get("SDKROOT"),
        "rust_min_stack": os.environ.get("RUST_MIN_STACK"),
        "replay_timeout_seconds": args.replay_timeout,
        "replay_clock": args.replay_clock,
        "shared_build_dir": str(args.build_target.resolve()),
        "require_matching_dataflow": args.require_matching_dataflow,
        "optimizer": {"java": "classic", candidate: "standalone physical lowering"},
        "scope": ("incremental SQL through linking the Java-generated catalog server and the Cranelift UDF replay host"
                  if native else "incremental SQL through code generation and linking of every pipeline crate"),
    })
    records = []
    for index in range(args.pairs):
        trial = args.output / f"pair-{index:03}"
        trial.mkdir()
        builds = {}
        schemas = {}
        order = ["java", candidate] if index % 2 == 0 else [candidate, "java"]
        for side in order:
            builds[side], schemas[side] = measure(args, side, trial)
        result = {"order": order, "builds": builds}
        result["plans"] = compare_outputs(args, trial, candidate, schemas, builds, steps)
        records.append(result)
        write_record(trial / "verified.json", records[-1])
    write_record(args.output / "complete.json", records)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new directory for raw artifacts and build receipts")
    parser.add_argument("--driver", required=True, type=Path)
    parser.add_argument("--backend", choices=("rust-workspace", "cranelift"), default="rust-workspace",
                        help="compile the Rust side to a Cargo workspace or a native library and UDF replay host")
    parser.add_argument("--classpath", required=True)
    parser.add_argument("--java", default=shutil.which("java"))
    parser.add_argument("--jvm-arg", action="append", default=[])
    parser.add_argument("--udf", type=Path, help="implementations installed in both generated workspaces")
    parser.add_argument("--udf-toml", type=Path, help="pipeline manager UDF dependency declarations")
    parser.add_argument("--replay", type=Path, required=True, help="JSON transactions and expected connector updates")
    parser.add_argument("--replay-timeout", type=int, default=120, metavar="SECONDS",
                        help="deadline for pipeline startup or an individual transaction (default 120 seconds)")
    parser.add_argument("--replay-clock", default=DEFAULT_REPLAY_CLOCK, metavar="TIMESTAMP",
                        help="fixed RFC 3339 value of NOW() during both runtime replays")
    parser.add_argument("--build-target", type=Path, required=True, help="shared Cargo build cache for runtime crates")
    parser.add_argument("--bin-rustc-arg", action="append", default=[], metavar="ARG",
                        help="pass ARG to rustc when linking each generated server (repeatable)")
    parser.add_argument("--pairs", type=int, default=1)
    parser.add_argument("--require-matching-dataflow", action="store_true",
                        help="require identical Java and Rust classic profiler reports for a verified pair")
    parser.add_argument("--profile", choices=["dev", "release", "optimized", "unoptimized", "optimized_symbols"],
                        default="release")
    benchmark(parser.parse_args())
