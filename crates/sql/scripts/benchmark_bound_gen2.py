#!/usr/bin/env python3
"""Time SQL compilation through classic Rust source or Gen-2 circuit emission."""

import argparse
import json
from pathlib import Path
import platform
import re
import subprocess
import time

import benchmark_classic_build
from benchmark_java_baseline import latency
from compile_bound_gen2 import compile_program, optimizer_library, stages
from run_determinism import classpath_digest, file_digest


def direct(source, output, classpath, engine="gen2", incremental=False):
    output.mkdir()
    engine_flags = ["--gen2"] if engine == "gen2" else []
    if incremental:
        engine_flags.append("-i")
    circuit = "circuit.json" if engine == "gen2" else "circuit.rs"
    start = time.perf_counter_ns()
    subprocess.run([
        "java", "-ea", "-cp", classpath, "org.dbsp.sqlCompiler.CompilerMain", *engine_flags,
        "--je", "--errors", output / "diagnostics.json",
        "--js", output / "schema.json", "--dataflow", output / "dataflow.json",
        "-o", output / circuit, source,
    ], check=True)
    return time.perf_counter_ns() - start


def replay_diagnostic(diagnostic):
    """FindUnboundedState omits JVM-local operator IDs on circuit replay."""
    if (diagnostic.get("error_type") != "Unbounded state" or not diagnostic.get("warning")
            or diagnostic.get("start_line_number") != 0):
        return diagnostic
    prefix, separator, description = diagnostic["message"].rpartition(" may grow without bound; ")
    if separator and re.fullmatch(r"\w+ [0-9]+(?:, unbounded input [0-9]+ produced by \w+ [0-9]+)*",
                                  description):
        description = re.sub(r" [0-9]+(?=,|$)", "", description)
        return {**diagnostic, "message": prefix + separator + description}
    return diagnostic


def compare_circuit(reference, candidate, comparator, engine):
    if engine == "gen2":
        subprocess.run([comparator, reference / "circuit.json", candidate / "circuit.json"], check=True)
    else:
        for name in ("circuit.rs", "stubs.rs"):
            if (reference / name).read_bytes() != (candidate / name).read_bytes():
                raise ValueError(f"{candidate}: {name} differs from direct Java compilation")


def compare(reference, candidate, comparator, engine="gen2"):
    compare_circuit(reference, candidate, comparator, engine)
    for name in ("schema.json", "dataflow.json"):
        expected = json.loads((reference / name).read_bytes())
        actual = json.loads((candidate / "lowered" / name).read_bytes())
        if expected != actual:
            raise ValueError(f"{candidate}: {name} differs from direct Java compilation")
    messages = (reference / "diagnostics.json").read_bytes().strip()
    expected = json.loads(messages) if messages else []
    actual = json.loads((candidate / "lowered" / "diagnostics.json").read_bytes())
    if expected != actual and [replay_diagnostic(d) for d in expected] != actual:
        raise ValueError(f"{candidate}: diagnostics differ from direct Java compilation")


def benchmark(args):
    if args.samples < 1 or args.warmups < 0:
        raise ValueError("Expected at least one sample and a nonnegative warmup count")
    if args.classic_build_target and args.engine != "classic":
        raise ValueError("--classic-build-target requires --engine classic")
    args.output.mkdir()
    source = args.output / "input.sql"
    source.write_bytes(args.source.read_bytes())
    profile = {
        "source_sha256": file_digest(source), "driver_sha256": file_digest(args.driver),
        "comparator_sha256": file_digest(args.comparator), "classpath": classpath_digest(args.classpath),
        "revision": args.revision, "architecture": platform.machine(), "platform": platform.platform(),
        "java": subprocess.run(["java", "-version"], capture_output=True, check=True, text=True).stderr,
        "samples": args.samples, "warmups": args.warmups,
        "lowering": "Rust" if args.rust_lowering else "Java",
        "engine": args.engine,
        "incremental": args.incremental,
        "tail": "sql2dbsp --s3-worker" if args.engine == "gen2" else "sql2dbsp --s3-worker and Java printer",
        "scope": "Fresh process per stage, warmed filesystem, ends at artifact emission",
    }
    profile["stages"] = stages(args.rust_lowering, args.rust_optimizer_passes, args.engine)
    if args.classic_build_target:
        template = args.output / "build-template"
        benchmark_classic_build.prepare_template(template)
        profile.update(
            scope="Fresh compiler processes through Cargo linking, single-crate classic pipeline",
            cargo_build={
                "profile": args.cargo_profile, "shared_build_dir": str(args.classic_build_target.resolve()),
                "incremental": False, "features": ["catalog"], "lock_sha256": file_digest(template / "Cargo.lock"),
                "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
                "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
            },
        )
    if args.rust_optimizer_passes:
        library = optimizer_library(args.driver)
        profile["optimizer_library"] = {"path": str(library), "sha256": file_digest(library)}
    (args.output / "profile.json").write_text(json.dumps(profile, indent=2) + "\n")
    observations = {"direct_java": [], "mixed": []}
    with (args.output / "samples.jsonl").open("x") as records:
        for index in range(args.warmups + args.samples):
            trial = args.output / f"pair-{index:03}"
            trial.mkdir()
            reference = trial / "direct"
            candidate = trial / "mixed"
            order = list(observations)
            if index % 2:
                order.reverse()
            elapsed = {}
            builds = {}
            for mode in order:
                start = time.perf_counter_ns()
                if mode == "direct_java":
                    elapsed[mode] = direct(source, reference, args.classpath, args.engine, args.incremental)
                else:
                    candidate_times = compile_program(
                        source, candidate, args.driver, args.classpath, args.revision,
                        args.rust_lowering, args.rust_optimizer_passes, args.engine, args.incremental
                    )
                    elapsed[mode] = candidate_times["end_to_end"]
                if args.classic_build_target:
                    artifacts = reference if mode == "direct_java" else candidate
                    finished, builds[mode] = benchmark_classic_build.build(
                        template, artifacts, args.classic_build_target, args.output / "linked" / mode,
                        args.cargo_profile
                    )
                    builds[mode]["sql_compilation_ns"] = elapsed[mode]
                    elapsed[mode] = finished - start
            compare(reference, candidate, args.comparator, args.engine)
            warmup = index < args.warmups
            record = {"pair": index, "warmup": warmup, "order": order, "elapsed_ns": elapsed}
            record["mixed_stage_ns"] = {k: v for k, v in candidate_times.items() if k != "end_to_end"}
            if builds:
                record["classic_builds"] = builds
            print(json.dumps(record), file=records, flush=True)
            if not warmup:
                for mode, duration in elapsed.items():
                    observations[mode].append(duration / 1e9)
    summary = {mode: latency(values) for mode, values in observations.items()}
    (args.output / "complete.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new directory for raw samples and artifacts")
    parser.add_argument("--driver", required=True, type=Path)
    parser.add_argument("--comparator", required=True, type=Path)
    parser.add_argument("--classpath", required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("-i", "--incremental", action="store_true", help="generate an incremental circuit")
    parser.add_argument("--engine", choices=("gen2", "classic"), default="gen2")
    parser.add_argument("--classic-build-target", type=Path,
                        help="include Cargo linking, using this target directory for shared dependencies")
    parser.add_argument("--cargo-profile", choices=("dev", "release"), default="release",
                        help="Cargo profile for the linked classic binary (default: release)")
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--rust-lowering", action="store_true", help="time Rust lowering through S2")
    parser.add_argument("--rust-optimizer-passes", action="store_true",
                        help="benchmark the Java optimizer with the Rust JNI passes enabled")
    parser.add_argument("--samples", type=int, default=20)
    benchmark(parser.parse_args())
