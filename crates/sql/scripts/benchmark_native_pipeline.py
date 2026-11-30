#!/usr/bin/env python3
"""Compile a Cranelift bundle, link its real Rust UDFs and replay pipeline transactions."""
import argparse
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

from benchmark_classic_build import install_udf
from benchmark_rust_handles import link, timed
from replay_pipeline import DEFAULT_REPLAY_CLOCK, checked_rows, check_step, read_records, read_steps, record_json
from run_determinism import file_digest
from run_p2_runtime import create_test_project


def build_host(bundle, project, cache, udf, udf_toml, started):
    sources = Path(__file__).with_name("native_replay")
    root = sources.parents[3]
    project.mkdir()
    create_test_project(project, "native_pipeline")
    manifest = project / "Cargo.toml"
    extra = (f'feldera-sql-native = {{ path = {json.dumps(str(root / "crates/sql/sql-native"))}, '
             'features = ["dbsp-runtime"] }\n')
    manifest.write_text(manifest.read_text().replace("[dependencies]\n", "[dependencies]\n" + extra, 1))
    src = project / "src"
    for name in ("main.rs", "record.rs"):
        shutil.copyfile(sources / name, src / name)
    shutil.copyfile(bundle / "udf_bindings.rs", src / "udf_bindings.rs")
    (src / "udf.rs").touch()
    install_udf(src, udf, udf_toml)
    (src / "lib.rs").write_text("pub mod udf;\npub mod udf_bindings;\npub use udf_bindings::*;\n")
    subprocess.run(["cargo", "tree", "--offline", "--depth", "0", "--manifest-path", manifest],
                   check=True, stdout=subprocess.DEVNULL)
    return link(project, "native_pipeline", cache, started)


def build_native(out, bundle, cache, udf, udf_toml, *, source=None, driver=None):
    started = time.perf_counter_ns()
    result = {}
    if source:
        with (out / "compiler.log").open("xb") as log:
            compilation = timed([driver, "--emit-native-bundle", bundle, source], log)
        started = compilation.start_ns
        result.update(sql_to_bundle_ns=compilation.elapsed_ns, compiler_peak_rss_bytes=compilation.peak_rss_bytes)
        (out / "sql-timing.json").write_text(json.dumps(result, indent=2) + "\n")
    lib = bundle / ("circuit.dylib" if sys.platform == "darwin" else "circuit.so")
    host = build_host(bundle, out / "host", cache, udf, udf_toml, started)
    result["library_sha256"] = file_digest(lib)
    result["library_bytes"] = lib.stat().st_size
    result["schema_sha256"] = file_digest(bundle / "schema.json")
    result["host"] = host
    if source:
        result["sql_through_host_link_ns"] = host["total_ns"]
    (out / "build.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def replay_native(out, executable, bundle, fixture, steps, clock, *, checkpoint_after=None):
    names = {name for step in steps for name in step["expected"]}
    command = [executable, bundle, fixture, clock]
    if checkpoint_after is not None:
        storage = out / "checkpoint-state"
        storage.mkdir()
        command.extend([str(checkpoint_after), storage])
    with (out / "replay.log").open("xb") as log, (out / "transcript.json").open("xb") as rows:
        execution = timed(command, log, stdout=rows)
    transcript = read_records((out / "transcript.json").read_bytes())
    if len(transcript) != len(steps):
        raise ValueError("Native replay did not complete every transaction")
    for index, (step, rows) in enumerate(zip(steps, transcript)):
        check_step(index, step, rows, names)
        for name in rows:
            rows[name] = checked_rows(rows[name], None)
    (out / "transcript.json").write_text(record_json(transcript) + "\n")
    stats = {"transactions": len(steps), "replay_ns": execution.elapsed_ns,
             "replay_peak_rss_bytes": execution.peak_rss_bytes}
    if checkpoint_after is not None:
        stats["checkpoint_after"] = checkpoint_after
    return transcript, stats


def benchmark(args):
    steps = read_steps(args.replay)
    if args.checkpoint_after is not None and not 0 < args.checkpoint_after < len(steps):
        raise ValueError("--checkpoint-after must leave at least one transaction before and after restore")
    out = args.output
    out.mkdir()
    fixed = {"clock": args.replay_clock, "replay_sha256": file_digest(args.replay),
             "udf_sha256": file_digest(args.udf) if args.udf else None,
             "udf_toml_sha256": file_digest(args.udf_toml) if args.udf_toml else None,
             "platform": platform.platform(), "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
             "profile": "release", "build_target": str(args.build_target.resolve()),
             "checkpoint_after": args.checkpoint_after}
    bundle = args.bundle or out / "bundle"
    if args.source:
        fixed.update(sql_sha256=file_digest(args.source), compiler_sha256=file_digest(args.driver))
    (out / "profile.json").write_text(json.dumps(fixed, indent=2) + "\n")
    result = build_native(out, bundle, args.build_target, args.udf, args.udf_toml,
                          source=args.source, driver=args.driver)
    transcript, replay_stats = replay_native(out, result["host"]["executable"], bundle,
                                             args.replay, steps, args.replay_clock,
                                             checkpoint_after=args.checkpoint_after)
    if args.reference_transcript:
        expected = read_records(args.reference_transcript.read_bytes())
        if record_json(transcript) != record_json(expected):
            raise ValueError(f"Native rows differ from {args.reference_transcript}. See {out}")
        result["reference_transcript_sha256"] = file_digest(args.reference_transcript)
    result.update(replay_stats)
    (out / "verified.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    input_ = cli.add_mutually_exclusive_group(required=True)
    input_.add_argument("--source", type=Path, help="compile SQL from source before linking the host")
    input_.add_argument("--bundle", type=Path, help="replay a previously published native bundle")
    cli.add_argument("output", type=Path, help="fresh directory for build and replay evidence")
    cli.add_argument("--driver", type=Path, default=Path("target/release/sql2dbsp"))
    cli.add_argument("--build-target", type=Path, required=True, help="shared dependency build cache")
    cli.add_argument("--udf", type=Path)
    cli.add_argument("--udf-toml", type=Path)
    cli.add_argument("--replay", type=Path, required=True)
    cli.add_argument("--checkpoint-after", type=int, metavar="N",
                     help="checkpoint after N transactions and reload the circuit before processing the rest")
    cli.add_argument("--replay-clock", default=DEFAULT_REPLAY_CLOCK)
    cli.add_argument("--reference-transcript", type=Path, help="compare every output field with a classic replay")
    args = cli.parse_args()
    if args.udf_toml and not args.udf:
        cli.error("--udf-toml requires --udf")
    benchmark(args)
