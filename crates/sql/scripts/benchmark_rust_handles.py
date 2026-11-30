#!/usr/bin/env python3
"""Measure SQL-to-DBSP compilation through Rust source or a Cranelift circuit library."""

import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time
from typing import NamedTuple

from benchmark_classic_build import install_udf
from benchmark_java_baseline import latency
from run_determinism import classpath_digest
from run_p2_runtime import create_test_project, file_hash, rename_test_package


class Timing(NamedTuple):
    start_ns: int
    end_ns: int
    peak_rss_bytes: int

    @property
    def elapsed_ns(self):
        return self.end_ns - self.start_ns


def timed(command, log, *, stdout=None, env=None):
    start = time.perf_counter_ns()
    with subprocess.Popen(command, stdout=log if stdout is None else stdout, stderr=log, env=env) as child:
        _, status, usage = os.wait4(child.pid, 0)
        end = time.perf_counter_ns()
        child.returncode = os.waitstatus_to_exitcode(status)
        if child.returncode:
            raise subprocess.CalledProcessError(child.returncode, command)
    # Darwin reports bytes. Linux reports KiB.
    return Timing(start, end, usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024))


def build_environment(cache):
    return {**os.environ, "CARGO_BUILD_BUILD_DIR": str(cache.resolve()), "CARGO_INCREMENTAL": "0"}


def warm_dependencies(cache, directory, udf, udf_toml):
    directory.mkdir()
    create_test_project(directory)
    (directory / "src" / "lib.rs").touch()
    install_udf(directory / "src", udf, udf_toml)
    if udf_toml:
        subprocess.run(["cargo", "tree", "--offline", "--depth", "0", "--manifest-path", directory / "Cargo.toml"],
                       check=True, stdout=subprocess.DEVNULL)
    with (directory / "cargo.log").open("xb") as log:
        subprocess.run(["cargo", "build", "--release", "--offline", "--locked", "--lib",
                        "--manifest-path", directory / "Cargo.toml", "--target-dir", directory / "target"],
                       stdout=log, stderr=log, env=build_environment(cache), check=True)


def link(directory, package, cache, source_start_ns):
    manifest = (directory / "Cargo.toml").resolve()
    target = (directory / "target").resolve()
    messages = directory / "cargo.jsonl"
    with messages.open("xb") as records, (directory / "cargo.log").open("xb") as log:
        timing = timed(["cargo", "build", "--release", "--offline", "--locked", "--bin", package,
                         "--manifest-path", manifest, "--target-dir", target,
                         "--message-format=json-render-diagnostics"], log, stdout=records,
                        env=build_environment(cache))
    built = set()
    dependencies = 0
    executable = None
    with messages.open() as records:
        for line in records:
            record = json.loads(line)
            if record["reason"] != "compiler-artifact":
                continue
            if Path(record["manifest_path"]) == manifest:
                if record["fresh"]:
                    raise ValueError(f"Cargo reused the generated {record['target']['kind']}")
                built.update(record["target"]["kind"])
                if record["executable"]:
                    executable = Path(record["executable"])
            elif not record["fresh"]:
                dependencies += 1
    if (built != {"lib", "bin"} or executable is None or not executable.is_file()
            or not executable.is_relative_to(target)):
        raise ValueError(f"Incomplete build of {package}")
    return {"link_cycle_ns": timing.elapsed_ns, "total_ns": timing.end_ns - source_start_ns,
            "rebuilt_dependencies": dependencies,
            "executable": str(executable), "lock_sha256": file_hash(directory / "Cargo.lock")}


def trial(args, mode, directory, package):
    directory.mkdir()
    if mode == "cranelift":
        library = directory / ("circuit.dylib" if sys.platform == "darwin" else "circuit.so")
        with (directory / "compiler.log").open("xb") as log:
            timing = timed([args.driver, "--emit-native", library, args.source], log)
        size = library.stat().st_size
        if not size:
            raise ValueError(f"Cranelift produced an empty {library}")
        return {"mode": mode, "total_ns": timing.elapsed_ns, "peak_rss_bytes": timing.peak_rss_bytes,
                "library": str(library), "library_bytes": size, "library_sha256": file_hash(library)}
    if args.build_target:
        create_test_project(directory, package)
        src = directory / "src"
        (src / "udf.rs").touch()
        install_udf(src, args.udf, args.udf_toml)
        if args.udf_toml:
            lock = (args.output / "dependencies" / "Cargo.lock").read_text()
            (directory / "Cargo.lock").write_text(rename_test_package(lock, package))
        if args.replay:
            shutil.copyfile(args.replay, src / "replay.rs")
            main = f'extern crate {package} as sql_pipeline;\ninclude!("replay.rs");\n'
        else:
            main = f"fn main() {{ let _ = {package}::circuit(1usize.into()).unwrap(); }}\n"
        (src / "main.rs").write_text(main)
    else:
        src = directory
    rust = src / "lib.rs"
    with (directory / "compiler.log").open("xb") as log:
        if mode == "rust":
            with rust.open("xb") as output:
                timing = timed([args.driver, "-i", "--emit-rust-handles", args.source], log, stdout=output)
        else:
            timing = timed(["java", "-cp", args.classpath, "org.dbsp.sqlCompiler.CompilerMain",
                             "-i", "--handles", "-o", rust, args.source], log)
    size = rust.stat().st_size
    if not size:
        raise ValueError(f"{mode} produced an empty {rust}")
    record = {"mode": mode, "source_ns": timing.elapsed_ns,
              "source_peak_rss_bytes": timing.peak_rss_bytes, "rust_bytes": size}
    if args.build_target:
        record.update(link(directory, package, args.build_target, timing.start_ns))
        if args.replay:
            capture = directory / "replay.out"
            with capture.open("xb") as output, (directory / "replay.log").open("xb") as log:
                subprocess.run([record["executable"]], stdout=output, stderr=log, check=True)
            if not capture.stat().st_size:
                raise ValueError(f"{mode} replay emitted no observations")
            record["replay_sha256"] = file_hash(capture)
    record["rust_sha256"] = file_hash(rust)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new directory for samples and generated code")
    parser.add_argument("--driver", type=Path, default=Path("target/release/sql2dbsp"))
    parser.add_argument("--backend", choices=("rust-handles", "cranelift"), default="rust-handles",
                        help="publish Rust source or link a native DBSP library directly")
    parser.add_argument("--classpath", help="also measure direct Java --handles on the same SQL")
    parser.add_argument("--build-target", type=Path, help="link fresh executables using this Cargo cache")
    parser.add_argument("--udf", type=Path, help="external function implementations to compile as udf.rs")
    parser.add_argument("--udf-toml", type=Path, help="pipeline manager UDF dependency declarations")
    parser.add_argument("--replay", type=Path,
                        help="Rust main using sql_pipeline::circuit; compare its stdout after each linked pair")
    parser.add_argument("--samples", type=int, default=5)
    parser.add_argument("--warmups", type=int, default=1)
    args = parser.parse_args()
    if args.samples < 1 or args.warmups < 0:
        parser.error("specify positive samples and nonnegative warmups")
    if args.udf and not args.build_target:
        parser.error("--udf is used with --build-target")
    if args.udf_toml and not args.udf:
        parser.error("--udf-toml requires --udf")
    if args.replay and not (args.classpath and args.build_target and args.backend == "rust-handles"):
        parser.error("--replay requires --classpath, --build-target and the rust-handles backend")
    if args.backend == "cranelift" and args.build_target and not args.classpath:
        parser.error("--build-target with Cranelift is only used to link a Java baseline")
    args.output.mkdir(parents=True, exist_ok=False)
    profile = {"source_sha256": file_hash(args.source), "driver_sha256": file_hash(args.driver),
               "platform": platform.platform(), "revision": subprocess.check_output(
                   ["git", "rev-parse", "HEAD"], text=True).strip(),
               "warmups": args.warmups, "samples": args.samples, "engine": "classic typed handles" if args.backend == "rust-handles" else "Cranelift native library"}
    if args.build_target:
        profile["rustc"] = subprocess.check_output(["rustc", "-Vv"], text=True).strip()
        profile["cargo_cache"] = str(args.build_target.resolve())
        warm_dependencies(args.build_target, args.output / "dependencies", args.udf, args.udf_toml)
        if args.udf:
            profile["udf_sha256"] = file_hash(args.udf)
        if args.udf_toml:
            profile["udf_toml_sha256"] = file_hash(args.udf_toml)
    if args.backend == "rust-handles":
        profile.update(incremental=True, output_mode="typed handles",
                       rust_optimizer="standalone physical lowering", java_optimizer="classic")
    if args.replay:
        profile["replay_sha256"] = file_hash(args.replay)
    modes = ["cranelift" if args.backend == "cranelift" else "rust"]
    if args.classpath:
        profile["classpath"] = classpath_digest(args.classpath)
        profile["java_version"] = subprocess.check_output(
            ["java", "-version"], stderr=subprocess.STDOUT, text=True).strip()
        modes.append("java")
    (args.output / "profile.json").write_text(json.dumps(profile, indent=2) + "\n")
    measured = []
    with (args.output / "samples.jsonl").open("x") as samples:
        for index in range(args.samples + args.warmups):
            observations = {}
            for mode in modes if index % 2 == 0 else reversed(modes):
                name = f"{mode}_{index:03d}"
                record = trial(args, mode, args.output / name, f"handles_{name}")
                record.update(sample=index, warmup=index < args.warmups)
                print(json.dumps(record), file=samples, flush=True)
                if not record["warmup"]:
                    measured.append(record)
                if args.replay:
                    observations[mode] = record["replay_sha256"]
            if args.replay and observations["java"] != observations["rust"]:
                raise ValueError(f"Java and Rust replay outputs differ in sample {index}")
    summary = {
        mode: {metric: latency([r[metric] / 1e9 for r in measured if r["mode"] == mode])
               for metric in ("source_ns", "total_ns")
               if any(r["mode"] == mode and metric in r for r in measured)}
        for mode in modes
    }
    (args.output / "complete.json").write_text(json.dumps(summary, indent=2) + "\n")


if __name__ == "__main__":
    main()
