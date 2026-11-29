#!/usr/bin/env python3
"""Compile SQL from Rust binding through classic or Gen-2 artifact emission."""

import argparse
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
import time


@dataclass(frozen=True)
class CompilationProfile:
    engine: str = "gen2"
    incremental: bool = False
    pipeline: bool = False

    def __post_init__(self):
        if self.engine not in {"classic", "gen2"}:
            raise ValueError(f"Unknown compiler engine: {self.engine}")

    @property
    def workspace(self):
        return self.pipeline and self.engine == "classic"

    def flags(self, *, rust):
        if self.pipeline:
            flags = ["--pipeline-profile"] if rust else ["-i", "--alltables", "--ignoreOrder", "--je"]
        else:
            flags = ["-i"] if self.incremental else []
        if self.workspace:
            runtime = Path(__file__).resolve().parents[3]
            flags += (["--workspace", "sql_pipeline", runtime] if rust
                      else ["--crates", "sql_pipeline", "--runtime", runtime])
        return flags

    def circuit_output(self, directory):
        if self.workspace:
            output = directory / "rust"
            (output / "crates").mkdir(parents=True)
            return output
        return directory / ("circuit.json" if self.engine == "gen2" else "circuit.rs")


def add_profile_options(parser):
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("-i", "--incremental", action="store_true", help="generate an incremental circuit")
    modes.add_argument("--pipeline-profile", action="store_true",
                       help="use the pipeline manager's SQL flags and classic multi-crate output")


def optimizer_library(driver):
    suffix = ".dylib" if sys.platform == "darwin" else ".so"
    return driver.resolve().with_name("libfeldera_sql_opt_jni" + suffix).resolve(strict=True)


def stages(rust_lowering, rust_optimizer_passes, engine="gen2"):
    pipeline = {
        "parse_and_bind": "Rust",
        "lower": "Rust" if rust_lowering else "Java",
        "optimize": "Java with Rust passes via JNI" if rust_optimizer_passes else "Java",
    }
    if engine == "gen2":
        pipeline["gen2_emission"] = "Rust"
    else:
        pipeline.update(s3_serialization="Rust", classic_emission="Java")
    return pipeline


def compile_program(source, output, driver, classpath, revision, rust_lowering=False,
                    rust_optimizer_passes=False, engine="gen2", incremental=False, pipeline_profile=False,
                    *, keep_bound_checkpoint=True):
    profile = CompilationProfile(engine, incremental, pipeline_profile)
    library = optimizer_library(driver) if rust_optimizer_passes else None
    output.mkdir()
    timings = {}

    def run(label, command, artifact=None):
        start = time.perf_counter_ns()
        if artifact is None:
            subprocess.run(command, check=True)
        else:
            with artifact.open("xb") as stream:
                subprocess.run(command, stdout=stream, check=True)
        timings[label] = time.perf_counter_ns() - start

    start = time.perf_counter_ns()
    bound = output / "bound.json"
    frontend = [driver, "--engine", engine, *profile.flags(rust=True)]
    if not rust_lowering or keep_bound_checkpoint:
        run("rust_parse_and_bind", [*frontend, "--emit-s1", source], bound)
    middle = output / "lowered"
    lowered = middle / "s2.json"
    java = ["java", "-ea", "-cp", classpath]
    replay = [*java, "org.dbsp.sqlCompiler.compiler.sql.tools.BoundProgramReplay", bound, middle, revision]
    identity = ["--dump-producer-commit", revision, "--dump-runtime-abi", revision]
    engine_flags = ["--gen2"] if engine == "gen2" else []
    engine_flags.extend(profile.flags(rust=False))
    if rust_lowering:
        middle.mkdir()
        if keep_bound_checkpoint:
            run("rust_lower", [driver, "--lower-s1", revision, revision, bound], lowered)
        else:
            run("rust_parse_bind_and_lower", [*frontend, "--emit-s2", revision, revision, source], lowered)
    elif rust_optimizer_passes:
        run("java_lower", [*replay, "S2"])
    else:
        run("java_lower_and_optimize", [*replay, "S3"])

    if rust_lowering or rust_optimizer_passes:
        jvm_options, pass_options = [], []
        if library is not None:
            jvm_options = ["--enable-native-access=ALL-UNNAMED", f"-Djava.library.path={library.parent}"]
            pass_options = ["--rust-optimizer-passes"]
        run("java_rust_optimize" if rust_optimizer_passes else "java_optimize",
            [*java, *jvm_options, "org.dbsp.sqlCompiler.CompilerMain", *pass_options,
             *engine_flags, "--noRust", "--read-s2", lowered, "--write-s3", middle / "s3.json", *identity])
    emit_start = time.perf_counter_ns()
    attempt = output / "tail"
    completed = subprocess.run([driver, "--s3-worker", revision, revision, middle / "s3.json", attempt])
    ready = attempt / "result"
    status_file = ready / "result.json"
    if not status_file.is_file():
        raise RuntimeError(f"S3 worker exited with status {completed.returncode} before publishing a result")
    result = json.loads(status_file.read_bytes())
    if (result["status"] != "ok" or completed.returncode != 0
            or result["producer_commit"] != revision or result["runtime_abi"] != revision):
        raise RuntimeError(f"S3 worker failed: {result}")
    # Preserve the public layout while keeping the published attempt intact.
    for name in ("dataflow", "schema", "diagnostics"):
        filename = name + ".json"
        os.link(ready / filename, middle / filename)
    if engine == "gen2":
        os.link(ready / "circuit.json", output / "circuit.json")
        timings["rust_gen2_emission"] = time.perf_counter_ns() - emit_start
    else:
        timings["rust_s3_serialization"] = time.perf_counter_ns() - emit_start
        run("java_classic_emission", [*java, "org.dbsp.sqlCompiler.CompilerMain", *identity,
            *engine_flags, "--read-s3", ready / "s3.json", "-o", profile.circuit_output(output)])
    timings["end_to_end"] = time.perf_counter_ns() - start
    pipeline = stages(rust_lowering, rust_optimizer_passes, engine)
    (output / "complete.json").write_text(json.dumps({
        "compiler": f"Rust binder, {engine} output, optimizer: {pipeline['optimize']}",
        "engine": engine,
        "incremental": incremental or pipeline_profile,
        "pipeline_profile": pipeline_profile,
        "stages": pipeline,
        "lowering": "Rust" if rust_lowering else "Java",
        "source": str(source), "revision": revision, "elapsed_ns": timings,
    }, indent=2) + "\n")
    return timings


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path, help="new directory for this compilation")
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--classpath", required=True, help="Java compiler jar and test classes")
    parser.add_argument("--revision", required=True)
    add_profile_options(parser)
    parser.add_argument("--engine", choices=("gen2", "classic"), default="gen2")
    parser.add_argument("--rust-lowering", action="store_true", help="run the Rust S1-to-S2 lowerer")
    parser.add_argument("--rust-optimizer-passes", action="store_true",
                        help="load the sql-opt-jni library beside the driver for circuit optimization")
    args = parser.parse_args()
    compile_program(args.source, args.output, args.driver, args.classpath, args.revision,
                    args.rust_lowering, args.rust_optimizer_passes, args.engine, args.incremental, args.pipeline_profile)
