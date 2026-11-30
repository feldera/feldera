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
from benchmark_json import compare_dataflow, compare_diagnostics
from benchmark_live_optimizer import JsonNumber, artifact_json
from compile_bound_gen2 import CompilationProfile, add_profile_options, compile_program, optimizer_library, stages
from run_determinism import classpath_digest, file_digest
from replay_gen2 import replay_gen2
from replay_pipeline import record_json


def direct(source, output, classpath, engine="gen2", incremental=False, pipeline_profile=False, *,
           assertions=True, library=None, revision=None, rust_passes=False, java="java", jvm_args=()):
    profile = CompilationProfile(engine, incremental, pipeline_profile)
    output.mkdir()
    engine_flags = ["--gen2"] if engine == "gen2" else []
    engine_flags.extend(profile.flags(rust=False))
    if not pipeline_profile:
        engine_flags.append("--je")
    circuit = profile.circuit_output(output)
    jvm = [java, *jvm_args, *(["-ea"] if assertions else [])]
    if library is not None:
        jvm.extend(["--enable-native-access=ALL-UNNAMED", f"-Djava.library.path={library.parent}"])
        engine_flags.extend(["--rust-frontend", "--dump-producer-commit", revision,
                             "--dump-runtime-abi", revision])
        if rust_passes:
            engine_flags.append("--rust-optimizer-passes")
    start = time.perf_counter_ns()
    subprocess.run([
        *jvm, "-cp", classpath, "org.dbsp.sqlCompiler.CompilerMain", *engine_flags,
        "--errors", output / "diagnostics.json",
        "--js", output / "schema.json", "--dataflow", output / "dataflow.json",
        "-o", circuit, source,
    ], check=True)
    return time.perf_counter_ns() - start


def replay_diagnostic(diagnostic):
    """FindUnboundedState omits JVM-local operator IDs on circuit replay."""
    if (diagnostic.get("error_type") != "Unbounded state" or not diagnostic.get("warning")
            or diagnostic.get("start_line_number") not in (0, JsonNumber("0"))):
        return diagnostic
    prefix, separator, description = diagnostic["message"].rpartition(" may grow without bound; ")
    if separator and re.fullmatch(r"\w+ [0-9]+(?:, unbounded input [0-9]+ produced by \w+ [0-9]+)*",
                                  description):
        description = re.sub(r" [0-9]+(?=,|$)", "", description)
        return {**diagnostic, "message": prefix + separator + description}
    return diagnostic


def compare_circuit(reference, candidate, comparator, engine, workspace=False, *, sequential=False):
    if engine == "gen2":
        flags = ["--sequential-circuits"] if sequential else []
        subprocess.run([comparator, *flags, reference / "circuit.json", candidate / "circuit.json"], check=True)
    elif workspace:
        def files(root):
            return {p.relative_to(root): file_digest(p) for p in root.rglob("*") if p.is_file()}
        expected = files(reference / "rust")
        actual = files(candidate / "rust")
        if (Path("Cargo.toml") not in expected or not any(p.name == "stubs.rs" for p in expected)
                or not any(p.name == "main.rs" for p in expected)):
            raise ValueError(f"{reference}: incomplete generated Cargo workspace")
        if expected != actual:
            differences = sorted(p for p in expected.keys() | actual.keys() if expected.get(p) != actual.get(p))
            raise ValueError(f"{candidate}: generated workspace differs in {differences}")
    else:
        for name in ("circuit.rs", "stubs.rs"):
            if (reference / name).read_bytes() != (candidate / name).read_bytes():
                raise ValueError(f"{candidate}: {name} differs from direct Java compilation")


def compare(reference, candidate, comparator, engine="gen2", workspace=False, *, supervised=False,
            single_process=False, sequential=False):
    compare_circuit(reference, candidate, comparator, engine, workspace, sequential=sequential)
    metadata = candidate if supervised or single_process else candidate / "lowered"
    for name in ("schema.json", "dataflow.json"):
        if sequential and name == "dataflow.json":
            compare_dataflow(reference / name, metadata / name)
            continue
        expected = artifact_json((reference / name).read_bytes())
        actual = artifact_json((metadata / name).read_bytes())
        if expected != actual:
            raise ValueError(f"{candidate}: {name} differs from direct Java compilation")
    if sequential and not supervised:
        compare_diagnostics(reference / "diagnostics.json", metadata / "diagnostics.json", replay_diagnostic)
        return
    messages = (reference / "diagnostics.json").read_bytes().strip()
    expected = json.loads(messages) if messages else []
    if supervised:
        result = json.loads((candidate / "result.json").read_bytes())
        actual = result["messages"]
        published = {str(p.relative_to(candidate)): file_digest(p) for p in candidate.rglob("*")
                     if p.is_file() and p != candidate / "result.json"}
        if result["artifacts"] != published:
            raise ValueError(f"{candidate}: published files differ from the worker manifest")
    else:
        actual = json.loads((metadata / "diagnostics.json").read_bytes().strip() or b"[]")
    if expected != actual and [replay_diagnostic(d) for d in expected] != actual:
        raise ValueError(f"{candidate}: diagnostics differ from direct Java compilation")


def compile_supervised(source, trial, args, profile):
    trial.mkdir()
    manifest = trial / "request.json"
    request = {
        "sql": str(source.resolve()), "java_classpath": args.classpath, "engine": profile.engine,
        "frontend": "rust", "rust_optimizer_passes": args.rust_optimizer_passes,
        "producer_commit": args.revision, "runtime_abi": args.revision,
        "slots": str((args.output / "slots").resolve()), "deadline_ms": args.deadline_seconds * 1000,
    }
    if profile.workspace:
        request["workspace"] = {"crate_name": "sql_pipeline",
                                "runtime_sources": str(benchmark_classic_build.TEMPLATE.parents[1])}
    manifest.write_text(json.dumps(request))
    attempt = trial / "attempt"
    start = time.perf_counter_ns()
    process = subprocess.run([args.driver, "--hybrid", manifest, attempt])
    elapsed = time.perf_counter_ns() - start
    result_dir = attempt / "result"
    result = json.loads((result_dir / "result.json").read_bytes())
    identity = {key: request[key] for key in
                ("frontend", "rust_optimizer_passes", "engine", "producer_commit", "runtime_abi")}
    identity.update(status="ok", compiler="hybrid", attempts=1)
    if process.returncode or any(result.get(key) != value for key, value in identity.items()):
        raise ValueError(f"{attempt}: expected a completed Rust front-end attempt, received {result}")
    return result_dir, {"end_to_end": elapsed}


def benchmark(args):
    if args.samples < 1 or args.warmups < 0:
        raise ValueError("Expected at least one sample and a nonnegative warmup count")
    if args.classic_build_target and args.engine != "classic":
        raise ValueError("--classic-build-target requires --engine classic")
    if args.udf and not args.classic_build_target:
        raise ValueError("--udf requires --classic-build-target")
    if args.udf_toml and not args.udf:
        raise ValueError("--udf-toml requires --udf")
    if args.forge_udf_library and not args.standalone:
        raise ValueError("--forge-udf-library requires --standalone")
    if bool(args.forge_server) != bool(args.replay) or args.forge_server and not args.standalone:
        raise ValueError("Use --forge-server and --replay together with --standalone")
    if bool(args.forge_udf_source_checksum) != bool(args.forge_server and args.forge_udf_library):
        raise ValueError("Replaying a Forge UDF library requires --forge-udf-source-checksum")
    if args.replay_timeout <= 0:
        raise ValueError("--replay-timeout must be positive")
    if args.deadline_seconds <= 0:
        raise ValueError("--deadline-seconds must be positive")
    if args.standalone:
        if args.engine != "gen2" or args.rust_optimizer_passes or args.incremental:
            raise ValueError("--standalone uses the incremental Gen-2 pipeline profile")
        if not args.forge_reader:
            raise ValueError("--standalone requires --forge-reader to check both public artifacts")
        args.rust_lowering = True
        args.pipeline_profile = True
    if args.supervised:
        if args.incremental:
            raise ValueError("--supervised uses the pipeline profile. Omit the standalone -i flag")
        args.rust_lowering = True
        args.pipeline_profile = True
    if args.single_process:
        args.rust_lowering = True
    compilation = CompilationProfile(args.engine, args.incremental, args.pipeline_profile)
    if args.classic_build_target and not compilation.workspace and args.cargo_profile not in {"dev", "release"}:
        raise ValueError(f"The generated multi-crate workspace defines the {args.cargo_profile} profile; use --pipeline-profile")
    args.output.mkdir()
    source = args.output / "input.sql"
    source.write_bytes(args.source.read_bytes())
    profile = {
        "source_sha256": file_digest(source), "driver_sha256": file_digest(args.driver),
        "comparator_sha256": file_digest(args.comparator), "classpath": classpath_digest(args.classpath),
        "revision": args.revision, "architecture": platform.machine(), "platform": platform.platform(),
        "java": subprocess.run([args.reference_java, "-version"], capture_output=True, check=True, text=True).stderr,
        "reference_java": args.reference_java, "reference_jvm_args": args.reference_jvm_arg,
        "samples": args.samples, "warmups": args.warmups,
        "lowering": "Rust" if args.rust_lowering else "Java",
        "engine": args.engine,
        "incremental": args.incremental or args.pipeline_profile,
        "pipeline_profile": args.pipeline_profile,
        "tail": "sql2dbsp --s3-worker" if args.engine == "gen2" else "sql2dbsp --s3-worker and Java printer",
        "scope": "Fresh process per stage, warmed filesystem, ends at artifact emission",
    }
    profile["stages"] = stages(args.rust_lowering, args.rust_optimizer_passes, args.engine)
    if args.rust_lowering:
        profile["frontend_transport"] = "In-process Rust binding and lowering through S2"
    if args.supervised:
        profile.update(driver_mode="supervised", java_assertions=False, deadline_seconds=args.deadline_seconds,
                       scope="Fresh supervised SQL process through artifact publication")
    if args.single_process:
        profile.update(driver_mode="single_process", java_assertions=True,
                       tail="Rust Gen-2 writer" if args.engine == "gen2" else "Java classic writer",
                       scope="One fresh JVM per compilation through artifact emission",
                       frontend_transport="Rust binding and lowering, in-memory S2 transfer to the JVM")
        profile["stages"].pop("s3_serialization", None)
        profile["stages"]["schema_dataflow_diagnostics"] = "Java"
    if args.standalone:
        profile.update(driver_mode="standalone", java_assertions=False, tail="Rust streaming Gen-2 writer",
                       scope="Fresh SQL process through public Gen-2 artifact emission",
                       frontend_transport="In-process Rust arena",
                       forge_reader_sha256=file_digest(args.forge_reader),
                       stages={"parse_and_bind": "Rust", "lower": "Rust", "optimize": "standalone Rust",
                               "public_artifacts": "Rust"})
        if args.forge_udf_library:
            profile["forge_udf_library_sha256"] = file_digest(args.forge_udf_library)
        if args.forge_server:
            profile.update(forge_server_sha256=file_digest(args.forge_server), replay_sha256=file_digest(args.replay),
                           forge_udf_source_checksum=args.forge_udf_source_checksum, replay_timeout=args.replay_timeout)
    if args.classic_build_target:
        if compilation.workspace:
            template = None
            lock = benchmark_classic_build.TEMPLATE.parents[1] / "Cargo.lock"
        else:
            template = args.output / "build-template"
            benchmark_classic_build.prepare_template(template, args.udf_toml)
            lock = template / "Cargo.lock"
        profile.update(
            scope="Fresh compiler processes through Cargo linking",
            cargo_build={
                "profile": args.cargo_profile, "shared_build_dir": str(args.classic_build_target.resolve()),
                "incremental": False, "generated_workspace": compilation.workspace,
                "features": [] if compilation.workspace else ["catalog"], "seed_lock_sha256": file_digest(lock),
                "rustc": subprocess.check_output(["rustc", "-Vv"], text=True),
                "cargo": subprocess.check_output(["cargo", "-V"], text=True).strip(),
            },
        )
        if args.udf:
            profile["cargo_build"]["udf_sha256"] = file_digest(args.udf)
        if args.udf_toml:
            profile["cargo_build"]["udf_toml_sha256"] = file_digest(args.udf_toml)
    if args.rust_optimizer_passes or args.single_process:
        library = optimizer_library(args.driver)
        profile["optimizer_library"] = {"path": str(library), "sha256": file_digest(library)}
    (args.output / "profile.json").write_text(json.dumps(profile, indent=2) + "\n")
    candidate_name = "standalone_rust" if args.standalone else "mixed"
    observations = {"direct_java": [], candidate_name: []}
    with (args.output / "samples.jsonl").open("x") as records:
        for index in range(args.warmups + args.samples):
            trial = args.output / f"pair-{index:03}"
            trial.mkdir()
            reference = trial / "direct"
            candidate = trial / candidate_name
            candidate_artifacts = candidate
            order = list(observations)
            if index % 2:
                order.reverse()
            elapsed = {}
            builds = {}
            for mode in order:
                start = time.perf_counter_ns()
                if mode == "direct_java":
                    elapsed[mode] = direct(source, reference, args.classpath, args.engine, args.incremental,
                                           args.pipeline_profile, assertions=not (args.supervised or args.standalone),
                                           java=args.reference_java, jvm_args=args.reference_jvm_arg)
                elif args.standalone:
                    subprocess.run([args.driver, "--emit-gen2", candidate, source], check=True)
                    elapsed[mode] = time.perf_counter_ns() - start
                    candidate_times = {"end_to_end": elapsed[mode]}
                elif args.supervised:
                    candidate_artifacts, candidate_times = compile_supervised(source, candidate, args, compilation)
                    elapsed[mode] = candidate_times["end_to_end"]
                elif args.single_process:
                    elapsed[mode] = direct(source, candidate, args.classpath, args.engine, args.incremental,
                                           args.pipeline_profile, library=library, revision=args.revision,
                                           rust_passes=args.rust_optimizer_passes)
                    candidate_times = {"end_to_end": elapsed[mode]}
                else:
                    candidate_times = compile_program(
                        source, candidate, args.driver, args.classpath, args.revision,
                        args.rust_lowering, args.rust_optimizer_passes, args.engine, args.incremental, args.pipeline_profile,
                        keep_bound_checkpoint=False,
                    )
                    elapsed[mode] = candidate_times["end_to_end"]
                if args.classic_build_target:
                    artifacts = reference if mode == "direct_java" else candidate_artifacts
                    finished, builds[mode] = benchmark_classic_build.build(
                        template, artifacts, args.classic_build_target, args.output / "linked" / mode,
                        args.cargo_profile, work_dir=reference if mode == "direct_java" else candidate,
                        udf=args.udf, udf_toml=args.udf_toml,
                    )
                    builds[mode]["sql_compilation_ns"] = elapsed[mode]
                    elapsed[mode] = finished - start
                # Preserve each expensive invocation even if the other compiler or
                # a later comparison fails. samples.jsonl contains verified pairs.
                (trial / f"{mode}-timing.json").write_text(json.dumps({"elapsed_ns": elapsed[mode]}) + "\n")
            if args.standalone:
                (trial / "elapsed_ns.json").write_text(json.dumps(elapsed, indent=2) + "\n")
                transcripts = []
                for directory in (reference, candidate_artifacts):
                    with (directory / "forge.log").open("xb") as log:
                        command = [args.forge_reader, directory]
                        if args.forge_udf_library:
                            command.append(args.forge_udf_library)
                        subprocess.run(command, stdout=log, stderr=log, check=True)
                    if args.forge_server:
                        rows = replay_gen2(args.forge_server, directory, args.replay, directory / "replay",
                                           timeout=args.replay_timeout, udf_library=args.forge_udf_library,
                                           udf_source_checksum=args.forge_udf_source_checksum)
                        transcripts.append(record_json(rows))
                if transcripts and transcripts[0] != transcripts[1]:
                    raise ValueError(f"Forge runtime output differs. See {trial}")
            compare(reference, candidate_artifacts, args.comparator, args.engine, compilation.workspace,
                    supervised=args.supervised, single_process=args.single_process or args.standalone,
                    sequential=args.standalone)
            if builds and builds["direct_java"]["lock_sha256"] != builds["mixed"]["lock_sha256"]:
                raise ValueError("Cargo selected different dependencies for the two builds")
            warmup = index < args.warmups
            record = {"pair": index, "warmup": warmup, "order": order, "elapsed_ns": elapsed}
            record[f"{candidate_name}_stage_ns"] = {k: v for k, v in candidate_times.items() if k != "end_to_end"}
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
    parser.add_argument("--reference-java", default="java", help="Java executable for the direct reference compiler")
    parser.add_argument("--reference-jvm-arg", action="append", default=[], metavar="ARG",
                        help="JVM argument for the direct reference compiler, e.g. --reference-jvm-arg=-Xss8m")
    parser.add_argument("--revision", required=True)
    add_profile_options(parser)
    parser.add_argument("--engine", choices=("gen2", "classic"), default="gen2")
    parser.add_argument("--classic-build-target", type=Path,
                        help="include Cargo linking, using this target directory for shared dependencies")
    parser.add_argument("--udf", type=Path, help="compile the same external Rust function implementations on both sides")
    parser.add_argument("--udf-toml", type=Path, help="pipeline manager UDF dependency declarations")
    parser.add_argument("--cargo-profile", choices=("dev", "release", "optimized", "unoptimized", "optimized_symbols"), default="release",
                        help="Cargo profile for the linked classic binary (default: release)")
    parser.add_argument("--warmups", type=int, help="warmup pairs (default 3, or 0 with --single-pair)")
    parser.add_argument("--rust-lowering", action="store_true", help="time Rust lowering through S2")
    host = parser.add_mutually_exclusive_group()
    host.add_argument("--supervised", action="store_true",
                        help="time the pipeline-profile Rust front end through supervised artifact publication")
    parser.add_argument("--deadline-seconds", type=int, default=300,
                        help="compiler deadline per supervised attempt (default: 300 seconds)")
    host.add_argument("--single-process", action="store_true",
                      help="run the Rust front end and the optimizer in one JVM without checkpoint files")
    host.add_argument("--standalone", action="store_true",
                      help="run the Rust SQL compiler through optimized Gen-2 emission (one pair by default)")
    parser.add_argument("--forge-reader", type=Path,
                        help="Forge check_forge_output executable for the standalone Gen-2 comparison")
    parser.add_argument("--forge-udf-library", type=Path,
                        help="load this Gen-2 UDF library when checking both standalone artifacts")
    parser.add_argument("--forge-server", type=Path, help="Forge pipeline executable for replaying both Gen-2 circuits")
    parser.add_argument("--replay", type=Path, help="JSON transactions and expected changes for the Forge server")
    parser.add_argument("--replay-timeout", type=int, default=120, help="startup or transaction deadline in seconds")
    parser.add_argument("--forge-udf-source-checksum", help="source checksum for the replayed Gen-2 UDF library")
    parser.add_argument("--rust-optimizer-passes", action="store_true",
                        help="benchmark the Java optimizer with the Rust JNI passes enabled")
    parser.add_argument("--samples", type=int, help="measured pairs (default 20, or 1 with --single-pair)")
    parser.add_argument("--single-pair", action="store_true",
                        help="run one measured pair without warmups for expensive workloads")
    args = parser.parse_args()
    if args.single_pair and (args.samples is not None or args.warmups is not None):
        parser.error("--single-pair already sets --samples 1 and --warmups 0")
    if args.samples is None:
        args.samples = 1 if args.single_pair or args.standalone else 20
    if args.warmups is None:
        args.warmups = 0 if args.single_pair or args.standalone else 3
    benchmark(args)
