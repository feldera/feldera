"""Build each measured classic circuit in a fresh package with a shared dependency cache."""

import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import time

from run_p2_runtime import TEMPLATE, file_hash, standalone_manifest


def prepare_template(directory, udf_toml=None):
    directory.mkdir()
    source = directory / "src"
    source.mkdir()
    for name in ("lib.rs", "udf.rs"):
        (source / name).touch()
    shutil.copyfile(Path(__file__).with_name("benchmark_pipeline_main.rs"), source / "main.rs")
    (directory / "Cargo.toml").write_text(standalone_manifest("sql_pipeline"))
    if udf_toml:
        add_udf_dependencies(directory / "Cargo.toml", udf_toml)
    # Resolve the standalone manifest once, seeded with the checkout's locked runtime.
    # Each timed build consumes the resulting lockfile in --locked mode.
    shutil.copyfile(TEMPLATE.parents[1] / "Cargo.lock", directory / "Cargo.lock")
    subprocess.run(["cargo", "tree", "--offline", "--manifest-path", directory / "Cargo.toml",
                    "--depth", "0", "--features", "catalog"], stdout=subprocess.DEVNULL, check=True)


def add_udf_dependencies(manifest, udf_toml):
    contents = manifest.read_text()
    header = "[dependencies]\n"
    if contents.count(header) != 1:
        raise ValueError(f"{manifest}: expected a single dependency table")
    manifest.write_text(contents.replace(header, header + udf_toml.read_text() + "\n", 1))


def install_udf(src, udf, udf_toml):
    if udf_toml and not udf:
        raise ValueError("UDF dependencies require a Rust UDF implementation")
    if udf:
        shutil.copyfile(udf, src / "udf.rs")
    if udf_toml:
        add_udf_dependencies(src.parent / "Cargo.toml", udf_toml)


def build(template, artifacts, shared_build_dir, target_dir, profile, *, work_dir=None, udf=None, udf_toml=None,
          bin_rustc_args=()):
    start = time.perf_counter_ns()
    work_dir = artifacts if work_dir is None else work_dir
    project = work_dir / "package"
    if template is None:
        # The standalone compiler publishes its profiler files beside Cargo.toml.
        # Only copy build inputs. A WORKER report can be hundreds of megabytes.
        shutil.copytree(artifacts / "rust", project, ignore=shutil.ignore_patterns("dataflow.json", "schema.json", "diagnostics.json"))
        shutil.copyfile(TEMPLATE.parents[1] / "Cargo.lock", project / "Cargo.lock")
        # The manager seeds a fresh workspace with the runtime lock. Cargo adds
        # the generated, query-specific packages when resolving the workspace.
        commands = [("build", ["--workspace"], [])]
        if bin_rustc_args:
            # Build every generated library, including any not referenced by main.
            # Apply linker options only to the server, keeping dependency builds identical.
            main = "feldera_pipe_sql_pipeline_main"
            commands = [("build", ["--workspace", "--lib"], []),
                        ("rustc", ["--locked", "-p", main, "--bin", main], ["--", *bin_rustc_args])]
        generated = {p.resolve() for p in project.glob("crates/*/Cargo.toml")}
        install_udf(project / "crates" / "feldera_pipe_sql_pipeline_globals" / "src", udf, udf_toml)
    else:
        shutil.copytree(template, project)
        for output, source in (("circuit.rs", "lib.rs"), ("stubs.rs", "stubs.rs")):
            shutil.copyfile(artifacts / output, project / "src" / source)
        flags = ["--locked", "--features", "catalog", "--bin", "sql_pipeline"]
        commands = [("rustc", flags, ["--", *bin_rustc_args])] if bin_rustc_args else [("build", flags, [])]
        generated = {(project / "Cargo.toml").resolve()}
        if udf:
            shutil.copyfile(udf, project / "src" / "udf.rs")
    manifest = (project / "Cargo.toml").resolve()
    log = work_dir / "cargo.jsonl"
    diagnostics = work_dir / "cargo.stderr"
    invocations = []
    with log.open("xb") as stream, diagnostics.open("xb") as errors:
        for subcommand, flags, extra in commands:
            command = ["cargo", subcommand, "--offline", *flags, "--profile", profile, "--manifest-path", manifest,
                       "--target-dir", target_dir, "--message-format=json-render-diagnostics", *extra]
            invoked = time.perf_counter_ns()
            result = subprocess.run(command, env={**os.environ, "CARGO_INCREMENTAL": "0",
                                    "CARGO_BUILD_BUILD_DIR": str(shared_build_dir.resolve())}, stdout=stream, stderr=errors)
            finished = time.perf_counter_ns()
            invocations.append({"command": list(map(str, command)), "wall_ns": finished - invoked,
                                "exit_code": result.returncode})
            (work_dir / "cargo-timing.json").write_text(json.dumps(invocations, indent=2) + "\n")
            if result.returncode:
                raise RuntimeError(f"cargo {subcommand} exited with {result.returncode}. See {diagnostics}")
    built = set()
    executables = []
    libraries = 0
    rebuilt_dependencies = 0
    dependencies = set()
    with log.open() as stream:
        for line in stream:
            record = json.loads(line)
            if record["reason"] != "compiler-artifact":
                continue
            package = Path(record["manifest_path"]).resolve()
            if package in generated:
                if record["fresh"] and package in built:
                    # The server consumes the libraries built by the first invocation.
                    continue
                if record["fresh"]:
                    raise ValueError(f"Cargo reused the measured pipeline target: {record['target']['name']}")
                built.add(package)
                if "bin" in record["target"]["kind"]:
                    executables.append(Path(record["executable"]))
                elif "lib" in record["target"]["kind"]:
                    libraries += 1
            else:
                dependencies.add((record["package_id"], record["target"]["name"], tuple(sorted(record["features"]))))
                rebuilt_dependencies += int(not record["fresh"])
    if built != generated or libraries == 0 or len(executables) != 1:
        raise ValueError(f"Incomplete pipeline build: missing crates {generated - built}, binaries {executables}")
    executable = executables[0].resolve()
    if not executable.is_relative_to(target_dir.resolve()) or not executable.is_file():
        raise ValueError(f"Missing pipeline executable at {executable}")
    return finished, {"cargo_build_ns": finished - start, "rebuilt_dependency_artifacts": rebuilt_dependencies,
                      "generated_crates": len(built), "generated_library_targets": libraries,
                      "executable_bytes": executable.stat().st_size, "lock_sha256": file_hash(project / "Cargo.lock"),
                      "runtime_dependencies_sha256": hashlib.sha256(json.dumps(sorted(dependencies)).encode()).hexdigest(),
                      "executable": str(executable)}
