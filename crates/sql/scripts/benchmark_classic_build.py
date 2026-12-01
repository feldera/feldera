"""Build each measured classic circuit in a fresh package with a shared dependency cache."""

import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import time
import tomllib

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


def compiler_source_sizes(manifests):
    """Measure the sources in the generated packages, including their installed UDFs."""
    files = total = largest = wiring = 0
    for manifest in manifests:
        src = manifest.parent / "src"
        for source in src.rglob("*.rs"):
            size = source.stat().st_size
            files += 1
            total += size
            largest = max(largest, size)
        stream_layout = src / "wiring.bin"
        if stream_layout.is_file():
            wiring += stream_layout.stat().st_size
    return {"rust_files": files, "rust_bytes": total, "largest_rust_file_bytes": largest,
            "wiring_bytes": wiring}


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
        main = "feldera_pipe_sql_pipeline_main"
        if bin_rustc_args:
            # Resolve features with the server present. A preliminary --lib build
            # can compile all operators again when the server enables more features.
            command = ("rustc", ["-p", main, "--bin", main], ["--", *bin_rustc_args])
        else:
            command = ("build", ["--workspace"], [])
        generated = {p.resolve() for p in project.glob("crates/*/Cargo.toml")}
        install_udf(project / "crates" / "feldera_pipe_sql_pipeline_globals" / "src", udf, udf_toml)
    else:
        shutil.copytree(template, project)
        for output, source in (("circuit.rs", "lib.rs"), ("stubs.rs", "stubs.rs")):
            shutil.copyfile(artifacts / output, project / "src" / source)
        flags = ["--locked", "--features", "catalog", "--bin", "sql_pipeline"]
        command = ("rustc", flags, ["--", *bin_rustc_args]) if bin_rustc_args else ("build", flags, [])
        generated = {(project / "Cargo.toml").resolve()}
        if udf:
            shutil.copyfile(udf, project / "src" / "udf.rs")
    manifest = (project / "Cargo.toml").resolve()
    log = work_dir / "cargo.jsonl"
    diagnostics = work_dir / "cargo.stderr"
    invocations = []
    built = set()
    executables = []
    libraries = set()
    dependencies = set()
    rebuilt_dependencies = 0

    def invoke(subcommand, flags, extra):
        nonlocal rebuilt_dependencies
        argv = ["cargo", subcommand, "--offline", *flags, "--profile", profile, "--manifest-path", manifest,
                "--target-dir", target_dir, "--message-format=json-render-diagnostics", *extra]
        with log.open("ab") as stream, diagnostics.open("ab") as errors:
            offset = stream.tell()
            invoked = time.perf_counter_ns()
            result = subprocess.run(argv, env={**os.environ, "CARGO_INCREMENTAL": "0",
                                    "CARGO_BUILD_BUILD_DIR": str(shared_build_dir.resolve())}, stdout=stream, stderr=errors)
            finished = time.perf_counter_ns()
        invocations.append({"command": list(map(str, argv)), "wall_ns": finished - invoked,
                            "exit_code": result.returncode})
        (work_dir / "cargo-timing.json").write_text(json.dumps(invocations, indent=2) + "\n")
        if result.returncode:
            raise RuntimeError(f"cargo {subcommand} exited with {result.returncode}. See {diagnostics}")
        with log.open("rb") as stream:
            stream.seek(offset)
            for line in stream:
                record = json.loads(line)
                if record["reason"] != "compiler-artifact":
                    continue
                package = Path(record["manifest_path"]).resolve()
                if package in generated:
                    if record["fresh"] and package not in built:
                        raise ValueError(f"Cargo reused the measured pipeline target: {record['target']['name']}")
                    built.add(package)
                    if "bin" in record["target"]["kind"]:
                        executables.append(Path(record["executable"]))
                    elif "lib" in record["target"]["kind"]:
                        libraries.add(package)
                else:
                    dependencies.add((record["package_id"], record["target"]["name"], tuple(sorted(record["features"]))))
                    rebuilt_dependencies += int(not record["fresh"])
        return finished

    finished = invoke(*command)
    missing = sorted(generated - built)
    if template is None and bin_rustc_args and missing:
        # Build only the libraries the server did not reach. Selecting the
        # whole workspace again can rebuild its transitive dependencies with
        # a different feature set.
        flags = ["--locked", "--lib"]
        for path in missing:
            with path.open("rb") as package_manifest:
                name = tomllib.load(package_manifest)["package"]["name"]
            flags.extend(["-p", name])
        finished = invoke("build", flags, [])
    if built != generated or not libraries or len(executables) != 1:
        raise ValueError(f"Incomplete pipeline build: missing crates {generated - built}, binaries {executables}")
    executable = executables[0].resolve()
    if not executable.is_relative_to(target_dir.resolve()) or not executable.is_file():
        raise ValueError(f"Missing pipeline executable at {executable}")
    return finished, {"cargo_build_ns": finished - start, "rebuilt_dependency_artifacts": rebuilt_dependencies,
                      "generated_crates": len(built), "generated_library_targets": len(libraries),
                      "source_sizes": compiler_source_sizes(built),
                      "executable_bytes": executable.stat().st_size, "lock_sha256": file_hash(project / "Cargo.lock"),
                      "runtime_dependencies_sha256": hashlib.sha256(json.dumps(sorted(dependencies)).encode()).hexdigest(),
                      "executable": str(executable)}
