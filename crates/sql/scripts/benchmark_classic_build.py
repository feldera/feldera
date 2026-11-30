"""Build each measured classic circuit in a fresh package with a shared dependency cache."""

import json
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import time

from run_p2_runtime import TEMPLATE, file_hash, standalone_manifest


def prepare_template(directory):
    directory.mkdir()
    source = directory / "src"
    source.mkdir()
    for name in ("lib.rs", "udf.rs"):
        (source / name).touch()
    shutil.copyfile(Path(__file__).with_name("benchmark_pipeline_main.rs"), source / "main.rs")
    (directory / "Cargo.toml").write_text(standalone_manifest("sql_pipeline"))
    # Resolve the standalone manifest once, seeded with the checkout's locked runtime.
    # Each timed build consumes the resulting lockfile in --locked mode.
    shutil.copyfile(TEMPLATE.parents[1] / "Cargo.lock", directory / "Cargo.lock")
    subprocess.run(["cargo", "tree", "--offline", "--manifest-path", directory / "Cargo.toml",
                    "--depth", "0", "--features", "catalog"], stdout=subprocess.DEVNULL, check=True)


def build(template, artifacts, shared_build_dir, target_dir, profile, *, work_dir=None, udf=None):
    start = time.perf_counter_ns()
    work_dir = artifacts if work_dir is None else work_dir
    project = work_dir / "package"
    if template is None:
        shutil.copytree(artifacts / "rust", project)
        shutil.copyfile(TEMPLATE.parents[1] / "Cargo.lock", project / "Cargo.lock")
        # The manager seeds a fresh workspace with the runtime lock. Cargo adds
        # the generated, query-specific packages when resolving the workspace.
        flags = ["--workspace"]
        generated = {p.resolve() for p in project.glob("crates/*/Cargo.toml")}
        udf_path = project / "crates" / "feldera_pipe_sql_pipeline_globals" / "src" / "udf.rs"
    else:
        shutil.copytree(template, project)
        for output, source in (("circuit.rs", "lib.rs"), ("stubs.rs", "stubs.rs")):
            shutil.copyfile(artifacts / output, project / "src" / source)
        flags = ["--locked", "--features", "catalog", "--bin", "sql_pipeline"]
        generated = {(project / "Cargo.toml").resolve()}
        udf_path = project / "src" / "udf.rs"
    if udf is not None:
        shutil.copyfile(udf, udf_path)
    manifest = (project / "Cargo.toml").resolve()
    log = work_dir / "cargo.jsonl"
    with log.open("xb") as stream:
        subprocess.run(["cargo", "build", "--offline", *flags, "--profile", profile, "--manifest-path", manifest,
                        "--target-dir", target_dir, "--message-format=json-render-diagnostics"], check=True,
                       env={**os.environ, "CARGO_INCREMENTAL": "0",
                            "CARGO_BUILD_BUILD_DIR": str(shared_build_dir.resolve())}, stdout=stream)
    finished = time.perf_counter_ns()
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
            package = Path(record["manifest_path"])
            if package in generated:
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
    executable = executables[0]
    if not executable.is_relative_to(target_dir.resolve()) or not executable.is_file():
        raise ValueError(f"Missing pipeline executable at {executable}")
    return finished, {"cargo_build_ns": finished - start, "rebuilt_dependency_artifacts": rebuilt_dependencies,
                      "generated_crates": len(built), "lock_sha256": file_hash(project / "Cargo.lock"),
                      "runtime_dependencies_sha256": hashlib.sha256(json.dumps(sorted(dependencies)).encode()).hexdigest(),
                      "executable": str(executable)}
