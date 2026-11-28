"""Build each measured classic circuit in a fresh package with a shared dependency cache."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from run_p2_runtime import TEMPLATE, standalone_manifest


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


def build(template, artifacts, shared_build_dir, target_dir, profile):
    start = time.perf_counter_ns()
    project = artifacts / "package"
    shutil.copytree(template, project)
    for output, source in (("circuit.rs", "lib.rs"), ("stubs.rs", "stubs.rs")):
        shutil.copyfile(artifacts / output, project / "src" / source)
    manifest = (project / "Cargo.toml").resolve()
    log = artifacts / "cargo.jsonl"
    with log.open("xb") as stream:
        subprocess.run(["cargo", "build", "--locked", "--offline", "--features", "catalog",
                        "--bin", "sql_pipeline", "--profile", profile, "--manifest-path", manifest,
                        "--target-dir", target_dir, "--message-format=json-render-diagnostics"], check=True,
                       env={**os.environ, "CARGO_INCREMENTAL": "0",
                            "CARGO_BUILD_BUILD_DIR": str(shared_build_dir.resolve())}, stdout=stream)
    finished = time.perf_counter_ns()
    targets = {}
    rebuilt_dependencies = 0
    with log.open() as stream:
        for line in stream:
            record = json.loads(line)
            if record["reason"] != "compiler-artifact":
                continue
            if Path(record["manifest_path"]) == manifest:
                if record["fresh"]:
                    raise ValueError(f"Cargo reused the measured pipeline target: {record['target']['name']}")
                for kind in record["target"]["kind"]:
                    targets[kind] = record["executable"]
            elif not record["fresh"]:
                rebuilt_dependencies += 1
    if (set(targets) != {"bin", "lib"} or not targets["bin"]
            or not Path(targets["bin"]).is_relative_to(target_dir.resolve())
            or not Path(targets["bin"]).is_file()):
        raise ValueError(f"Cargo did not compile and link the measured pipeline: {targets}")
    return finished, {"cargo_build_ns": finished - start, "rebuilt_dependency_artifacts": rebuilt_dependencies,
                      "executable": targets["bin"]}
