#!/usr/bin/env python3
"""Measure Rust S2 availability under the compiler options captured by each classic runtime test."""

import argparse
import json
from pathlib import Path
import subprocess

from run_p2_runtime import file_hash, frozen_cases


def measure(population, corpus, compiler, output):
    output.mkdir()
    supported = output / "supported.jsonl"
    lowered = refused = 0
    with supported.open("x") as accepted, (output / "refused.jsonl").open("x") as rejected:
        for source, _, case in frozen_cases(population, corpus):
            request = {"id": source["id"], "submissions": case["submissions"],
                       "options": case.get("compilation_options", case["options"])}
            command = [compiler, "--lower-submissions", case["producer_commit"], case["runtime_commit"], "-"]
            result = subprocess.run(command, input=json.dumps(request), text=True,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            if result.returncode == 0:
                accepted.write(json.dumps(source) + "\n")
                lowered += 1
            elif result.returncode == 1 and result.stderr.strip():
                rejected.write(json.dumps({"id": source["id"], "error": result.stderr.strip()}) + "\n")
                refused += 1
            else:
                raise RuntimeError(f"{source['id']}: compiler exited {result.returncode}: {result.stderr}")
    if lowered + refused == 0:
        raise ValueError("Empty frozen population")
    report = {"population_sha256": file_hash(population), "worker_sha256": file_hash(compiler),
              "supported_sha256": file_hash(supported), "lowered": lowered, "refused": refused}
    (output / "complete.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("population", type=Path)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--worker", type=Path, required=True)
    args = parser.parse_args()
    measure(args.population, args.corpus, args.worker.resolve(strict=True), args.output)
