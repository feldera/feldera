#!/usr/bin/env python3
"""Compare every available Rust S2 against Java lowering of the same bound program."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from validate_table_lowering import compare_checkpoints


def compare(audit, output, compiler, comparator, classpath, binding_report=None):
    output.mkdir()
    revision = "submission-audit"
    with (audit / "cases.jsonl").open() as source:
        requested = {case["id"] for line in source if (case := json.loads(line)).get("rust_s2")}
    rejections = {}
    if binding_report:
        report = json.loads(binding_report.read_bytes())
        if report["mismatches"]:
            raise ValueError("Binding report contains parity failures")
        rejections = report["matched_engine_rejections"]
    checked = []
    with (audit / "bound.jsonl").open() as source:
        for line in source:
            program = json.loads(line)
            case_id = program["id"]
            if case_id not in requested:
                continue
            requested.remove(case_id)
            directory = output / hashlib.sha256(case_id.encode()).hexdigest()
            directory.mkdir()
            bound = directory / "bound.json"
            bound.write_text(line)
            golden = directory / "java"
            subprocess.run(["java", "-ea", "-cp", classpath,
                            "org.dbsp.sqlCompiler.compiler.sql.tools.BoundProgramReplay",
                            bound, golden, revision, "S2"], check=True)
            actual = directory / "rust.s2.json"
            with actual.open("xb") as artifact:
                subprocess.run([compiler, "--lower-s1", revision, revision, bound], stdout=artifact, check=True)
            compare_checkpoints(directory, golden / "s2.json", actual, comparator)
            # The structural oracle follows graph edges irrespective of definition order.
            # The runtime decoder must also resolve references while reading the checkpoint.
            engine_flags = ["--gen2"] if program["context"]["options"]["ioOptions"]["gen2"] else []
            command = ["java", "-ea", "-cp", classpath, "org.dbsp.sqlCompiler.CompilerMain",
                       *engine_flags, "--noRust", "--dump-producer-commit", revision,
                       "--dump-runtime-abi", revision, "--read-s2"]
            destination = directory / "resumed.s3.json"
            if case_id in rejections:
                # Require the same public engine limitation on both checkpoints.
                # A decode failure or an unrelated refusal cannot satisfy this check.
                def refusal(checkpoint):
                    result = subprocess.run([*command, checkpoint, "--write-s3", destination],
                                            capture_output=True, text=True)
                    if (result.returncode != 1 or destination.exists() or not rejections[case_id]
                            or not all(msg in result.stderr for msg in rejections[case_id])):
                        raise ValueError(f"{case_id}: unexpected S2 replay outcome: {result.stderr}")
                    return result.stderr
                if refusal(golden / "s2.json") != refusal(actual):
                    raise ValueError(f"{case_id}: engine rejection differs between checkpoints")
            else:
                subprocess.run([*command, actual, "--write-s3", destination], check=True)
            checked.append(case_id)
    if requested or not checked or len(checked) != json.loads((audit / "complete.json").read_bytes())["lowered"]:
        raise ValueError("Incomplete S2 comparison")
    report = {"scope": "Detached lowering of all available cases in the default-profile submission audit",
              "equal": True, "cases": checked, "matched_engine_rejections": sorted(set(checked) & rejections.keys())}
    (output / "complete.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compiler", required=True, type=Path)
    parser.add_argument("--comparator", required=True, type=Path)
    parser.add_argument("--classpath", required=True)
    parser.add_argument("--binding-report", type=Path, help="Direct Java versus bound-program comparison report")
    args = parser.parse_args()
    compare(args.audit, args.output, args.compiler, args.comparator, args.classpath, args.binding_report)
