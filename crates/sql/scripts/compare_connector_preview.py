#!/usr/bin/env python3
"""Compare sql2dbsp --preview with the full compiler on connector_cases SQL fixtures."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import json
from itertools import islice
from pathlib import Path
import subprocess


def compare(compiler, cases, reference, output, jobs):
    def check(pair):
        case, expected = map(json.loads, pair)
        if case["id"] != expected["id"] or type(expected["compiler_bug"]) is not bool:
            raise ValueError(f"Invalid Java reference for {case['id']}")
        result = subprocess.run([compiler, "--preview", "-"], input=case["source"]["program"],
                                capture_output=True, text=True, check=True, timeout=30)
        actual = json.loads(result.stdout)
        if expected["compiler_bug"]:
            return {"id": case["id"], "rust_status": actual["status"]}
        fields = ("warning", "error_type", "start_line_number", "start_column", "snippet")
        warnings = [message | message["position"] for message in expected["warnings"]]
        messages = actual["messages"]
        status = "bound" if expected["accepted"] else "error"
        same_fields = all([d[key] for d in warnings] == [d[key] for d in messages] for key in fields)
        if actual["status"] != status or not same_fields:
            raise ValueError(f"{case['id']}: expected {status} {warnings}, got {actual}")
        end_equal = [(d["end_line_number"], d["end_column"]) for d in warnings] == [
            (d["end_line_number"], d["end_column"]) for d in messages]
        text_equal = [d["message"] for d in warnings] == [d["message"] for d in messages]
        return case["source"]["policy"], end_equal, text_equal

    policies = Counter()
    reference_failures = []
    same_end = same_text = 0
    with cases.open() as inputs, reference.open() as oracle, ThreadPoolExecutor(jobs) as pool:
        # Process bounded batches so the full source and diagnostic corpus need not fit in RAM.
        pairs = zip(inputs, oracle, strict=True)
        while batch := list(islice(pairs, 128)):
            for result in pool.map(check, batch):
                if isinstance(result, dict):
                    reference_failures.append(result)
                    continue
                policy, end_equal, text_equal = result
                policies[policy] += 1
                same_end += end_equal
                same_text += text_equal
    if not policies and not reference_failures:
        raise ValueError("Empty connector SQL population")
    report = {"matched": sum(policies.values()), "matched_by_policy": policies,
              "equal_ends": same_end, "equal_message_text": same_text}
    if reference_failures:
        report["java_internal_errors"] = reference_failures
    with output.open("x") as destination:
        json.dump(report, destination, indent=2)
        destination.write("\n")
    if reference_failures:
        raise ValueError(f"{len(reference_failures)} Java internal errors prevented comparison; see {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compiler", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    compare(args.compiler, args.cases, args.reference, args.output, args.jobs)
