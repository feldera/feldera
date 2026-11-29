#!/usr/bin/env python3
"""Repeat seven Nexmark queries over independent sets of source tables."""

import argparse
from pathlib import Path
import re
import sys


NEXMARK = Path(__file__).resolve().parents[3] / "benchmark/feldera-sql/benchmarks/nexmark"
QUERIES = (1, 2, 3, 4, 10, 17, 20)


def write_workload(copies, stream):
    schema = (NEXMARK / "table.sql").read_text().format(events=1_000_000, cores=4, lateness="")
    queries = "\n".join((NEXMARK / "queries" / f"q{i}.sql").read_text() for i in QUERIES)
    tables = re.compile(r"\bCREATE TABLE\s+(?:auction|bid|person)\b", re.IGNORECASE)
    # 'auction' also names a column of bid. Qualify only its FROM/JOIN uses.
    # A comma introduces the bid table in Q4.
    relations = re.compile(r"\b(?:FROM|JOIN)\s+(?:auction|bid|person)\b|"
                           r",\s*bid(?=\s+B\b)|"
                           r"\bCREATE VIEW\s+q\d+\b", re.IGNORECASE)
    for copy in range(copies):
        suffix = f"_{copy}"
        if copy:
            stream.write("\n")
        stream.write(tables.sub(lambda m: m[0] + suffix, schema))
        stream.write("\n")
        stream.write(relations.sub(lambda m: m[0] + suffix, queries))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("copies", type=int, help="number of independent seven-view SQL workloads")
    args = parser.parse_args()
    if args.copies < 1:
        parser.error("copies must be positive")
    write_workload(args.copies, sys.stdout)
