#!/usr/bin/env python3
"""Collect documented SQL examples, shipped demos and benchmark queries for ParserProbe."""

import argparse
import json
from pathlib import Path
import re

REPOSITORY = Path(__file__).resolve().parents[3]
OPEN_FENCE = re.compile(r"^[ \t]*(`{3,}|~{3,})[ \t]*(\S*)")


def sql_blocks(path):
    closing = None
    for number, line in enumerate(path.read_text().splitlines(keepends=True), 1):
        if closing is None:
            match = OPEN_FENCE.match(line)
            if match:
                marker, language = match.groups()
                closing = re.compile(rf"[ \t]*{marker[0]}{{{len(marker)},}}[ \t]*\r?\n?")
                start = number
                lines = []
        elif closing.fullmatch(line):
            if language.lower() == "sql":
                yield f"{path.relative_to(REPOSITORY)}:{start}", "".join(lines)
            closing = None
        else:
            lines.append(line)


def examples():
    for path in sorted((REPOSITORY / "docs.feldera.com/docs").rglob("*")):
        if path.suffix in (".md", ".mdx"):
            yield from sql_blocks(path)
    resources = REPOSITORY / "sql-to-dbsp-compiler/SQL-compiler/src/test/resources"
    for path in [
        *sorted((REPOSITORY / "crates/pipeline-manager/demos/sql").glob("*.sql")),
        *sorted((REPOSITORY / "benchmark/feldera-sql/benchmarks").rglob("*.sql")),
        resources / "tpch.sql",
        resources / "tpcds.sql",
    ]:
        yield str(path.relative_to(REPOSITORY)), path.read_text()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    with args.output.open("x") as output:
        for name, sql in examples():
            submission = {"batch": 0, "many": True, "sql": sql}
            print(json.dumps({"id": name, "submissions": [submission]}), file=output)
