#!/usr/bin/env python3
"""Checks that every Rust test denies `clippy::disallowed_methods`.

The lint bans real time in tests (see clippy.toml). The workspace allows it, because production
code may use time, so the tests have to turn it on:

| Where | Attribute |
|---|---|
| A test module | `#[deny(clippy::disallowed_methods)]` before `mod` |
| A test function outside of a test module | the same, before `fn` |
| An integration test, or a file with `#![cfg(test)]` | `#![deny(clippy::disallowed_methods)]` |

An attribute also covers everything inside, and the file that a `mod name;` names. An `allow` of the
lint is an error, because it would end the ban without a reason: use `expect` with one.

The script also checks that every crate takes the lints of the workspace, and that each
clippy.toml bans the same methods: clippy reads only the one that is nearest to the crate.

scripts/test_check_test_lints.py tests it.

Usage: scripts/check-test-lints.py [--fix]
"""

import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

LINT = "clippy::disallowed_methods"
# The lint groups that hold the lint.
GROUPS = "clippy::(?:all|style)"
# Comments, strings and characters. A quote that starts a lifetime does not match.
NOT_CODE = re.compile(
    r"""//[^\n]*
      | /\*.*?\*/
      | (?<!\w)b?r(?P<hashes>\#*)".*?"(?P=hashes)
      | "(?:[^"\\]|\\.)*"
      | '(?:[^'\\\n]|\\(?:x..|u\{[^}]*\}|.))'""",
    re.VERBOSE | re.DOTALL,
)
TOKEN = re.compile(
    r"(?P<attribute>#(?P<inner>!?)\[)"
    r"|\b(?P<macro>macro_rules!\s*\w+\s*)"
    r"|\b(?P<keyword>mod|fn)\s+(?P<name>\w+)"
    r"|(?P<punctuation>[{};])"
)
NOT = re.compile(r"\bnot\((?:[^()]|\([^()]*\))*\)")
TEST_FUNCTION = re.compile(
    r"#\[\s*(?:\w+\s*::\s*)*(?:test|engine_test|proptest|rstest)\s*[\](]"
)
PATH = re.compile(r'#\[\s*path\s*=\s*"([^"]*)"')
BRACKETS = {
    "[": re.compile(r"[\[\]]"),
    "{": re.compile(r"[{}]"),
    "(": re.compile(r"[()]"),
}


@dataclass
class Problem:
    """A place that does not deny the lint, with the line that `--fix` puts there."""

    path: Path
    # The number of lines before the new one.
    line: int
    message: str
    new_line: str | None = None
    # Whether a guarded `mod name;` of another file solves it.
    is_inherited: bool = True


@dataclass
class Scope:
    """A block between two braces, or the file."""

    is_guarded: bool
    module: str | None = None
    # Reported unless an attribute inside of the module denies the lint.
    problem: Problem | None = None


@dataclass
class SourceFile:
    """What the checks need to know about a file."""

    problems: list[Problem] = field(default_factory=list)
    is_guarded: bool = False
    # Set for a file with `#![cfg(test)]` that is not guarded.
    file_problem: Problem | None = None
    declarations: list["Declaration"] = field(default_factory=list)


@dataclass
class Declaration:
    """A `mod name;`, whose code is in another file."""

    # The names of the inline modules around it.
    outer_modules: list[str]
    name: str
    path_attribute: str | None
    is_guarded: bool
    # Reported unless an attribute at the top of the file denies the lint.
    problem: Problem | None


def level_of(attribute: str, levels: str, lint: str = LINT) -> bool:
    """True if `attribute` sets `lint` to one of `levels`, as in `deny|forbid`."""
    return bool(re.search(rf"\b(?:{levels})\([^()]*{lint}\b", attribute))


def is_test_cfg(attribute: str) -> bool:
    """True if `attribute` is a `cfg` that names `test` outside of a `not(..)`."""
    return bool(
        re.match(r"#!?\[\s*cfg\(", attribute)
        and re.search(r"\btest\b", NOT.sub("", attribute))
    )


def end_of_group(code: str, start: int) -> int:
    """Returns the index after the bracket that closes the one at `start`."""
    opening, depth = code[start], 0
    for bracket in BRACKETS[opening].finditer(code, start):
        depth += 1 if bracket.group() == opening else -1
        if depth == 0:
            return bracket.end()
    return len(code)


def scan(path: Path, text: str) -> SourceFile:
    """Finds the tests of one file that do not deny the lint, and the files that it declares."""
    code = NOT_CODE.sub(
        lambda match: "\n".join(" " * len(line) for line in match.group().split("\n")),
        text,
    )
    file = SourceFile()
    scopes = [Scope(is_guarded=False)]
    # The attributes before the next item, by their end, and the item whose block comes next.
    attributes: dict[int, str] = {}
    item: Scope | None = None
    position = 0

    def problem_at(end: int, kind: str) -> Problem:
        """Returns the problem of the item whose test attribute ends at `end`."""
        line = code.count("\n", 0, end) + 1
        start = code.rfind("\n", 0, code.rfind("#", 0, end)) + 1
        indentation = re.match(r"\s*", code[start:end]).group()
        name = "module" if kind == "mod" else "function"
        message = f"add #[deny({LINT})] to this test {name}"
        return Problem(path, line, message, f"{indentation}#[deny({LINT})]\n")

    while token := TOKEN.search(code, position):
        position = token.end()
        if token["attribute"]:
            position = end_of_group(code, token.end() - 1)
            attribute = code[token.start() : position]
            if level_of(attribute, "allow") or (
                scopes[-1].is_guarded and level_of(attribute, "allow", GROUPS)
            ):
                line = code.count("\n", 0, position) + 1
                message = f"use #[expect({LINT}, reason = ..)] here, not allow"
                file.problems.append(Problem(path, line, message, is_inherited=False))
            if not token["inner"]:
                attributes[position] = attribute
            elif level_of(attribute, "deny|forbid"):
                scopes[-1].is_guarded = True
                scopes[-1].problem = None
                file.is_guarded |= len(scopes) == 1
            elif len(scopes) == 1 and is_test_cfg(attribute):
                line = code.count("\n", 0, position) + 1
                message = f"add #![deny({LINT})] to this test file"
                new_line = f"#![deny({LINT})]\n"
                file.file_problem = Problem(path, line, message, new_line)
        elif token["macro"]:
            # The lint level of an expansion is that of the place that calls the macro.
            position = end_of_group(code, position)
            attributes = {}
        elif keyword := token["keyword"]:
            is_module = keyword == "mod"
            is_guarded = scopes[-1].is_guarded or any(
                level_of(text, "deny|forbid") for text in attributes.values()
            )
            is_test = is_test_cfg if is_module else TEST_FUNCTION.match
            test_ends = [end for end, text in attributes.items() if is_test(text)]
            item = Scope(is_guarded, token["name"] if is_module else None)
            if test_ends and not is_guarded:
                item.problem = problem_at(test_ends[0], keyword)
                # One report covers what is inside.
                item.is_guarded = True
        elif token["punctuation"] == "{":
            scopes.append(item or Scope(scopes[-1].is_guarded))
            item, attributes = None, {}
        else:
            ended = item
            if token["punctuation"] == "}" and len(scopes) > 1:
                ended = scopes.pop()
            elif item and item.module:
                starts = [text[:end].rfind("#[") for end in attributes]
                paths = [PATH.match(text, start) for start in starts]
                file.declarations.append(
                    Declaration(
                        [scope.module for scope in scopes if scope.module],
                        item.module,
                        next((match[1] for match in paths if match), None),
                        item.is_guarded and not item.problem,
                        item.problem,
                    )
                )
                item.problem = None
            if ended and ended.problem:
                file.problems.append(ended.problem)
            item, attributes = None, {}
    return file


def is_integration_test(path: Path, manifests: set[Path]) -> bool:
    """True if Cargo builds `path` as a test of its own: `tests/<name>.rs` or
    `tests/<name>/main.rs`, where `tests` is next to a Cargo.toml."""
    directories = [path.parent]
    if path.name == "main.rs":
        directories.append(path.parent.parent)
    return any(
        directory.name == "tests" and directory.parent / "Cargo.toml" in manifests
        for directory in directories
    )


def declared_files(path: Path, is_root: bool, declaration: Declaration) -> list[Path]:
    """Returns the places where the file of a `mod name;` in `path` can be."""
    directory = path.parent if is_root else path.parent / path.stem
    directory = directory.joinpath(*declaration.outer_modules)
    if declaration.path_attribute:
        base = directory if declaration.outer_modules else path.parent
        parts: list[str] = []
        for part in (base / declaration.path_attribute).parts:
            parts = parts[:-1] if part == ".." else [*parts, part]
        return [Path(*parts)]
    name = declaration.name
    return [directory / f"{name}.rs", directory / name / "mod.rs"]


def check_sources(sources: dict[Path, str], manifests: set[Path]) -> list[Problem]:
    """Returns the problems of the Rust files `sources`, in a repository with `manifests`."""
    files = {path: scan(path, text) for path, text in sources.items()}
    guarded = [path for path, file in files.items() if file.is_guarded]
    children: dict[Path, list[Path]] = {}
    for path, file in files.items():
        is_root = (
            path.name in ("lib.rs", "main.rs", "mod.rs")
            or path.parent.name in ("bin", "benches", "examples")
            or is_integration_test(path, manifests)
        )
        for declaration in file.declarations:
            declared = [
                child
                for child in declared_files(path, is_root, declaration)
                if child in files
            ]
            children.setdefault(path, []).extend(declared)
            if declaration.is_guarded:
                guarded += declared
            elif declaration.problem and not any(
                files[child].is_guarded for child in declared
            ):
                file.problems.append(declaration.problem)
                # One report covers the declared file too.
                guarded += declared
    covered: set[Path] = set()

    def cover(paths: list[Path]) -> None:
        """Marks `paths` and the files below them as guarded."""
        while paths:
            path = paths.pop()
            if path not in covered:
                covered.add(path)
                paths += children.get(path, [])

    cover(guarded)
    problems = []
    for path, file in files.items():
        file_problem = file.file_problem
        if is_integration_test(path, manifests) and not file.is_guarded:
            lines = sources[path].splitlines()
            docs = next(
                (i for i, line in enumerate(lines) if not line.startswith("//!")),
                len(lines),
            )
            message = f"add #![deny({LINT})] to this integration test"
            file_problem = Problem(path, docs, message, f"#![deny({LINT})]\n", False)
        if file_problem and not (file_problem.is_inherited and path in covered):
            problems.append(file_problem)
            # One report covers the files below too.
            cover([path])
    for path, file in files.items():
        problems += [
            problem
            for problem in sorted(file.problems, key=lambda problem: problem.line)
            if not (problem.is_inherited and path in covered)
        ]
    return problems


def repair(text: str, problems: list[Problem]) -> str:
    """Returns the file `text` with the lines that solve its `problems`."""
    lines = text.splitlines(keepends=True)
    for problem in sorted(problems, key=lambda problem: -problem.line):
        if problem.new_line:
            lines.insert(problem.line, problem.new_line)
    return "".join(lines)


def tracked_files(pattern: str) -> list[Path]:
    """Returns the files of the repository that match the pathspec `pattern`."""
    listing = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard", pattern],
        capture_output=True,
        text=True,
        check=True,
    )
    return [Path(line) for line in listing.stdout.splitlines() if Path(line).is_file()]


def check_manifests() -> list[str]:
    """Returns the crates that do not take the lints of the workspace."""
    members = tomllib.loads(Path("Cargo.toml").read_text())["workspace"]["members"]
    problems = []
    for member in members:
        manifest = Path(member) / "Cargo.toml"
        if not tomllib.loads(manifest.read_text()).get("lints", {}).get("workspace"):
            problems.append(f"{manifest}: add [lints] workspace = true")
    return problems


def check_ban_lists() -> list[str]:
    """Returns the clippy.toml files whose banned methods differ from those of the root."""

    def banned(path: Path) -> list[dict[str, str]]:
        return tomllib.loads(path.read_text()).get("disallowed-methods", [])

    root = Path("clippy.toml")
    return [
        f"{path}: copy disallowed-methods from {root}"
        for path in tracked_files("*clippy.toml")
        if banned(path) != banned(root)
    ]


def main() -> int:
    fix = "--fix" in sys.argv[1:]
    sources = {path: path.read_text() for path in tracked_files("*.rs")}
    problems = check_sources(sources, set(tracked_files("*Cargo.toml")))
    if fix:
        for path in {problem.path for problem in problems}:
            own = [problem for problem in problems if problem.path == path]
            path.write_text(repair(sources[path], own))
    messages = [f"{p.path}:{max(p.line, 1)}: {p.message}" for p in problems]
    messages += check_manifests() + check_ban_lists()
    print("\n".join(messages))
    if messages and not fix:
        print("\nRun scripts/check-test-lints.py --fix to add the attributes.")
    return 1 if messages else 0


if __name__ == "__main__":
    sys.exit(main())
