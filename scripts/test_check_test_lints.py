#!/usr/bin/env python3
"""Tests check-test-lints.py on small Rust sources, good and bad."""

import importlib.util
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("check-test-lints.py")
spec = importlib.util.spec_from_file_location("check_test_lints", SCRIPT)
lints = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lints)

DENY = "#[deny(clippy::disallowed_methods)]"
DENY_FILE = "#![deny(clippy::disallowed_methods)]"
SLEEP = "fn sleeps() { sleep(SECOND); }"
MANIFESTS = {Path("crates/a/Cargo.toml")}

# name -> files
GOOD = {
    "module": {"src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests {{ #[test] {SLEEP} }}"},
    "attributes in the other order": {
        "src/a.rs": f"{DENY}\n#[cfg(test)]\nmod tests {{ #[test] {SLEEP} }}"
    },
    "inner attribute": {
        "src/a.rs": f"#[cfg(test)]\nmod tests {{\n{DENY_FILE}\n#[test] {SLEEP} }}"
    },
    "forbid": {
        "src/a.rs": "#[cfg(test)]\n#[forbid(clippy::disallowed_methods)]\n"
        f"mod tests {{ #[test] {SLEEP} }}"
    },
    "function": {"src/a.rs": f"#[cfg(test)]\n#[test]\n{DENY}\n{SLEEP}"},
    "not a test": {
        "src/a.rs": f'#[cfg(not(test))]\n{SLEEP}\n#[cfg(feature = "test")]\n{SLEEP}'
    },
    "nested module": {
        "src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests {{ mod deep {{ #[test] {SLEEP} }} }}"
    },
    "module in a file": {
        "src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests;",
        "src/a/tests.rs": f"mod deep;\n#[test] {SLEEP}",
        "src/a/tests/deep.rs": f"#[test] {SLEEP}",
    },
    "module at a path": {
        "src/lib.rs": f'#[cfg(test)]\n{DENY}\n#[path = "other/b_tests.rs"]\nmod tests;',
        "src/other/b_tests.rs": f"#![cfg(test)]\n#[test] {SLEEP}",
    },
    "test file": {"src/a/tests.rs": f"#![cfg(test)]\n{DENY_FILE}\n#[test] {SLEEP}"},
    "module in a file that denies the lint": {
        "src/a.rs": "#[cfg(test)]\nmod tests;",
        "src/a/tests.rs": f"{DENY_FILE}\n#[test] {SLEEP}",
    },
    "allow of a group in product code": {
        "src/a.rs": f"#[allow(clippy::all)]\nmod generated {{ {SLEEP} }}"
    },
    "integration tests": {
        "tests/a.rs": f"{DENY_FILE}\nmod common;\n#[test] {SLEEP}",
        "tests/common/mod.rs": f"mod deep {{ #[test] {SLEEP} }}",
        "tests/b/main.rs": f"{DENY_FILE}\n#[test] {SLEEP}",
        "tests/main.rs": f"{DENY_FILE}\n#[test] {SLEEP}",
    },
    "source in a string": {
        "src/a.rs": 'const A: &str = r#"\n#[cfg(test)]\nmod tests {}\n"#;\n'
        "const B: &str = \"\n#[test]\nfn a() {}\n\";\nfn c<'a>(d: &'a str) -> char { '\"' }"
    },
    "source in a comment": {
        "src/a.rs": "/*\n#[cfg(test)]\nmod tests {}\n*/\n// #[test] fn a() {}"
    },
    "macro": {
        "src/a.rs": "macro_rules! t { ($n:ident) => { #[test] fn case() { $n() } }; }"
    },
    "exempt line": {
        "src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests {{\n"
        '#[expect(clippy::disallowed_methods, reason = "the wall clock")]\n'
        f"#[test] {SLEEP} }}"
    },
}

# name -> (files, the file, line and kind of each problem)
BAD = {
    "module": (
        {"src/a.rs": f"#[cfg(test)]\nmod tests {{ #[test] {SLEEP} }}"},
        [("src/a.rs", 1, "test module")],
    ),
    "module with a feature": (
        {
            "src/a.rs": '\n#[cfg(any(\n  test,\n  feature = "t"\n))]\npub(crate) mod t {}'
        },
        [("src/a.rs", 5, "test module")],
    ),
    "function": (
        {
            "src/a.rs": f"#[cfg(test)]\n#[test]\n{SLEEP}\n#[tokio::test(x = 1)]\nasync {SLEEP}"
        },
        [("src/a.rs", 2, "test function"), ("src/a.rs", 4, "test function")],
    ),
    "engine test": (
        {"src/a.rs": f"#[engine_test(serial)]\npub {SLEEP}"},
        [("src/a.rs", 1, "test function")],
    ),
    "module without a cfg": (
        {"src/a.rs": f"mod tests {{\n    #[test]\n    {SLEEP}\n}}"},
        [("src/a.rs", 2, "test function")],
    ),
    "function in a proptest": (
        {"src/a.rs": f"proptest! {{\n#[test]\n{SLEEP}\n}}"},
        [("src/a.rs", 2, "test function")],
    ),
    "function after a guarded module": (
        {"src/a.rs": f"#[cfg(test)]\n{DENY}\nmod t {{ {SLEEP} }}\n#[test]\n{SLEEP}"},
        [("src/a.rs", 4, "test function")],
    ),
    "test file": (
        {
            "src/a.rs": "mod tests;",
            "src/a/tests.rs": f"#![cfg(test)]\nmod deep;\n#[test] {SLEEP}",
            "src/a/tests/deep.rs": f"#[test] {SLEEP}",
        },
        [("src/a/tests.rs", 1, "test file")],
    ),
    "module in a file": (
        {"src/a.rs": "mod tests;", "src/a/tests.rs": f"#[test]\n{SLEEP}"},
        [("src/a/tests.rs", 1, "test function")],
    ),
    "integration tests": (
        {
            "tests/a.rs": f"//! Doc.\n#[test] {SLEEP}",
            "tests/main.rs": f"#[test] {SLEEP}",
            "tests/b/main.rs": f"#[test] {SLEEP}",
        },
        [
            ("tests/a.rs", 1, "integration test"),
            ("tests/main.rs", 0, "integration test"),
            ("tests/b/main.rs", 0, "integration test"),
        ],
    ),
    "module in a file with a cfg": (
        {
            "src/a.rs": "#[cfg(test)]\nmod tests;",
            "src/a/tests.rs": f"#[test] {SLEEP}",
        },
        [("src/a.rs", 1, "test module")],
    ),
    "allow of a group": (
        {
            "src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests {{\n"
            f"#[allow(clippy::all)]\n#[test] {SLEEP}\n"
            f"#[allow(dead_code, clippy::style)]\n#[test] {SLEEP} }}"
        },
        [("src/a.rs", 4, "not allow"), ("src/a.rs", 6, "not allow")],
    ),
    "allow": (
        {
            "src/a.rs": f"#[cfg(test)]\n{DENY}\nmod tests {{\n"
            f"#[allow(clippy::disallowed_methods)]\n#[test] {SLEEP} }}"
        },
        [("src/a.rs", 4, "not allow")],
    ),
}


def check(files: dict[str, str]) -> list:
    """Returns the problems of `files`, whose paths are relative to the crate `crates/a`."""
    sources = {Path("crates/a") / path: text for path, text in files.items()}
    return lints.check_sources(sources, MANIFESTS)


class CheckTestLints(unittest.TestCase):
    def test_good_sources_have_no_problem(self):
        for name, files in GOOD.items():
            with self.subTest(name):
                self.assertEqual(check(files), [])

    def test_bad_sources_are_reported_where_they_are_wrong(self):
        for name, (files, expected) in BAD.items():
            with self.subTest(name):
                problems = check(files)
                found = [
                    (str(p.path.relative_to("crates/a")), p.line) for p in problems
                ]
                self.assertEqual(found, [(path, line) for path, line, _ in expected])
                for problem, (_, _, kind) in zip(problems, expected):
                    self.assertIn(kind, problem.message)

    def test_the_repair_leaves_no_problem(self):
        for name, (files, _) in BAD.items():
            if name.startswith("allow"):
                continue
            with self.subTest(name):
                repaired = dict(files)
                for path in files:
                    own = [
                        problem
                        for problem in check(files)
                        if problem.path == Path("crates/a") / path
                    ]
                    repaired[path] = lints.repair(files[path], own)
                self.assertEqual(check(repaired), [])


if __name__ == "__main__":
    unittest.main()
