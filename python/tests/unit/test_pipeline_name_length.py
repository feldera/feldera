"""Every pipeline name a test builds must fit the platform's limit, and no
other test can use the same name.

A name that overflows fails at pipeline creation, in whichever CI suite stamps
the longest tag, long after the test that chose the name was written. Catch it
here instead, by measuring the names statically against the longest tag any
suite prepends.
"""

import ast
from collections import defaultdict
from pathlib import Path

import pytest

from feldera.testutils import (
    PIPELINE_NAME_MAX_LEN,
    unique_pipeline_name,
    variant_pipeline_name,
)

# The longest prefix `unique_pipeline_name` prepends: `run_`, five characters of
# the commit SHA, the one-character `python-multihost` suite tag, and the separator.
LONGEST_TAG_LEN = len("run_abcde") + len("m") + len("_")

TESTS_DIR = Path(__file__).resolve().parents[1]


def _variants(function: ast.FunctionDef) -> list[str]:
    """The literal variants `function` names itself's pipelines after."""
    variants = []
    for node in ast.walk(function):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "variant_pipeline_name"
            and len(node.args) == 2
            and isinstance(node.args[1], ast.Constant)
            and isinstance(node.args[1].value, str)
        ):
            variants.append(node.args[1].value)
    return variants


def _suffixes(function: ast.FunctionDef) -> list[str]:
    """The literal suffixes `function` passes to
    `SharedTestPipeline.new_pipeline_with_suffix`."""
    suffixes = []
    for node in ast.walk(function):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "new_pipeline_with_suffix"
            and len(node.args) == 1
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            suffixes.append(node.args[0].value)
    return suffixes


def _shared_pipeline_tests(tree: ast.Module) -> list[ast.FunctionDef]:
    """The test methods of the `SharedTestPipeline` subclasses in `tree`."""
    return [
        node
        for cls in ast.walk(tree)
        if isinstance(cls, ast.ClassDef)
        and any(
            isinstance(base, ast.Name) and base.id == "SharedTestPipeline"
            for base in cls.bases
        )
        for node in cls.body
        if isinstance(node, ast.FunctionDef) and node.name.startswith("test_")
    ]


def _pipeline_names() -> list[tuple[str, str]]:
    """Every (source file, pipeline name) pair a test names statically, each
    name once per test.

    The name a test runs under is `unique_pipeline_name(<test name>)`, so it is
    the test's own name behind the tag, plus a variant where the test creates
    more than one pipeline. A `SharedTestPipeline` test runs under its own name
    too, and names its extra pipelines `<test name>_<suffix>`.
    """
    names = []
    for path in sorted(TESTS_DIR.rglob("*.py")):
        tree = ast.parse(path.read_text(), filename=str(path))
        shared_tests = _shared_pipeline_tests(tree)
        for node in ast.walk(tree):
            if not isinstance(node, ast.FunctionDef):
                continue
            if not node.name.startswith("test_"):
                continue
            test_names = {f"{node.name}_{suffix}" for suffix in _suffixes(node)}
            takes_name = "pipeline_name" in (arg.arg for arg in node.args.args)
            if takes_name or node in shared_tests:
                test_names.add(node.name)
                test_names.update(f"{node.name}_{v}" for v in _variants(node))
            names.extend((str(path), name) for name in sorted(test_names))
    return names


def test_test_pipeline_names_fit_the_limit():
    budget = PIPELINE_NAME_MAX_LEN - LONGEST_TAG_LEN
    too_long = [
        f"{path}: '{name}' is {len(name)} chars, {len(name) - budget} over"
        for path, name in _pipeline_names()
        if len(name) > budget
    ]
    assert not too_long, (
        f"these test names leave no room for the {LONGEST_TAG_LEN}-char CI tag within "
        f"the {PIPELINE_NAME_MAX_LEN}-char pipeline name limit:\n" + "\n".join(too_long)
    )


def test_test_pipeline_names_are_unique():
    """xdist can run two tests that use the same pipeline name at the same
    time, and then each test creates, stops or deletes the pipeline of the other."""
    paths_by_name = defaultdict(list)
    for path, name in _pipeline_names():
        paths_by_name[name].append(path)
    duplicates = [
        f"'{name}': {', '.join(paths)}"
        for name, paths in paths_by_name.items()
        if len(paths) > 1
    ]
    assert not duplicates, (
        "more than one test uses each of these pipeline names; rename the tests:\n"
        + "\n".join(duplicates)
    )


def test_unique_pipeline_name_starts_with_a_letter(monkeypatch):
    """Tests name SQL relations and Avro records after the pipeline, and an
    Avro name cannot start with a digit, as a commit SHA can."""
    monkeypatch.setenv("GITHUB_SHA", "457ed6cafabb4e3d844538c0ffc8efe1552b63f6")
    assert unique_pipeline_name("test")[0].isalpha()


def test_variant_pipeline_name_appends_the_variant():
    assert variant_pipeline_name("abcde_test_delta", "auto") == "abcde_test_delta_auto"


def test_variant_pipeline_name_rejects_an_overlong_name():
    base = "a" * (PIPELINE_NAME_MAX_LEN - len("_auto"))
    # One character of headroom is all the limit leaves, and the variant fills it.
    assert variant_pipeline_name(base, "auto") == f"{base}_auto"
    with pytest.raises(AssertionError, match="exceeding"):
        variant_pipeline_name(f"{base}a", "auto")
