#!/usr/bin/env python3
"""Lower the same typed S1 program with Java and Rust and resume both S2 checkpoints."""

import argparse
import json
from pathlib import Path
import subprocess

from benchmark_bound_gen2 import compare, compare_circuit, direct
from compile_bound_gen2 import CompilationProfile, add_profile_options, compile_program
from run_determinism import file_digest
from validate_table_lowering import compare_checkpoints
from validate_bound_programs import (
    SAFE_LITERAL_CAST_CASES, SAFE_COLUMN_CAST_CASES, TEMPORAL_COLUMN_CAST_CASES, COLUMN_CAST_CASES, BLACKBOX_CASES, INTEGER_PROJECTION_CASES, FLOAT_PREDICATE_CASES, MAKE_DATE_CASES, CLOCK_CONSTRUCTOR_CASES, ARRAYS_OVERLAP_CASES, DECIMAL_PROJECTION_CASES, INTEGER_MOD_CASES,
    INTERVAL_VALUE_CASES, SPLIT_CASES, STRING_CAST_CASES, SUBQUERY_CASES,
    CASES as BINDING_CASES, COMPILER_SETTING_CASES, COLUMN_VALUE_CASES, CONNECTOR_CASES, WARNING_SETTING_CASES, GROUPING_CASES, INTEGER_COMPARISONS, LITERAL_ARRAY_CASES, NULL_AND_COMPARISON_CASES, NUMERIC_COLUMN_CASES,
    PATTERN_CASES, REGEX_CASES, VALUES_CASES, DERIVED_VALUES_CASES, VALUES_SET_CASES, WILDCARD_CASES,
    APPROXIMATE_LITERAL_CASES, EXTRACT_CASES, TEMPORAL_TRUNCATION_CASES, INTERVAL_ARITHMETIC_CASES, ROUNDING_CASES, STRING_FUNCTION_CASES, STRING_SLICE_CASES, TABLE_PROPERTY_CASES, TEMPORAL_TEXT_CASES, TIMESTAMP_DIFF_CASES, TRIGONOMETRIC_CASES,
)

CASES = {
    **{name: BINDING_CASES[name] for name in (
        "filtered_join_payload", "filtered_left_join", "filtered_right_join", "filtered_cross_join",
        "left_join_required_value", "full_join_filtered_right", "right_join_unmatched",
        "empty_outer_join", "outer_join_boolean_field", "outer_join_boolean_test",
        "null_safe_required_key", "null_safe_nullable_keys", "composite_outer_join", "composite_left_join",
        "left_join_preserved_condition", "full_join_pair_condition", "join_key_in_pair_condition",
        "join_arithmetic_conditions", "join_required_arithmetic_bound", "right_join_on_input",
        "outer_join_integer_range", "join_pushed_point", "join_text_choices",
        "join_on_and_where", "join_on_and_unmatched",
        "comma_join", "cross_join", "true_join", "binary_inner_join", "floating_join",
        "binary_left_join", "binary_right_join", "binary_full_join", "right_self_join", "outer_record",
    )},
    "collection_key_join": "CREATE TABLE a(k MAP<INT, VARCHAR>, v INT); "
                           "CREATE TABLE b(k MAP<INT, VARCHAR>, v INT); "
                           "CREATE VIEW v AS SELECT b.v AS r, a.k FROM a JOIN b ON b.k = a.k;",
    "outer_join_null_values": "CREATE TABLE a(k REAL NOT NULL); "
                              "CREATE TABLE b(k REAL, v INT ARRAY, p VARIANT); "
                              "CREATE VIEW v AS SELECT b.v, a.k, b.p FROM b RIGHT JOIN a ON a.k=b.k;",
    "full_join_null_keys": "CREATE TABLE a(k INT, v VARIANT NOT NULL); "
                           "CREATE TABLE b(k INT, v VARCHAR); "
                           "CREATE VIEW v AS SELECT a.v, b.k, b.v AS w FROM a FULL JOIN b ON b.k = a.k;",
    "full_join_true": "CREATE TABLE a(x INT); CREATE TABLE b(y INT); "
                      "CREATE VIEW v AS SELECT * FROM a FULL JOIN b ON TRUE;",
    "full_join_record": "CREATE TABLE a(k INT NOT NULL, r ROW(i INT NOT NULL)); "
                        "CREATE TABLE b(k INT NOT NULL, r ROW(i INT NOT NULL) NOT NULL); "
                        "CREATE VIEW v AS SELECT * FROM a FULL JOIN b ON a.k = b.k;",
    "projected_self_join": "CREATE TABLE t(k BIGINT NOT NULL, v VARCHAR); CREATE VIEW v AS "
                           "SELECT l.v AS a, r.v AS b FROM t l JOIN t r ON r.k = l.k;",
    **SPLIT_CASES,
    **STRING_CAST_CASES,
    **NULL_AND_COMPARISON_CASES,
    **{name: BINDING_CASES[name] for name in ("count", "count_star", "filtered_count_star")},
    "count_duplicate_names": "CREATE TABLE t(a INT, b INT NOT NULL);"
                             " CREATE VIEW v AS SELECT COUNT(a) AS x, COUNT(a) AS y FROM t;"
                             " CREATE VIEW w AS SELECT b, COUNT(a), COUNT(a) FROM t WHERE FALSE GROUP BY b;",
    "count_trimmed_arguments": "CREATE TABLE t(a INT, b INT NOT NULL, c INT NOT NULL);"
                               " CREATE VIEW v AS SELECT COUNT(b) FILTER (WHERE (a > 1)),"
                               " COUNT(c) FILTER (WHERE (a > 1)) FROM t;",
    "count_constant_filters": "CREATE TABLE t(a INT NOT NULL); CREATE VIEW v AS SELECT"
                              " COUNT(a) FILTER (WHERE a IS NULL), COUNT(a) FILTER (WHERE TRUE) FROM t;",
    "aggregate_comparison_filter": "CREATE TABLE t(a INT, b INT NOT NULL);"
                                   " CREATE VIEW v AS SELECT COUNT(*) FILTER (WHERE b > 1),"
                                   " COUNT(a) FILTER (WHERE a <= b) FROM t;",
    "aggregate_boolean_filter": "CREATE TABLE t(a INT, b BOOLEAN, c BOOLEAN NOT NULL);"
                                " CREATE VIEW v AS SELECT c, COUNT(*) FILTER (WHERE b),"
                                " COUNT(a) FILTER (WHERE c) FROM t GROUP BY c;",
    "aggregate_null_filter": "CREATE TABLE t(a INT, b VARCHAR); CREATE VIEW v AS SELECT"
                             " COUNT(*) FILTER (WHERE a IS NOT NULL), COUNT(b) FILTER (WHERE a IS NULL) FROM t;",
    "sum_widths": "CREATE TABLE t(a TINYINT NOT NULL, b BIGINT, flag BOOLEAN);"
                  " CREATE VIEW v AS SELECT SUM(a), SUM(b) FILTER (WHERE flag), COUNT(b) FROM t;",
    "grouped_exact_sum": "CREATE TABLE t(a DECIMAL(6,2), b SMALLINT NOT NULL);"
                         " CREATE VIEW v AS SELECT b, SUM(a), SUM(b) FROM t GROUP BY b;",
    "sum_over_empty": "CREATE TABLE t(a INTEGER NOT NULL); CREATE VIEW v AS SELECT SUM(a) FROM t WHERE FALSE;",
    "empty_aggregate_aliases": "CREATE TABLE t(a INT); CREATE VIEW v AS SELECT SUM(a) AS p, SUM(a) AS q,"
                               " COUNT(*) AS n FROM t WHERE FALSE;",
    "empty_distinct_count": "CREATE TABLE t(a INT, b VARCHAR);"
                            " CREATE VIEW v AS SELECT COUNT(DISTINCT a) FROM t WHERE FALSE;",
    "widened_aggregate_filter": "CREATE TABLE t(a TINYINT, b DECIMAL(7,2));"
                                " CREATE VIEW v AS SELECT a, SUM(b) FILTER (WHERE a = 10) FROM t GROUP BY a;",
    "filtered_extrema": "CREATE TABLE t(a VARCHAR, b DATE NOT NULL, flag BOOLEAN);"
                        " CREATE VIEW v AS SELECT MIN(a) FILTER (WHERE flag), MAX(b) FROM t;",
    "mixed_folds": "CREATE TABLE t(a INT, b INT NOT NULL);"
                   " CREATE VIEW v AS SELECT MAX(b), COUNT(*), SUM(a), MIN(a) FROM t;",
    "group_counts": "CREATE TABLE t(a VARCHAR, b BIGINT);"
                    " CREATE VIEW v AS SELECT a, COUNT(*) AS rows_seen, COUNT(b) AS present FROM t GROUP BY a;",
    "distinct_counts": "CREATE TABLE records(a INT NOT NULL, b VARCHAR);"
                       " CREATE VIEW v AS SELECT COUNT(DISTINCT a) FROM records;"
                       " CREATE VIEW w AS SELECT COUNT(DISTINCT b) FROM records;",
    "multiple_counts": "CREATE TABLE t(a VARCHAR, b BIGINT); CREATE VIEW v AS SELECT COUNT(a),COUNT(b) FROM t;",

    **GROUPING_CASES,
    **VALUES_CASES,
    **DERIVED_VALUES_CASES,
    **WILDCARD_CASES,
    **VALUES_SET_CASES,
    **STRING_FUNCTION_CASES,
    **PATTERN_CASES,
    **REGEX_CASES,
    **STRING_SLICE_CASES,
    **ROUNDING_CASES,
    **TEMPORAL_TEXT_CASES,
    **LITERAL_ARRAY_CASES,
    **ARRAYS_OVERLAP_CASES,
    **DECIMAL_PROJECTION_CASES,
    **INTEGER_MOD_CASES,
    **FLOAT_PREDICATE_CASES,
    **MAKE_DATE_CASES,
    **CLOCK_CONSTRUCTOR_CASES,
    **BLACKBOX_CASES,
    **TIMESTAMP_DIFF_CASES,
    **EXTRACT_CASES,
    **TEMPORAL_TRUNCATION_CASES,
    **INTERVAL_ARITHMETIC_CASES,
    **INTERVAL_VALUE_CASES,
    **TABLE_PROPERTY_CASES,
    **CONNECTOR_CASES,
    **WARNING_SETTING_CASES,
    **COMPILER_SETTING_CASES,
    **SUBQUERY_CASES,
    **COLUMN_VALUE_CASES,
    **{name: BINDING_CASES[name] for name in (
        "hidden_group_key", "reordered_aggregate_outputs",
        "aggregate_alias_matches_group_key", "distinct_aggregate_with_hidden_key", "literal_group_key",
        "runtime_integer_divide", "daily_bid_statistics", "filtered_average_key", "aliased_aggregate_key",
    )},
    **COLUMN_CAST_CASES,
    **TEMPORAL_COLUMN_CAST_CASES,
    **SAFE_COLUMN_CAST_CASES,
    **SAFE_LITERAL_CAST_CASES,
    **NUMERIC_COLUMN_CASES,
    **INTEGER_PROJECTION_CASES,
    **INTEGER_COMPARISONS,
    **TRIGONOMETRIC_CASES,
    **APPROXIMATE_LITERAL_CASES,
    **{name: BINDING_CASES[name] for name in (
        "array_insert_permutation", "array_insert_elements", "array_insert_decimal", "array_insert_multiline",
        "qualified_wildcard", "overlapping_wildcards", "duplicate_constant_names",
        "empty_duplicate_names", "duplicate_set_names", "quoted_wildcard_names",
        "cast_null_scalars", "cast_null_temporal", "cast_null_aliases", "cast_null_insert",
        "postfix_null", "postfix_null_values", "postfix_null_insert", "postfix_null_slice",
        "cast_null_precision", "unknown_insert", "cast_null_numeric_widths",
        "unicode_origins", "unicode_identifiers", "unicode_record", "unicode_alias", "unicode_insert",
        "unicode_assignment", "unicode_null", "unicode_tab",
        "set_minus", "set_minus_all", "set_mixed", "set_intersect_all", "set_except_chain", "set_intersect_chain",
        "set_union", "set_union_all", "set_chain", "set_filter", "set_identity_names",
        "scalar_assignment_float", "scalar_assignment_text", "scalar_assignment_bool", "scalar_assignment_numeric",
        "scalar_assignment_narrow", "scalar_assignment_date_text", "scalar_assignment_binary_text",
        "record_temporal", "record_nominal", "record_quoted",
        "record_declaration", "record_fields", "record_nested", "record_forward", "record_inline", "record_warnings",
        "uuid_variant_columns", "uuid_literal", "uuid_insert", "variant_assignments",
        "alias_forward_use", "alias_chain", "alias_collections", "alias_warnings", "alias_quoted", "alias_only",
        "temporal_fraction", "temporal_calendar", "temporal_precision_cap", "temporal_insert",
        "type_aliases", "type_alias_collections", "type_standard_spellings", "type_unspecified_decimal",
        "decimal_projection", "decimal_strings", "decimal_widening", "decimal_bigint", "decimal_precision_cap", "decimal_assignment",
        "assignment_numeric", "assignment_warnings", "assignment_warning_order", "assignment_unsigned", "assignment_dates", "assignment_date_bounds",
        "assignment_clock_strings", "assignment_invalid_clocks", "assignment_decimal_strings", "assignment_decimal_precision",
        "collection_identity", "collection_nested", "collection_project", "collection_shared", "collection_precision",
        "constant_after_insert", "constant_fields", "constant_literal_types", "constant_folded_fields", "constant_field_names",
        "constant_field_list", "local_constant", "materialized_constant", "view_kinds", "view_chain", "constant_view_input",
        "scalar_widths", "temporal_precision", "explicit_view_columns", "named_constant",
        "inline_key", "composite_key", "interleaved_key", "insert_values", "insert_permutation",
        "insert_heterogeneous_permutation", "insert_widths", "insert_null")},
    "required_arithmetic": "CREATE TABLE t(a INT NOT NULL, b INT NOT NULL);"
                           " CREATE VIEW v AS SELECT a+b AS add1, b-a AS sub1, a*b FROM t;",
    "nullable_arithmetic": "CREATE TABLE t(a INT, b INT NOT NULL);"
                           " CREATE VIEW v AS SELECT a+b AS add1, b-a AS sub1, a*b AS mul1 FROM t;",
    "two_nullable_operands": "CREATE TABLE t(a INT, b INT); CREATE VIEW v AS SELECT a + b FROM t;",
    "abs_projection": "CREATE TABLE t(a DOUBLE NOT NULL, b DOUBLE);"
                      " CREATE VIEW v AS SELECT ABS(a) AS a1, ABS(b), b FROM t;",
    "filtered_arithmetic": "CREATE TABLE t(a INT NOT NULL, b INT);"
                           " CREATE VIEW v AS SELECT b, a+b AS n FROM t WHERE a > 2;",
    "two_constants": "CREATE VIEW a AS SELECT 5 AS first;\nCREATE VIEW b AS SELECT 7 AS second;",
    "table_and_constant": "CREATE TABLE t(x INT);\nCREATE VIEW v AS SELECT 42 AS answer;",
    "folded_tangent": "CREATE VIEW vv AS SELECT TAN(1);",
    "zero_tangent": "CREATE VIEW vv AS SELECT TAN(0);",
    "constant": "CREATE VIEW answer AS SELECT 42 AS answer_value;",
    "character_date": "CREATE TABLE records(id INT NOT NULL, day DATE, label VARCHAR(24), tag CHAR(3));\n"
                      "CREATE VIEW result AS SELECT label, day, tag FROM records WHERE id > 2;",
    "string_projection": "CREATE TABLE names(id INT, name VARCHAR, prefix CHAR);\n"
                         "CREATE VIEW labels AS SELECT prefix, name FROM names;",
    "repeated_column": "CREATE TABLE sensors(id INT NOT NULL, y BIGINT);\n"
                       "CREATE VIEW visible AS SELECT id, id AS another FROM sensors;",
    "catalog": "CREATE TABLE sensors(x INT NOT NULL, y BIGINT);",
    "identity": "CREATE TABLE sensors(x INT NOT NULL, y BIGINT);\nCREATE VIEW visible AS SELECT * FROM sensors;",
    "early_view": "CREATE TABLE input_rows(x DOUBLE, y DOUBLE, n DECIMAL(10,2));\n"
                  "CREATE VIEW a AS SELECT x,y,n FROM input_rows;",
    "shared": "CREATE TABLE events(k INT, v BIGINT);\nCREATE VIEW first_view AS SELECT * FROM events;\n"
              "CREATE VIEW second_view AS SELECT * FROM events;",
    "projection": "CREATE TABLE sensors(id INT, x INT NOT NULL, y BIGINT);\n"
                  "CREATE VIEW visible AS SELECT y AS reading, id FROM sensors;",
    "two_projections": "CREATE TABLE sensors(id INT, x INT NOT NULL, y BIGINT);\n"
                       "CREATE VIEW visible AS SELECT id, y FROM sensors;\n"
                       "CREATE VIEW xray AS SELECT id, x FROM sensors;",
    "filtered_projection": "CREATE TABLE readings (sensor INTEGER NOT NULL, temperature INTEGER NOT NULL);\n"
                           "CREATE VIEW hot AS SELECT sensor FROM readings WHERE temperature > 20;",
    "nullable_filter": "CREATE TABLE t(x INT); CREATE VIEW result AS SELECT * FROM t WHERE x > 10;",
    "nullable_bigint_filter": "CREATE TABLE t(x BIGINT); CREATE VIEW result AS SELECT * FROM t WHERE x <> 456;",
    "wide_bigint_filter": "CREATE TABLE t(x BIGINT NOT NULL); "
                          "CREATE VIEW result AS SELECT * FROM t WHERE x = 9223372036854775807;",
    "nullable_bigint_projection": "CREATE TABLE t(x BIGINT, y INT); "
                                  "CREATE VIEW result AS SELECT y, x AS constrained FROM t WHERE x = 456;",
    "repeated_integer_projection": "CREATE TABLE t(x INT NOT NULL, y INT); "
                                   "CREATE VIEW result AS SELECT y, x AS a, x AS b FROM t WHERE x = 5;",
    "column_comparison": "CREATE TABLE t(x INT NOT NULL, y INT NOT NULL);\n"
                         "CREATE VIEW result AS SELECT * FROM t WHERE x <= y;",
    "shared_filters": "CREATE TABLE t(x INT NOT NULL, y INT);\n"
                      "CREATE VIEW a AS SELECT y FROM t WHERE x > 2;\n"
                      "CREATE VIEW b AS SELECT x FROM t WHERE x <> 4;",
    "bool_projection": "CREATE TABLE flags(id INT, a BOOLEAN, b BOOLEAN NOT NULL);\n"
                       "CREATE VIEW state AS SELECT b, a FROM flags;",
    "boolean_field_filter": "CREATE TABLE flags(id INT, b BOOLEAN NOT NULL);\n"
                            "CREATE VIEW v AS SELECT id FROM flags WHERE b;",
    "nullable_boolean_field_filter": "CREATE TABLE flags(id INT, b BOOLEAN);\n"
                                     "CREATE VIEW v AS SELECT * FROM flags WHERE b;",
    "nullable_truth_test": "CREATE TABLE flags(a BOOLEAN, b BOOLEAN);\n"
                           "CREATE VIEW v AS SELECT b FROM flags WHERE a IS TRUE;",
    "required_truth_test": "CREATE TABLE flags(a BOOLEAN NOT NULL, b BOOLEAN);\n"
                           "CREATE VIEW v AS SELECT b FROM flags WHERE a IS TRUE;",
    "empty_scalar_rows": "CREATE TABLE t(i INT UNSIGNED, s CHAR(2), n DECIMAL(6,2), ts TIMESTAMP(3));\n"
                         "CREATE VIEW v AS SELECT * FROM t WHERE FALSE;",
    "empty_nested_rows": "CREATE TABLE t(a INT ARRAY, m MAP<INT, VARCHAR>, r ROW(x INTEGER, y VARCHAR));\n"
                         "CREATE VIEW v AS SELECT * FROM t WHERE FALSE;",
    "empty_renamed_output": "CREATE TABLE t(k BIGINT NOT NULL, s VARCHAR);\n"
                            "CREATE VIEW v (renamed) AS SELECT s FROM t WHERE FALSE;",
    "typed_null_row": "CREATE VIEW v AS SELECT CAST(NULL AS TINYINT) AS a, CAST(NULL AS SMALLINT) AS b,"
                      " CAST(NULL AS INTEGER) AS c, CAST(NULL AS BIGINT) AS d, CAST(NULL AS BOOLEAN) AS e;",
    "float_projection": "CREATE TABLE samples(a DOUBLE, b DOUBLE, c DECIMAL(10,2));\n"
                        "CREATE VIEW result AS SELECT c, b FROM samples;",
    "reverse_reads": "CREATE TABLE a(x INT);\nCREATE TABLE b(y BIGINT);\n"
                     "CREATE VIEW z AS SELECT * FROM b;\nCREATE VIEW c AS SELECT * FROM a;",
    "two_tables": "CREATE TABLE sensors(x INT);\nCREATE VIEW visible AS SELECT x FROM sensors;\n"
                  "CREATE TABLE events(id BIGINT);\nCREATE VIEW traffic AS SELECT id FROM events;",
}


def validate(output, compiler, comparator, classpath, engine="gen2", incremental=False, pipeline_profile=False):
    profile = CompilationProfile(engine, incremental, pipeline_profile)
    output.mkdir()
    engine_flags = ["--gen2"] if engine == "gen2" else []
    engine_flags.extend(profile.flags(rust=False))
    records = []
    for case, sql in CASES.items():
        directory = output / case
        directory.mkdir()
        source = directory / "input.sql"
        source.write_text(sql)
        bound = directory / "input.s1.json"
        with bound.open("xb") as stream:
            subprocess.run([compiler, "--engine", engine, *profile.flags(rust=True), "--emit-s1", source], stdout=stream, check=True)
        revision = "detached-lowering"
        java = ["java", "-ea", "-cp", classpath]
        golden = directory / "java"
        subprocess.run([*java, "org.dbsp.sqlCompiler.compiler.sql.tools.BoundProgramReplay",
                        bound, golden, revision, "S2"], check=True)
        actual = directory / "rust.s2.json"
        with actual.open("xb") as stream:
            subprocess.run([compiler, "--lower-s1", revision, revision, bound], stdout=stream, check=True)
        compare_checkpoints(directory, golden / "s2.json", actual, comparator)
        if case == "catalog":
            alias = directory / "alias.s2.json"
            alias.symlink_to(actual.name)
            before = file_digest(actual)
            collision = subprocess.run([*java, "org.dbsp.sqlCompiler.CompilerMain", *engine_flags,
                                        "--dump-producer-commit", revision, "--dump-runtime-abi", revision,
                                        "--read-s2", actual, "--write-s3", alias],
                                       capture_output=True)
            if (collision.returncode == 0 or file_digest(actual) != before
                    or b"The S3 output must differ from the S2 input" not in collision.stderr + collision.stdout):
                raise ValueError("Overlapping S2 input and S3 output must preserve the checkpoint")
        for label, args in (("direct", [source]), ("java-resumed", ["--read-s2", golden / "s2.json"]),
                            ("rust-resumed", ["--read-s2", actual])):
            artifacts = directory / label
            artifacts.mkdir()
            subprocess.run([*java, "org.dbsp.sqlCompiler.CompilerMain", *engine_flags,
                            "--dump-producer-commit", revision, "--dump-runtime-abi", revision,
                            "--errors", artifacts / "diagnostics.txt", "-o", profile.circuit_output(artifacts),
                            "--js", artifacts / "schema.json", "--dataflow", artifacts / "dataflow.json",
                            *args], check=True)
        expected, resumed = directory / "direct", directory / "rust-resumed"
        compare_circuit(expected, resumed, comparator, engine, profile.workspace)
        for artifact in ("schema.json", "dataflow.json"):
            if json.loads((expected / artifact).read_bytes()) != json.loads((resumed / artifact).read_bytes()):
                raise ValueError(f"{case}: {artifact} differs after Rust lowering")
        if (resumed / "diagnostics.txt").read_bytes() != (directory / "java-resumed/diagnostics.txt").read_bytes():
            raise ValueError(f"{case}: diagnostics differ after Rust lowering")
        reference = directory / "java-compiled"
        candidate = directory / "rust-lowered"
        direct(source, reference, classpath, engine, incremental, pipeline_profile)
        compile_program(source, candidate, compiler, classpath, revision, rust_lowering=True, engine=engine,
                        incremental=incremental, pipeline_profile=pipeline_profile)
        compare(reference, candidate, comparator, engine, profile.workspace)
        records.append({"case": case, "source_sha256": file_digest(source), "s1_sha256": file_digest(bound),
                        "rust_s2_sha256": file_digest(actual), "java_s2_sha256": file_digest(golden / "s2.json")})
    (output / "complete.json").write_text(json.dumps({"equal": True, "engine": engine, "incremental": incremental or pipeline_profile,
                                                      "pipeline_profile": pipeline_profile, "cases": records}, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--compiler", type=Path, required=True)
    parser.add_argument("--comparator", type=Path, required=True)
    parser.add_argument("--classpath", required=True)
    add_profile_options(parser)
    parser.add_argument("--engine", choices=("classic", "gen2"), default="gen2")
    args = parser.parse_args()
    validate(args.output, args.compiler, args.comparator, args.classpath, args.engine, args.incremental, args.pipeline_profile)
