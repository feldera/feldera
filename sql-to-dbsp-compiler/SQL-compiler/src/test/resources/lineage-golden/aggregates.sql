-- Lineage golden program: aggregates and DISTINCT.
-- DataLineageGoldenTests compares the lineage with aggregates.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, m MAP<VARCHAR, INT>);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);

-- GROUP BY with SUM, COUNT(*) and COUNT of a column.
CREATE VIEW g_basic AS SELECT c, SUM(a) AS s, COUNT(*) AS n, COUNT(b) AS nb FROM t GROUP BY c;
-- No GROUP BY: one row for any input (rule R1), so no row sources.
CREATE VIEW g_global AS SELECT COUNT(*) AS n FROM t;
-- No GROUP BY with a filter: the filter goes to the value (rule R1).
CREATE VIEW g_global_where AS SELECT COUNT(*) AS n FROM t WHERE b > 0;
-- GROUP BY () is the same as no GROUP BY.
CREATE VIEW g_empty_keys AS SELECT COUNT(*) AS n FROM t WHERE b > 0 GROUP BY ();
-- GROUP BY with a WHERE filter.
CREATE VIEW cnt_where_group AS SELECT c, COUNT(*) AS n FROM t WHERE b > 0 GROUP BY c;
-- HAVING is a filter on an aggregate.
CREATE VIEW g_having AS SELECT c, SUM(a) AS s FROM t GROUP BY c HAVING MAX(b) > 3;
-- COUNT(DISTINCT) with a GROUP BY: the inner key only decides the value (rule R3).
CREATE VIEW g_distinct AS SELECT c, COUNT(DISTINCT a) AS d, SUM(b) AS s FROM t GROUP BY c;
-- Two COUNT(DISTINCT) with no GROUP BY.
CREATE VIEW g_distinct2 AS SELECT COUNT(DISTINCT a) AS d, COUNT(DISTINCT b) AS e FROM t;
-- COUNT(DISTINCT) with a FILTER.
CREATE VIEW agg_distinct_filter AS SELECT c, COUNT(DISTINCT a) FILTER (WHERE b > 0) AS n FROM t GROUP BY c;
-- COUNT(DISTINCT) with no GROUP BY and a filter.
CREATE VIEW g_count_distinct_star AS SELECT COUNT(DISTINCT c) AS n FROM t WHERE a > 0;
-- GROUPING SETS, ROLLUP and CUBE.
CREATE VIEW g_sets AS SELECT a, b, SUM(z) AS s, GROUPING(a) AS g FROM t JOIN u ON t.a = u.x GROUP BY GROUPING SETS ((a), (b), ());
CREATE VIEW g_rollup AS SELECT a, b, COUNT(*) AS n FROM t GROUP BY ROLLUP(a, b);
CREATE VIEW g_cube AS SELECT a, b, COUNT(*) AS n FROM t GROUP BY CUBE(a, b);
-- SELECT DISTINCT, and a DISTINCT under a projection that drops a key.
CREATE VIEW g_select_distinct AS SELECT DISTINCT a, b FROM t;
CREATE VIEW dedup AS SELECT a FROM (SELECT DISTINCT a, b FROM t);
-- ARG_MIN, and ARRAY_AGG with ORDER BY.
CREATE VIEW g_arg_min AS SELECT c, ARG_MIN(a, b) AS am FROM t GROUP BY c;
CREATE VIEW g_array_agg AS SELECT c, ARRAY_AGG(a ORDER BY b) AS aa FROM t GROUP BY c;
-- FILTER clauses: the filter column is I:C on the value.
CREATE VIEW g_filter AS SELECT c, SUM(a) FILTER (WHERE b > 0) AS s, COUNT(*) FILTER (WHERE ts > TIMESTAMP '2020-01-01 00:00:00') AS n FROM t GROUP BY c;
-- CASE and IF inside an aggregate.
CREATE VIEW g_sum_case AS SELECT c, SUM(CASE WHEN b > 0 THEN a ELSE 0 END) AS s FROM t GROUP BY c;
CREATE VIEW agg_case_cond AS SELECT c, MAX(CASE WHEN b > 0 THEN a END) AS mx FROM t GROUP BY c;
CREATE VIEW sum_if AS SELECT c, SUM(IF(b > 0, a, 0)) AS s FROM t GROUP BY c;
-- GROUP BY an expression, and GROUP BY a constant.
CREATE VIEW g_expr_key AS SELECT a + b AS k, COUNT(*) AS n FROM t GROUP BY a + b;
CREATE VIEW g_const_key AS SELECT 1 AS k, SUM(a) AS s FROM t GROUP BY 1;
-- AVG and STDDEV expand to SUM and COUNT.
CREATE VIEW g_avg AS SELECT c, AVG(a) AS av, STDDEV(a) AS sd FROM t GROUP BY c;
-- Boolean aggregates.
CREATE VIEW g_any AS SELECT c, BOOL_OR(a > 0) AS bo, EVERY(b > 0) AS ev FROM t GROUP BY c;
-- Nested aggregates. The plan has a projection between the aggregates; rule R3 looks through it.
-- The inner key c goes to the outer calls that it can change (AVG, COUNT). When all outer calls are
-- rollups (SUM over SUM, MIN over MIN), c stays a row source. With no GROUP BY, rule R1 applies.
CREATE VIEW nested_agg AS SELECT MAX(s) AS ms FROM (SELECT c, SUM(a) AS s FROM t GROUP BY c);
CREATE VIEW nested_sum_sum AS SELECT b, SUM(s) AS ss FROM (SELECT b, c, SUM(a) AS s FROM t GROUP BY b, c) GROUP BY b;
CREATE VIEW nested_min_min AS SELECT b, MIN(s) AS ms FROM (SELECT b, c, MIN(a) AS s FROM t GROUP BY b, c) GROUP BY b;
CREATE VIEW nested_avg_sum AS SELECT b, AVG(s) AS av FROM (SELECT b, c, SUM(a) AS s FROM t GROUP BY b, c) GROUP BY b;
CREATE VIEW nested_count AS SELECT b, COUNT(*) AS n FROM (SELECT b, c, SUM(a) AS s FROM t GROUP BY b, c) GROUP BY b;
-- Aggregates over lambda expressions, and a lambda as a GROUP BY key.
CREATE VIEW agg_lambda AS SELECT c, SUM(CARDINALITY(ARRAY_FILTER(arr, e -> e > b))) AS s FROM t GROUP BY c;
CREATE VIEW grp_lambda AS SELECT TRANSFORM(arr, e -> e + b) AS k, COUNT(*) AS n FROM t GROUP BY TRANSFORM(arr, e -> e + b);
