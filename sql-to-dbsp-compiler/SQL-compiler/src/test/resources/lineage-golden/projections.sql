-- Lineage golden program: projections, expressions and filters.
-- DataLineageGoldenTests compares the lineage with projections.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, m MAP<VARCHAR, INT>);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);
CREATE TABLE n(a INT, b INT NOT NULL, c VARCHAR, d BIGINT);

-- The optimizer folds a = 5 to a literal: the column a has only the filter as source (known limit).
CREATE VIEW const_eq AS SELECT a, b FROM t WHERE a = 5 AND b IS NULL;
-- An inner equi-join: copied columns are D:I, the keys are I:J row sources.
CREATE VIEW join_eq AS SELECT t.a, u.x FROM t JOIN u ON t.a = u.x;
-- COALESCE is a transformation; NULLIF and IF have a condition operand (I:C).
CREATE VIEW coalesce_v AS SELECT COALESCE(a, b) AS r, NULLIF(a, b) AS n, IF(a > 0, b, 0) AS i FROM t;
-- The simple CASE compares a with each WHEN value: a is I:C, b is D:T.
CREATE VIEW case_simple AS SELECT CASE a WHEN 1 THEN b ELSE 0 END AS r FROM t;
-- A boolean expression is a transformation of all its operands.
CREATE VIEW and_or AS SELECT (a > 0 AND b > 0) AS r FROM t;
-- A lambda that reads only its parameter: the array is D:T.
CREATE VIEW lambda_v AS SELECT TRANSFORM(arr, e -> e + 1) AS r FROM t;
-- A lambda body that reads a column of the row.
CREATE VIEW lambda_outer AS SELECT TRANSFORM(arr, e -> e + b) AS r FROM t;
-- Array and map element access.
CREATE VIEW item_v AS SELECT arr[1] AS r, m['k'] AS s FROM t;
-- A widening CAST is a transformation.
CREATE VIEW cast_v AS SELECT CAST(a AS BIGINT) AS r FROM t;
-- One input column copied to two view columns.
CREATE VIEW dup_v AS SELECT a AS a1, a AS a2 FROM t;
-- SELECT * copies every column.
CREATE VIEW star_v AS SELECT * FROM t;
-- A temporal filter with NOW() is a filter on ts.
CREATE VIEW now_v AS SELECT a FROM t WHERE ts > NOW() - INTERVAL 1 DAY;
-- ROW and ARRAY constructors.
CREATE VIEW ctor_v AS SELECT ARRAY[a, b] AS r, ROW(a, c) AS rr, MAP['k', a] AS mm FROM t;
-- The predicate of the filter is also a value of the view.
CREATE VIEW proj_pred AS SELECT a, b > 0 AS pos FROM t WHERE b > 0;
-- IS NOT NULL on a nullable column is a filter.
CREATE VIEW nn AS SELECT a FROM n WHERE a IS NOT NULL;
-- A CAST to the same type is removed: the column stays D:I.
CREATE VIEW noop_cast AS SELECT CAST(a AS INT) AS a FROM n;
-- A CASE that gives only literals: the condition is the only source.
CREATE VIEW case_true AS SELECT CASE WHEN a > 0 THEN TRUE ELSE FALSE END AS p FROM n;
-- A CASE with the same value in each branch.
CREATE VIEW case_same AS SELECT CASE WHEN a > 0 THEN b ELSE b END AS p FROM n;
-- A CASE that the optimizer can rewrite to COALESCE.
CREATE VIEW case_null AS SELECT CASE WHEN a IS NULL THEN 0 ELSE a END AS p FROM n;
-- A CTE with a filter in the CTE and a filter on the CTE.
CREATE VIEW cte_v AS WITH s AS (SELECT a + 1 AS a1, b FROM t WHERE c = 'x') SELECT a1 FROM s WHERE b > 0;
-- A view over a local view: the lineage is one hop, so it points to the local view.
CREATE LOCAL VIEW lv AS SELECT a, b + 1 AS b1 FROM t WHERE c = 'y';
CREATE VIEW over_local AS SELECT b1 FROM lv WHERE a > 0;
-- A view with a LATENESS statement.
CREATE VIEW lateness_v AS SELECT a, ts FROM t;
LATENESS lateness_v.ts INTERVAL 1 HOUR;
