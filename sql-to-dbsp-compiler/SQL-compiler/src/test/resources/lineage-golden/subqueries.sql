-- Lineage golden program: subqueries in WHERE and in SELECT.
-- DataLineageGoldenTests compares the lineage with subqueries.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL, arr INT ARRAY, arr2 INT ARRAY, m MAP<VARCHAR, INT>);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);

-- IN and NOT IN: a semi join and an anti join.
CREATE VIEW j_semi AS SELECT a FROM t WHERE a IN (SELECT x FROM u);
CREATE VIEW j_anti AS SELECT a FROM t WHERE a NOT IN (SELECT x FROM u);
-- EXISTS and NOT EXISTS with a correlation; the GROUP BY of the rewrite is a part of the join (rule R4).
CREATE VIEW j_exists AS SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = t.a AND u.y > t.b);
CREATE VIEW j_notexists AS SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.x = t.a);
-- EXISTS with no correlation: u gives no column (row-only read).
CREATE VIEW j_exists_nocorr AS SELECT a FROM t WHERE EXISTS (SELECT 1 FROM u);
-- A correlated scalar subquery: a LEFT JOIN with at most one match (rule R2).
CREATE VIEW j_scalar AS SELECT a, (SELECT MAX(x) FROM u WHERE u.y = t.b) AS mx FROM t;
-- An uncorrelated scalar subquery: a join on TRUE with one row (rule R2).
CREATE VIEW j_scalar_nc AS SELECT a, (SELECT MAX(x) FROM u) AS mx FROM t;
-- COUNT in a correlated scalar subquery.
CREATE VIEW count_sub AS SELECT c, (SELECT COUNT(*) FROM u WHERE u.y = t.b) AS n FROM t;
-- A scalar subquery with ORDER BY and LIMIT 1: at most one row for each key, so rule R2 applies.
CREATE VIEW sub_limit AS SELECT a, (SELECT x FROM u WHERE u.y = t.b ORDER BY z LIMIT 1) AS fx FROM t;
-- A scalar subquery in HAVING.
CREATE VIEW sub_having AS SELECT c, SUM(a) AS s FROM t GROUP BY c HAVING SUM(a) > (SELECT MAX(x) FROM u);
-- IN and EXISTS as values in the select list.
CREATE VIEW in_sub_select AS SELECT a, a IN (SELECT x FROM u) AS isin FROM t;
CREATE VIEW exists_select AS SELECT a, EXISTS (SELECT 1 FROM u WHERE u.x = t.a) AS ex FROM t;
-- IN as the condition of a CASE.
CREATE VIEW sub_in_case AS SELECT CASE WHEN a IN (SELECT x FROM u) THEN b ELSE 0 END AS r FROM t;
-- A quantified comparison.
CREATE VIEW some_sub AS SELECT a FROM t WHERE b > SOME (SELECT y FROM u WHERE u.x = t.a);
-- ARRAY and MAP subqueries, with and without a correlation (Collect, rule R1).
CREATE VIEW array_sub AS SELECT a, ARRAY(SELECT x FROM u WHERE u.y = t.b) AS xs FROM t;
CREATE VIEW collect_nc AS SELECT a, ARRAY(SELECT x FROM u) AS xs FROM t;
CREATE VIEW map_sub AS SELECT a, MAP(SELECT x, y FROM u) AS mm FROM t;
