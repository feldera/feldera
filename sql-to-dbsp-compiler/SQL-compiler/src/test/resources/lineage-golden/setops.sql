-- Lineage golden program: set operations, ORDER BY, LIMIT and VALUES.
-- DataLineageGoldenTests compares the lineage with setops.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, m MAP<VARCHAR, INT>);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);
CREATE TABLE w(p INT, q INT);
CREATE TABLE n(a INT, b INT NOT NULL);
CREATE TABLE nu(x INT NOT NULL, y BIGINT);

-- UNION is DISTINCT: each column is also an I:G row source.
CREATE VIEW s_union AS SELECT a, b FROM t UNION SELECT x, y FROM u;
-- UNION ALL has no row sources.
CREATE VIEW s_union_all AS SELECT a, b FROM t UNION ALL SELECT x, y FROM u;
-- UNION ALL with a constant input: u is a row-only read.
CREATE VIEW s_union_const AS SELECT a FROM t UNION ALL SELECT 1 FROM u;
-- UNION ALL with a filter in each input.
CREATE VIEW union_filter AS SELECT a FROM t WHERE b > 0 UNION ALL SELECT x FROM u WHERE y > 0;
-- UNION ALL of a nullable and a NOT NULL column, and of two types.
CREATE VIEW un_null AS SELECT a FROM n UNION ALL SELECT x FROM nu;
CREATE VIEW un_type AS SELECT b FROM n UNION ALL SELECT y FROM nu;
-- INTERSECT and EXCEPT: the later inputs are I:F row sources.
CREATE VIEW s_intersect AS SELECT a, b FROM t INTERSECT SELECT x, y FROM u;
CREATE VIEW s_intersect_all AS SELECT a, b FROM t INTERSECT ALL SELECT x, y FROM u;
CREATE VIEW s_except AS SELECT a, b FROM t EXCEPT SELECT x, y FROM u;
CREATE VIEW s_except_all AS SELECT a, b FROM t EXCEPT ALL SELECT x, y FROM u;
-- Two EXCEPT operations.
CREATE VIEW s_three AS SELECT a FROM t EXCEPT SELECT x FROM u EXCEPT SELECT p FROM w;
-- EXCEPT of a table with a filtered copy of the same table.
CREATE VIEW minus_dup AS SELECT a FROM t EXCEPT SELECT a FROM t WHERE b > 0;
-- ORDER BY with LIMIT: the key is I:S. With no LIMIT the key is not a source.
CREATE VIEW s_sort AS SELECT a, b FROM t ORDER BY c LIMIT 5;
CREATE VIEW s_sort_offset AS SELECT a FROM t ORDER BY b LIMIT 5 OFFSET 2;
CREATE VIEW s_sort_nolimit AS SELECT a FROM t ORDER BY b;
-- LIMIT with no ORDER BY.
CREATE VIEW s_limit_nosort AS SELECT a FROM t LIMIT 3;
-- ORDER BY with LIMIT 1: the other columns can break ties, but are not row sources (known limit).
CREATE VIEW s_limit_tie AS SELECT a FROM t ORDER BY b LIMIT 1;
-- LIMIT in a subquery, with a column that the view drops.
CREATE VIEW limit_hidden AS SELECT a FROM (SELECT a, c FROM t LIMIT 3);
CREATE VIEW limit_hidden2 AS SELECT a FROM (SELECT a, c, b FROM t ORDER BY b LIMIT 3);
-- ORDER BY a lambda expression with LIMIT.
CREATE VIEW sort_lambda AS SELECT a FROM t ORDER BY CARDINALITY(ARRAY_FILTER(arr, e -> e > b)) LIMIT 3;
-- VALUES: no sources.
CREATE VIEW s_values AS SELECT * FROM (VALUES (1, 2), (3, 4)) AS v(k, l);
