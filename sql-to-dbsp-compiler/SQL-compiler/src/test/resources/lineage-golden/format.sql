-- Lineage golden program for the raw JSON format.
-- DataLineageGoldenTests compares the JSON with format.json.
CREATE TABLE t(a INT NOT NULL, b INT, PRIMARY KEY (a), c VARCHAR);
CREATE TABLE one(k INT);

-- Column spans from the select list.
CREATE VIEW v1 AS SELECT a, b + 1 AS s FROM t;
-- Column spans from an explicit column list.
CREATE VIEW v2 (x, y) AS SELECT a, b FROM t;
-- Each column of a star has the span of the star.
CREATE VIEW v3 AS SELECT *, a + 1 AS z FROM t;
CREATE VIEW v4 AS SELECT * FROM one;
-- A UNION with ORDER BY and LIMIT: kinds I:G and I:S.
CREATE VIEW v5 AS (SELECT a FROM t UNION SELECT k FROM one) ORDER BY a LIMIT 2;
-- A WITH clause.
CREATE VIEW v6 AS WITH w AS (SELECT a FROM t) SELECT a AS aa FROM w;
-- VALUES: columns with no sources.
CREATE VIEW v7 AS VALUES (1, 2);
-- A cross join with t.*.
CREATE VIEW v8 AS SELECT t.*, one.k FROM t, one;
-- A HAVING filter on COUNT(*).
CREATE VIEW v9 AS SELECT a FROM t GROUP BY a HAVING COUNT(*) > 1;
-- A star in a subquery.
CREATE VIEW v10 AS SELECT b, a FROM (SELECT * FROM t);
-- A view over many lines, with a column span that starts on a later line.
CREATE VIEW v11 AS SELECT
  c,
  SUM(b) AS s
FROM t GROUP BY c;
-- COUNT(*) only: "row_only_reads" has [v12, one].
CREATE VIEW v12 AS SELECT COUNT(*) AS n FROM one;
