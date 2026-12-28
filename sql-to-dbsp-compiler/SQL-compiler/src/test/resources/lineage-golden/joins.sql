-- Lineage golden program: joins and the subqueries that become joins.
-- DataLineageGoldenTests compares the lineage with joins.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, m MAP<VARCHAR, INT>);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);
CREATE TABLE w(p INT, q INT);
CREATE TABLE pk(k INT NOT NULL PRIMARY KEY, v INT);

-- LEFT JOIN with a right side that is not unique on the key: rule R2 does not apply.
CREATE VIEW j_left AS SELECT a, x FROM t LEFT JOIN u ON t.a = u.x AND u.y > 0;
-- LEFT JOIN on a primary key. Rule R2 reads the key from the table declaration.
CREATE VIEW j_left_pk AS SELECT a, v FROM t LEFT JOIN pk ON t.a = pk.k;
-- RIGHT JOIN on a primary key: the same as LEFT JOIN, mirrored.
CREATE VIEW j_right_pk AS SELECT v, x FROM pk RIGHT JOIN u ON pk.k = u.x;
-- RIGHT JOIN with a left side that is not unique: rule R2 does not apply.
CREATE VIEW j_right AS SELECT a, x FROM t RIGHT JOIN u ON t.a = u.x;
-- FULL JOIN: rule R2 never applies.
CREATE VIEW j_full AS SELECT a, x FROM t FULL JOIN u ON t.a = u.x;
-- FULL JOIN with a unique side: rule R2 still does not apply.
CREATE VIEW j_full_pk AS SELECT a, v FROM t FULL JOIN pk ON t.a = pk.k;
-- Cross join: no condition and no source from u (row-only read).
CREATE VIEW j_cross AS SELECT a FROM t, u;
-- Inner join with three inputs.
CREATE VIEW j_three AS SELECT a, p FROM t JOIN u ON t.a = u.x JOIN w ON u.y = w.q;
-- SELECT * over a join.
CREATE VIEW j_star AS SELECT * FROM u JOIN w ON u.x = w.p;
-- A self join.
CREATE VIEW self_join AS SELECT t1.a, t2.b FROM t t1 JOIN t t2 ON t1.a = t2.b;
-- A join on a key that the filter fixes to a literal.
CREATE VIEW const_join_proj AS SELECT t.b, u.y FROM t JOIN u ON t.b = u.y WHERE t.b = 3;
-- A join with a VALUES input.
CREATE VIEW values_join AS SELECT a, k FROM t JOIN (VALUES (1), (2)) AS v(k) ON t.a = v.k;
-- LEFT ASOF JOIN: each left row has at most one match (rule R2).
CREATE VIEW j_asof AS SELECT t.a, u.z FROM t LEFT ASOF JOIN u MATCH_CONDITION (t.ts >= u.ts) ON t.a = u.x;
-- A LATERAL subquery is an inner correlated join.
CREATE VIEW j_lateral AS SELECT a, s.x FROM t, LATERAL (SELECT x FROM u WHERE u.y = t.b) s;
-- A long IN list.
CREATE VIEW j_in_list AS SELECT a FROM t WHERE b IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23);
-- A join condition with an EXISTS subquery.
CREATE VIEW sub_on AS SELECT a FROM t JOIN u ON t.a = u.x AND EXISTS (SELECT 1 FROM u u2 WHERE u2.z = t.b);
-- A LEFT JOIN under a GROUP BY: COUNT(u.x) counts the matches.
CREATE VIEW count_join AS SELECT t.c, COUNT(u.x) AS n FROM t LEFT JOIN u ON u.y = t.b GROUP BY t.c;
