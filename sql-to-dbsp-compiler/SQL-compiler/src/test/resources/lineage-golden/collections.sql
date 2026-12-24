-- Lineage golden program: UNNEST, lambdas and table functions.
-- DataLineageGoldenTests compares the lineage with collections.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, arr2 INT ARRAY, m MAP<VARCHAR, INT>, nested INT ARRAY ARRAY);
CREATE TABLE u(x INT, y INT, ts TIMESTAMP NOT NULL, z INT);

-- UNNEST: the array is D:T on the element and I:J on the rows.
CREATE VIEW n_unnest AS SELECT a, e FROM t CROSS JOIN UNNEST(arr) AS x(e);
-- UNNEST WITH ORDINALITY.
CREATE VIEW n_unnest_ord AS SELECT a, e, o FROM t CROSS JOIN UNNEST(arr) WITH ORDINALITY AS x(e, o);
-- LEFT JOIN UNNEST ON TRUE.
CREATE VIEW n_unnest_left AS SELECT a, e FROM t LEFT JOIN UNNEST(arr) AS x(e) ON TRUE;
-- A filter that compares the element with a column.
CREATE VIEW n_unnest_filter AS SELECT a, e FROM t CROSS JOIN UNNEST(arr) AS x(e) WHERE e > b;
-- UNNEST of a map gives two columns.
CREATE VIEW n_unnest_map AS SELECT a, k, v FROM t CROSS JOIN UNNEST(m) AS x(k, v);
-- UNNEST of an expression.
CREATE VIEW unnest_expr AS SELECT a, e FROM t CROSS JOIN UNNEST(ARRAY[a, b]) AS x(e);
-- UNNEST after a join.
CREATE VIEW unnest_after_join AS SELECT x, e FROM t JOIN u ON t.a = u.x CROSS JOIN UNNEST(t.arr) AS r(e);
-- Two nested UNNEST operations.
CREATE VIEW nested_unnest AS SELECT a, e2 FROM t CROSS JOIN UNNEST(nested) AS r(e1) CROSS JOIN UNNEST(e1) AS q(e2);
-- An expression over the element and a column, with a filter.
CREATE VIEW unnest_proj AS SELECT a, e * b AS eb FROM t CROSS JOIN UNNEST(arr) AS r(e) WHERE c = 'x';
-- Lambdas that read a column of the row, in a value, a filter and a join condition.
CREATE VIEW lambda_exists AS SELECT ARRAY_EXISTS(arr, e -> e > b) AS r FROM t;
CREATE VIEW lambda_where AS SELECT a FROM t WHERE ARRAY_EXISTS(arr, e -> e > b);
CREATE VIEW lambda_reduce AS SELECT ARRAY_FILTER(arr, e -> e > a) AS fl FROM t;
CREATE VIEW join_lambda AS SELECT a FROM t JOIN u ON ARRAY_EXISTS(t.arr, e -> e = u.x);
-- TUMBLE and HOP add computed columns from the time column.
CREATE VIEW n_tumble AS SELECT * FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL 1 HOUR));
CREATE VIEW n_tumble_agg AS SELECT window_start, SUM(a) AS s FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL 1 HOUR)) GROUP BY window_start;
CREATE VIEW n_hop AS SELECT a, window_start, window_end FROM TABLE(HOP(TABLE t, DESCRIPTOR(ts), INTERVAL 1 HOUR, INTERVAL 2 HOURS));
CREATE VIEW n_tumble_sub AS SELECT * FROM TABLE(TUMBLE((SELECT a, ts FROM t WHERE b > 0), DESCRIPTOR(ts), INTERVAL 1 HOUR));
CREATE VIEW hop_agg AS SELECT window_start, window_end, COUNT(*) AS n FROM TABLE(HOP(TABLE u, DESCRIPTOR(ts), INTERVAL 1 HOUR, INTERVAL 2 HOURS)) GROUP BY window_start, window_end;
CREATE VIEW tumble_off AS SELECT * FROM TABLE(TUMBLE(TABLE u, DESCRIPTOR(ts), INTERVAL 1 HOUR, INTERVAL 5 MINUTES));
