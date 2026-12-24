-- Lineage golden program: window functions and TopK.
-- DataLineageGoldenTests compares the lineage with windows.txt.
CREATE TABLE t(a INT, b INT, c VARCHAR, ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, arr INT ARRAY, m MAP<VARCHAR, INT>);

-- A RANGE window over a time interval: the keys are I:W, the argument is D:A.
CREATE VIEW w_sum AS SELECT a, SUM(b) OVER (PARTITION BY c ORDER BY ts RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) AS s FROM t;
-- LAG, LAG with a default and FIRST_VALUE copy a value: D:T.
CREATE VIEW w_lag AS SELECT a, LAG(b, 1) OVER (PARTITION BY c ORDER BY ts) AS l FROM t;
CREATE VIEW w_lag_default AS SELECT a, LAG(b, 1, 0) OVER (PARTITION BY c ORDER BY ts) AS l FROM t;
CREATE VIEW lag_offset_col AS SELECT a, LAG(b, 2) OVER (PARTITION BY c ORDER BY ts) AS l FROM t;
CREATE VIEW first_v AS SELECT a, FIRST_VALUE(b) OVER (PARTITION BY c ORDER BY ts) AS l FROM t;
-- TopK with ROW_NUMBER, with and without the row number in the output.
CREATE VIEW w_topk AS SELECT * FROM (SELECT a, b, c, ROW_NUMBER() OVER (PARTITION BY c ORDER BY b) AS rn FROM t) WHERE rn <= 3;
CREATE VIEW w_topk_norn AS SELECT a, c FROM (SELECT a, b, c, ROW_NUMBER() OVER (PARTITION BY c ORDER BY b) AS rn FROM t) WHERE rn <= 3;
CREATE VIEW topk_hidden AS SELECT a FROM (SELECT a, ROW_NUMBER() OVER (PARTITION BY c ORDER BY b) AS rn FROM t) WHERE rn = 1;
CREATE VIEW w_rank AS SELECT a FROM (SELECT a, RANK() OVER (PARTITION BY c ORDER BY b DESC) AS r FROM t) WHERE r = 1;
-- An expression and a CASE as the argument of a window aggregate.
CREATE VIEW w_expr_arg AS SELECT a, SUM(a * b) OVER (PARTITION BY c ORDER BY ts RANGE UNBOUNDED PRECEDING) AS s FROM t;
CREATE VIEW w_case_arg AS SELECT a, SUM(CASE WHEN b > 0 THEN a END) OVER (PARTITION BY c ORDER BY ts RANGE UNBOUNDED PRECEDING) AS s FROM t;
-- COUNT(*) over a window has no argument.
CREATE VIEW w_count_star AS SELECT a, COUNT(*) OVER (PARTITION BY c ORDER BY ts RANGE UNBOUNDED PRECEDING) AS n FROM t;
-- A ROWS frame.
CREATE VIEW w_rows AS SELECT a, SUM(b) OVER (ORDER BY a ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS s FROM t;
-- A window aggregate inside an expression.
CREATE VIEW window_in_select AS SELECT a, b - AVG(b) OVER (PARTITION BY c) AS d FROM t;
-- A filter on the result of LAG.
CREATE VIEW lag_window_filter AS SELECT a, b FROM (SELECT a, b, LAG(b) OVER (PARTITION BY c ORDER BY ts) AS prev FROM t) WHERE prev IS NULL OR prev <> b;
