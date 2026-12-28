-- Lineage golden program: recursive views, system relations and views over views.
-- DataLineageGoldenTests compares the lineage with relations.txt.
CREATE TABLE edges(src INT, dst INT, w INT);
CREATE TABLE t(a INT);

-- A recursive view reads its own declaration.
DECLARE RECURSIVE VIEW reach(src INT, dst INT);
CREATE VIEW reach AS SELECT src, dst FROM edges UNION SELECT reach.src, edges.dst FROM reach JOIN edges ON reach.dst = edges.src;
-- COUNT(*) over a view: a row-only read of the view.
CREATE VIEW cnt AS SELECT COUNT(*) AS n FROM reach;
-- A view over the system view error_view, with a filter.
CREATE VIEW errs AS SELECT table_or_view_name, message FROM error_view WHERE message LIKE '%x%';
-- COUNT(*) over a system view.
CREATE VIEW err_cnt AS SELECT COUNT(*) AS n FROM error_view;
-- A view that uses a materialized view and a table.
CREATE MATERIALIZED VIEW mv AS SELECT src, w FROM edges WHERE w > 0;
CREATE VIEW over_mv AS SELECT mv.src, t.a FROM mv JOIN t ON mv.w = t.a;
