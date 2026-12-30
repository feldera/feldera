package org.dbsp.sqlCompiler.compiler.sql.recursive;

import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.junit.Assert;
import org.junit.Test;

import java.util.Map;

/** Tests with recursive queries and incremental compilation */
public class IncrementalRecursiveTests extends BaseSQLTests {
    /** A recursive view is DISTINCT, even when the optimizer removes the recursion */
    @Test
    public void issue8662() {
        // Validated on Postgres, using UNION instead of UNION ALL
        var ccs = this.getCCS("""
                CREATE TABLE edges (src INT, dst INT);
                DECLARE RECURSIVE VIEW reach (src INT, dst INT);
                CREATE VIEW reach AS
                SELECT src, dst FROM edges
                UNION ALL
                SELECT r.src, e.dst FROM reach AS r JOIN edges AS e ON r.dst = e.src WHERE FALSE;
                DECLARE RECURSIVE VIEW a (src INT, dst INT);
                DECLARE RECURSIVE VIEW b (src INT, dst INT);
                CREATE VIEW a AS SELECT src, dst FROM edges UNION ALL SELECT src, dst FROM b;
                CREATE VIEW b AS SELECT src, dst FROM edges UNION ALL SELECT src, dst FROM a WHERE FALSE;""");
        String inserted = """
                 src | dst | weight
                --------------------
                   1 |   2 | 1
                   2 |   3 | 1""";
        ccs.stepMultiView("INSERT INTO edges VALUES (1, 2), (1, 2), (2, 3);",
                Map.of("reach", inserted, "a", inserted, "b", inserted));
        String unchanged = """
                 src | dst | weight
                --------------------""";
        ccs.stepMultiView("REMOVE FROM edges VALUES (1, 2);",
                Map.of("reach", unchanged, "a", unchanged, "b", unchanged));
        String removed = """
                 src | dst | weight
                --------------------
                   1 |   2 | -1""";
        ccs.stepMultiView("REMOVE FROM edges VALUES (1, 2);",
                Map.of("reach", removed, "a", removed, "b", removed));
    }

    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.incrementalize = true;
        options.languageOptions.optimizationLevel = 2;
        return options;
    }

    @Test
    public void issue7495() {
        // A recursive view that reads only itself starts empty and stays empty
        var ccs = this.getCCS("""
                DECLARE RECURSIVE VIEW A(x INT);
                CREATE VIEW A AS SELECT x FROM A WHERE x > 0;""");
        ccs.stepWeightOne("", """
                 x
                ---""");
        ccs.stepWeightOne("", """
                 x
                ---""");
    }

    @Test
    public void testRecursive() {
        String sql = """
                DECLARE RECURSIVE VIEW V(v INT);
                CREATE VIEW V AS SELECT v FROM V UNION SELECT 1;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 v
                ---
                 1""");
        CircuitVisitor visitor = new CircuitVisitor(ccs.compiler) {
            int recursive = 0;
            @Override
            public void postorder(DBSPNestedOperator operator) {
                this.recursive++;
            }
            @Override
            public void endVisit() {
                Assert.assertEquals(1, this.recursive);
            }
        };
        ccs.visit(visitor);
    }

    @Test
    public void testRecursive2() {
        String sql = """
                DECLARE RECURSIVE VIEW V(v INT);
                CREATE TABLE T(v INT);
                CREATE VIEW V AS SELECT v FROM V UNION SELECT * FROM T;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 v
                ---""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1)", """
                 v
                ---
                 1""");
        ccs.stepWeightOne("INSERT INTO T VALUES(2)", """
                 v
                ---
                 2""");
    }

    @Test
    public void testRecursiveInMiddle() {
        // Circuit with a recursive component sandwiched between two
        // non-recursive components.
        String sql = """
                CREATE TABLE T(v INT);
                CREATE LOCAL VIEW X AS SELECT v/2 FROM T;
                DECLARE RECURSIVE VIEW V(v INT);
                CREATE LOCAL VIEW V AS SELECT v FROM V UNION SELECT * FROM X;
                CREATE VIEW O AS SELECT v+1 FROM V;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 v
                ---""");
        ccs.stepWeightOne("INSERT INTO T VALUES(1)", """
                 v
                ---
                 1""");
        ccs.stepWeightOne("INSERT INTO T VALUES(2)", """
                 v
                ---
                 2""");
    }

    @Test
    public void issue3317() {
        this.getCC("""
                -- Given a cell value as a formula (e.g., =A0+B0), and a context with cell values
                -- referenced in the formula, returns the computed value of the cell
                create function cell_value(cell varchar(64), mentions_ids bigint array, mentions_values varchar(64) array) returns varchar(64);
                
                -- Given a cell value e.g., =A0+B0, returns an array of cell ids that were mentioned in the formula
                create function mentions(cell varchar(64)) returns bigint array;
                
                -- Forward declaration of spreadsheet view
                declare recursive view spreadsheet_view (
                                                        id bigint not null,
                                                        background integer not null,
                                                        raw_value varchar(64) not null,
                                                        computed_value varchar(64),
                                                        cnt integer not null
                    );
                
                -- Raw spreadsheet cell data coming from backend/user, updates
                -- are inserted as new entries with newer timestamps
                create table spreadsheet_data (
                                                  id bigint not null,
                                                  ip varchar(45) not null,
                                                  ts timestamp not null,
                                                  raw_value varchar(64) not null,
                                                  background integer not null
                );
                
                -- Get the latest cell value for the spreadsheet.
                -- (By finding the one with the highest `ts` for a given `id`)
                create view latest_cells as with
                                                max_ts_per_cell as (
                                                    select
                                                        id,
                                                        max(ts) as max_ts
                                                    from
                                                        spreadsheet_data
                                                    group by
                                                        id
                                                )
                                            select
                                                s.id,
                                                s.raw_value,
                                                s.background,
                                                -- The append with null is silly but crucial to ensure that the
                                                -- cross join in `latest_cells_with_mention` returns all cells
                                                -- not just those that reference another cell
                                                ARRAY_APPEND(mentions(s.raw_value), null) as mentioned_cell_ids
                                            from
                                                spreadsheet_data s
                                                    join max_ts_per_cell mt on s.id = mt.id and s.ts = mt.max_ts;
                
                -- List all mentioned ids per latest cell
                create view latest_cells_with_mentions as
                select
                    s.id,
                    s.raw_value,
                    s.background,
                    m.mentioned_id
                from
                    latest_cells s, unnest(s.mentioned_cell_ids) as m(mentioned_id);
                
                -- Like latest_cells_with_mentions, but enrich it with values of mentioned cells
                create local view mentions_with_values as
                select
                    m.id,
                    m.raw_value,
                    m.background,
                    m.mentioned_id,
                    sv.computed_value as mentioned_value,
                    coalesce(sv.cnt, 0) + 1 as cnt
                from
                    latest_cells_with_mentions m
                        left join
                    spreadsheet_view sv on m.mentioned_id = sv.id;
                
                -- We aggregate mentioned values and ids back into arrays
                create local view mentions_aggregated as
                select
                    id,
                    raw_value,
                    background,
                    ARRAY_AGG(mentioned_id) as mentions_ids,
                    ARRAY_AGG(mentioned_value) as mentions_values,
                    max(cnt) as max_cnt
                from
                    mentions_with_values
                group by
                    id,
                    raw_value,
                    background,
                    cnt;
                
                -- Calculate the final spreadsheet by executing the UDF for the formula, apply recursively up to a depth of 10
                create materialized view spreadsheet_compute_values as
                select
                    id,
                    background,
                    raw_value,
                    cell_value(raw_value, mentions_ids, mentions_values) AS computed_value,
                    max_cnt
                from
                    mentions_aggregated
                where max_cnt < 10;
                
                -- Take the final value of the recursive iteration
                create materialized view spreadsheet_view as
                select
                    id,
                    background,
                    raw_value,
                    cell_value(raw_value, mentions_ids, mentions_values) AS computed_value,
                    coalesce(max_cnt, 0) as cnt
                from
                    mentions_aggregated
                where max_cnt < 10;
                
                -- Figure out which IPs currently reached their API limit
                create materialized view api_limit_reached as
                select
                    ip
                from
                    spreadsheet_data
                where
                    ts >= NOW() - INTERVAL 60 MINUTES
                group by
                    ip
                having
                    count(*) > 10000;
                
                -- Compute statistics
                create materialized view spreadsheet_statistics as
                with filled_total as (
                    select
                        count(distinct id) as filled_total
                    from
                        spreadsheet_data
                ),
                filled_this_hour as (
                    select
                        count(*) as filled_this_hour
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 HOUR
                ),
                filled_today as (
                    select
                        count(*) as filled_today
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 DAY
                ),
                filled_this_week as (
                    select
                        count(*) as filled_this_week
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 WEEK
                ),
                currently_active_users as (
                    select
                        count(distinct ip) as currently_active_users
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 5 MINUTE
                )
                select
                    (select filled_total from filled_total) as filled_total,
                    (select filled_this_hour from filled_this_hour) as filled_this_hour,
                    (select filled_today from filled_today) as filled_today,
                    (select filled_this_week from filled_this_week) as filled_this_week,
                    (select currently_active_users from currently_active_users) as currently_active_users;""");
    }

    @Test
    public void spreadsheetReduced() {
        this.getCCS("""
                -- Given a cell value as a formula (e.g., =A0+B0), and a context with cell values
                -- referenced in the formula, returns the computed value of the cell
                create function cell_value(cell varchar(64), mentions_ids bigint array, mentions_values varchar(64) array) returns varchar(64) AS
                cast('' AS VARCHAR(64));
                
                -- Given a cell value e.g., =A0+B0, returns an array of cell ids that were mentioned in the formula
                create function mentions(cell varchar(64)) returns bigint array not null AS
                ARRAY(CAST(NULL AS BIGINT));
                
                -- Forward declaration of spreadsheet view
                declare recursive view spreadsheet_view (
                    id bigint not null,
                    background integer not null,
                    raw_value varchar(64) not null,
                    computed_value varchar(64),
                    cnt integer not null
                );
                
                -- Raw spreadsheet cell data coming from backend/user, updates
                -- are inserted as new entries with newer timestamps
                create table spreadsheet_data (
                    id bigint not null,
                    ip varchar(45) not null,
                    ts timestamp not null,
                    raw_value varchar(64) not null,
                    background integer not null
                );
                
                -- Get the latest cell value for the spreadsheet.
                -- (By finding the one with the highest `ts` for a given `id`)
                create view latest_cells as with
                    max_ts_per_cell as (
                        select
                            id,
                            max(ts) as max_ts
                        from
                            spreadsheet_data
                        group by
                            id
                    )
                select
                    s.id,
                    s.raw_value,
                    s.background,
                    -- The append with null is silly but crucial to ensure that the
                    -- cross join in `latest_cells_with_mention` returns all cells
                    -- not just those that reference another cell
                    ARRAY_APPEND(mentions(s.raw_value), null) as mentioned_cell_ids
                from
                    spreadsheet_data s
                        join max_ts_per_cell mt on s.id = mt.id and s.ts = mt.max_ts;
                
                -- List all mentioned ids per latest cell
                create view latest_cells_with_mentions as
                select
                    s.id,
                    s.raw_value,
                    s.background,
                    m.mentioned_id
                from
                    latest_cells s, unnest(s.mentioned_cell_ids) as m(mentioned_id);
                
                -- Like latest_cells_with_mentions, but enrich it with values of mentioned cells
                create local view mentions_with_values as
                select
                    m.id,
                    m.raw_value,
                    m.background,
                    m.mentioned_id,
                    sv.computed_value as mentioned_value,
                    coalesce(sv.cnt, 0) + 1 as cnt
                from
                    latest_cells_with_mentions m
                        left join
                    spreadsheet_view sv on m.mentioned_id = sv.id;
                
                -- We aggregate mentioned values and ids back into arrays
                create local view mentions_aggregated as
                select
                    id,
                    raw_value,
                    background,
                    ARRAY_AGG(mentioned_id) as mentions_ids,
                    ARRAY_AGG(mentioned_value) as mentions_values,
                    max(cnt) as max_cnt
                from
                    mentions_with_values
                group by
                    id,
                    raw_value,
                    background,
                    cnt;
                
                -- Calculate the final spreadsheet by executing the UDF for the formula, apply recursively up to a depth of 10
                create materialized view spreadsheet_compute_values as
                select
                    id,
                    background,
                    raw_value,
                    cell_value(raw_value, mentions_ids, mentions_values) AS computed_value,
                    max_cnt
                from
                    mentions_aggregated
                where max_cnt < 10;
                
                -- Take the final value of the recursive iteration
                create materialized view spreadsheet_view as
                select
                    id,
                    background,
                    raw_value,
                    cell_value(raw_value, mentions_ids, mentions_values) AS computed_value,
                    coalesce(max_cnt, 0) as cnt
                from
                    mentions_aggregated
                where max_cnt < 10;
                
                -- Figure out which IPs currently reached their API limit
                create materialized view api_limit_reached as
                select
                    ip
                from
                    spreadsheet_data
                where
                    ts >= NOW() - INTERVAL 60 MINUTES
                group by
                    ip
                having
                    count(*) > 10000;
                
                -- Compute statistics
                create materialized view spreadsheet_statistics as
                with filled_total as (
                    select
                        count(distinct id) as filled_total
                    from
                        spreadsheet_data
                ),
                filled_this_hour as (
                    select
                        count(*) as filled_this_hour
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 HOUR
                ),
                filled_today as (
                    select
                        count(*) as filled_today
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 DAY
                ),
                filled_this_week as (
                    select
                        count(*) as filled_this_week
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 1 WEEK
                ),
                currently_active_users as (
                    select
                        count(distinct ip) as currently_active_users
                    from
                        spreadsheet_data
                    where
                        ts >= NOW() - INTERVAL 5 MINUTE
                )
                select
                    (select filled_total from filled_total) as filled_total,
                    (select filled_this_hour from filled_this_hour) as filled_this_hour,
                    (select filled_today from filled_today) as filled_today,
                    (select filled_this_week from filled_this_week) as filled_this_week,
                    (select currently_active_users from currently_active_users) as currently_active_users;""");
    }

    @Test
    public void transitiveClosure() {
        String sql = """
                CREATE TABLE EDGES(x int, y int);
                DECLARE RECURSIVE VIEW CLOSURE(x int, y int);
                CREATE LOCAL VIEW STEP AS
                SELECT EDGES.x, CLOSURE.y FROM
                EDGES JOIN CLOSURE ON EDGES.y = CLOSURE.x;
                CREATE MATERIALIZED VIEW CLOSURE AS (SELECT * FROM EDGES) UNION (SELECT * FROM STEP);
                """;
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 x | y
                -------""");
        ccs.stepWeightOne("INSERT INTO EDGES VALUES(0, 1);", """
                 x | y
                -------
                 0 | 1""");
        ccs.stepWeightOne("INSERT INTO EDGES VALUES(1, 2);", """
                x | y
                ------
                1 | 2
                0 | 2""");
        ccs.step("REMOVE FROM EDGES VALUES(0, 1);", """
                x | y | weight
                ---------------
                0 | 1 | -1
                0 | 2 | -1""");
    }

    @Test
    public void factorial() {
        // Three tests adapted from https://www.geeksforgeeks.org/postgresql-create-recursive-views/
        String sql = """
                DECLARE RECURSIVE VIEW fact(n int, factorial int);
                CREATE VIEW fact AS
                   SELECT 1 as n, 5 as factorial
                   UNION ALL SELECT n+1, factorial*n FROM fact WHERE n < 5;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 n | factorial
                ---+-----------
                 1 |         5
                 2 |         5
                 3 |        10
                 4 |        30
                 5 |       120""");
    }

    @Test
    public void testSequence() {
        String sql = """
                DECLARE RECURSIVE VIEW tens(n int);
                CREATE VIEW tens AS
                    SELECT 1 as n
                 UNION ALL
                   SELECT n+1 FROM tens WHERE n < 10;""";
        var ccs = this.getCCS(sql);
        ccs.stepWeightOne("", """
                 n
                ----
                  1
                  2
                  3
                  4
                  5
                  6
                  7
                  8
                  9
                 10""");
    }

    @Test
    public void testHierarchy() {
        String sql = """
                CREATE TABLE emp (
                  emp_id INT NOT NULL PRIMARY KEY,
                  emp_name VARCHAR,
                  manager_id INT
                );
                
                DECLARE RECURSIVE VIEW subordinates(emp_id int NOT NULL, manager_id int, emp_name varchar, level int);
                CREATE VIEW subordinates AS
                  SELECT emp_id, manager_id, emp_name, 0 AS level
                  FROM emp
                  WHERE manager_id IS NULL
                  UNION ALL
                  SELECT e.emp_id, e.manager_id, e.emp_name, s.level + 1
                  FROM emp e
                  INNER JOIN subordinates s ON s.emp_id = e.manager_id;""";
        var ccs = this.getCCS(sql);
        ccs.step("""
                INSERT INTO emp
                VALUES
                (1, 'Onkar', NULL),
                (2, 'Isaac', 1),
                (3, 'Jack', 1),
                (4, 'Aditya', 1),
                (5, 'Albert', 1),
                (6, 'Alex', 2),
                (7, 'Brian', 2),
                (8, 'Harry', 3),
                (9, 'Paul', 3),
                (10, 'Kunal', 4),
                (11, 'Pranav', 5)""", """
                 emp_id | manager_id | emp_name | level | weight
                -------------------------------------------------
                      1 |            | Onkar|         0 | 1
                      2 |          1 | Isaac|         1 | 1
                      3 |          1 | Jack|          1 | 1
                      4 |          1 | Aditya|        1 | 1
                      5 |          1 | Albert|        1 | 1
                      6 |          2 | Alex|          2 | 1
                      7 |          2 | Brian|         2 | 1
                      8 |          3 | Harry|         2 | 1
                      9 |          3 | Paul|          2 | 1
                     10 |          4 | Kunal|         2 | 1
                     11 |          5 | Pranav|        2 | 1""");
    }

    @Test
    public void issue4926() {
        var ccs = this.getCCS("""
                declare recursive view state(
                    id varchar not null,
                    version bigint not null
                );
                
                create table action(
                    id varchar not null,
                    version bigint not null
                ) with ('materialized' = 'true');
                
                create local view next_state(id, version) as
                select action.id as id, action.version as version from state
                join action on action.id = state.id and action.version = state.version + 1;
                
                create materialized view state as
                select id, 0 as version from action where version = 0 and not exists (select 1 from state where id = state.id)
                union
                select * from next_state
                union
                select * from state where not exists (select 1 from next_state where id = state.id);""");
        // We are checking that recursion actually terminates on an empty input
        ccs.step("", """
                 v | weight
                ------------""");
    }

    @Test
    public void issue7946LeftJoinEmpty() {
        // Only a LEFT JOIN with an empty left side reads p1 and p2, so the
        // recursive circuits become dead after PropagateEmptySources
        String sql = """
                CREATE TABLE t(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW p1(src BIGINT, dst BIGINT);
                CREATE LOCAL VIEW p1 AS SELECT src, dst FROM t UNION SELECT p1.src, t.dst FROM p1 JOIN t ON t.src = p1.dst;
                DECLARE RECURSIVE VIEW p2(src BIGINT, dst BIGINT);
                CREATE LOCAL VIEW p2 AS SELECT src, dst FROM t UNION SELECT p2.src, t.dst FROM p2 JOIN t ON t.src = p2.dst;
                CREATE LOCAL VIEW empty_left AS
                SELECT CAST(NULL AS BIGINT) AS id FROM (VALUES (1)) AS one(x) WHERE FALSE;
                CREATE MATERIALIZED VIEW o AS
                SELECT l.id, r.dst FROM empty_left AS l LEFT JOIN p1 AS r ON l.id = r.src
                UNION ALL
                SELECT l.id, r.dst FROM empty_left AS l LEFT JOIN p2 AS r ON l.id = r.src
                UNION ALL
                SELECT src, dst FROM t;""";
        var ccs = this.getCCS(sql);
        ccs.visit(new CircuitVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPNestedOperator operator) {
                Assert.fail("Unexpected recursive circuit " + operator);
            }
        });
        // Results validated using postgres:
        // WITH RECURSIVE t(src, dst) AS (VALUES (1, 2)),
        //   p1(src, dst) AS (SELECT src, dst FROM t UNION SELECT p1.src, t.dst FROM p1 JOIN t ON t.src = p1.dst),
        //   p2(src, dst) AS (SELECT src, dst FROM t UNION SELECT p2.src, t.dst FROM p2 JOIN t ON t.src = p2.dst),
        //   empty_left(id) AS (SELECT CAST(NULL AS BIGINT) FROM (VALUES (1)) AS one(x) WHERE FALSE)
        // SELECT l.id, r.dst FROM empty_left AS l LEFT JOIN p1 AS r ON l.id = r.src
        // UNION ALL SELECT l.id, r.dst FROM empty_left AS l LEFT JOIN p2 AS r ON l.id = r.src
        // UNION ALL SELECT src, dst FROM t;
        ccs.stepWeightOne("INSERT INTO t VALUES(1, 2);", """
                 id | dst
                ----------
                 1  | 2""");
    }

    @Test
    public void localViewReadThroughBackEdge() {
        // Only the declaration of b reads the LOCAL view b, so DeadCode must follow the back edge
        String sql = """
                CREATE TABLE t(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW a(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW b(src BIGINT, dst BIGINT);
                CREATE LOCAL VIEW a AS SELECT src, dst FROM t UNION SELECT b.src, t.dst FROM b JOIN t ON t.src = b.dst;
                CREATE LOCAL VIEW b AS SELECT src, dst FROM a;
                CREATE MATERIALIZED VIEW o AS SELECT * FROM a;""";
        var ccs = this.getCCS(sql);
        // Results validated using postgres, with b written inline in a:
        // WITH RECURSIVE t(src, dst) AS (VALUES (1, 2), (2, 3)),
        //   a(src, dst) AS (SELECT src, dst FROM t
        //     UNION SELECT b.src, t.dst FROM (SELECT src, dst FROM a) AS b JOIN t ON t.src = b.dst)
        // SELECT * FROM a ORDER BY src, dst;
        ccs.stepWeightOne("INSERT INTO t VALUES(1, 2), (2, 3)", """
                 src | dst
                -----------
                 1   | 2
                 2   | 3
                 1   | 3""");
    }

    @Test
    public void sharedRecursiveOutputs() {
        // The outputs a and b of the recursive circuit become one stream, so CSE merges them
        String sql = """
                CREATE TABLE t(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW x(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW a(src BIGINT, dst BIGINT);
                DECLARE RECURSIVE VIEW b(src BIGINT, dst BIGINT);
                CREATE VIEW a AS SELECT src, dst FROM x;
                CREATE VIEW b AS SELECT src, dst FROM x;
                CREATE VIEW x AS SELECT src, dst FROM t
                UNION SELECT a.src, t.dst FROM a JOIN t ON t.src = a.dst
                UNION SELECT * FROM b;""";
        var ccs = this.getCCS(sql);
        // Results validated using DuckDB, with a and b written inline in x:
        // WITH RECURSIVE t(src, dst) AS (VALUES (1, 2), (2, 3)),
        //   x(src, dst) AS (SELECT src, dst FROM t
        //     UNION (SELECT a.src, t.dst FROM (SELECT src, dst FROM x) AS a JOIN t ON t.src = a.dst
        //            UNION SELECT * FROM (SELECT src, dst FROM x) AS b))
        // SELECT src, dst, count(*) AS weight FROM x GROUP BY src, dst ORDER BY src, dst;
        String closure = """
                 src | dst | weight
                --------------------
                 1   | 2   | 1
                 2   | 3   | 1
                 1   | 3   | 1""";
        ccs.stepMultiView("INSERT INTO t VALUES(1, 2), (2, 3)",
                Map.of("a", closure, "b", closure, "x", closure));
    }

    /** EXCEPT inside a recursive view.  Validated on Postgres */
    @Test
    public void recursiveExcept() {
        var ccs = this.getCCS("""
                CREATE TABLE e(s INT, d INT);
                CREATE TABLE blocked(n INT);
                DECLARE RECURSIVE VIEW r(n INT);
                CREATE VIEW r AS (SELECT s AS n FROM e WHERE s = 1) UNION
                   (SELECT e.d FROM e JOIN r ON e.s = r.n EXCEPT SELECT n FROM blocked);
                CREATE VIEW q AS SELECT 10 / (n - 3) AS q FROM r;""");
        ccs.stepMultiView("""
                INSERT INTO e VALUES (1, 2), (2, 3), (3, 4);
                INSERT INTO blocked VALUES (3);""", Map.of("r", """
                 n | weight
                ------------
                 1 | 1
                 2 | 1""", "q", """
                 q   | weight
                --------------
                 -5  | 1
                 -10 | 1"""));
        ccs.stepMultiView("""
                REMOVE FROM blocked VALUES (3);
                INSERT INTO blocked VALUES (2);""", Map.of("r", """
                 n | weight
                ------------
                 2 | -1""", "q", """
                 q   | weight
                --------------
                 -10 | -1"""));
    }
}
