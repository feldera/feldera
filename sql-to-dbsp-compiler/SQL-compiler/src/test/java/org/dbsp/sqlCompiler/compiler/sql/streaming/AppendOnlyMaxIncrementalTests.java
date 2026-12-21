package org.dbsp.sqlCompiler.compiler.sql.streaming;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateZeroOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.circuit.operator.IJoin;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.sql.StreamingTestBase;
import org.dbsp.sqlCompiler.compiler.sql.tools.CountGCOperators;
import org.dbsp.sqlCompiler.compiler.sql.tools.DifferentialTester;
import org.dbsp.sqlCompiler.compiler.sql.tools.TablePair;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.FindUnboundedState;
import org.dbsp.sqlCompiler.compiler.visitors.outer.MergeSums;
import org.dbsp.sqlCompiler.compiler.visitors.outer.temporal.ImplementVirtualClocks;
import org.dbsp.util.Linq;
import org.junit.Assert;
import org.junit.Test;

import javax.annotation.Nullable;
import java.time.LocalDateTime;
import java.util.ArrayList;

import java.util.List;
import java.util.Map;

/** Views that compare a column with the MAX of a column of an append-only table.
 *
 * <p>The expected outputs are validated on Postgres.  For each step, Postgres evaluates the query
 * of each view over the rows that the tables hold after the step, written as inline VALUES, with
 * the local views written as subqueries.  A row that a table drops as late is not in the VALUES.
 * The expected change of a view in a step is the difference between the contents of the view
 * after the step and after the previous step. */
public class AppendOnlyMaxIncrementalTests extends StreamingTestBase {
    /** Checks the outputs of a program that computes a feature of a card, the sum of the amounts
     * of the transactions of the preceding 24 hours, at two kinds of reference times: each row of
     * REFERENCE_POINTS, and the latest arrival time of a transaction.  One query text gives both
     * views.  The program splits the rows of REFERENCE_POINTS into two views: the rows that a
     * later transaction can still change, and the rows that are final.  FEATURE_NOW_SIMPLE,
     * FEATURE_PENDING and FEATURE_FINAL compare a column with a MAX of TX. */
    @Test
    public void issue8388() {
        // The feature, written once.  The first %s is the tick source: a relation with a column
        // as_of.  The second %s is a WHERE clause that selects the card of a tick, or is empty.
        String feature = """
                SELECT t.card_id, r.as_of,
                       -- Over all transactions of the window
                       SUM(t.amount) AS amount_24h,
                       -- Over the transactions that had arrived at the reference time
                       SUM(CASE WHEN t.arrived_at <= r.as_of THEN t.amount ELSE 0 END) AS amount_24h_as_served
                FROM %s r
                JOIN tx t
                  ON t.ts >  r.as_of - INTERVAL 24 HOUR
                 AND t.ts <= r.as_of
                %s
                GROUP BY t.card_id, r.as_of;
                """;
        var ccs = this.getCCS("""
                -- Transactions
                CREATE TABLE tx (
                    card_id    VARCHAR NOT NULL,
                    -- Event time
                    ts         TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR,
                    -- Arrival time: the position of the row in the log
                    arrived_at TIMESTAMP NOT NULL,
                    amount     DECIMAL(38, 9)
                ) WITH ('append_only' = 'true');

                -- The ticks of the user, in as_of order
                CREATE TABLE reference_points (
                    card_id VARCHAR NOT NULL,
                    as_of   TIMESTAMP NOT NULL LATENESS INTERVAL 0 SECONDS,
                    PRIMARY KEY (card_id, as_of)
                ) WITH ('append_only' = 'true');

                -- The latest arrival time: a tick source with one row
                CREATE LOCAL VIEW arrival_clock AS
                SELECT MAX(arrived_at) AS as_of FROM tx;

                -- The waterline of tx.ts: no later row can have a smaller ts
                CREATE LOCAL VIEW ts_waterline AS
                SELECT MAX(ts) - INTERVAL 1 HOUR AS final_before FROM tx;

                -- The feature at each tick of the user, for the card of the tick
                CREATE LOCAL VIEW feature_at AS
                """ + feature.formatted("reference_points", "WHERE t.card_id = r.card_id") + """

                -- Real-time: the feature of each card at the latest arrival time
                CREATE VIEW feature_now AS
                """ + feature.formatted("arrival_clock", "") + """

                -- Real-time: the feature of each card, without the reference time
                CREATE VIEW feature_now_simple AS
                SELECT t.card_id, SUM(t.amount) AS amount_24h
                FROM arrival_clock r
                JOIN tx t
                  ON t.ts >  r.as_of - INTERVAL 24 HOUR
                 AND t.ts <= r.as_of
                GROUP BY t.card_id;

                -- Real-time: the ticks whose values can still change
                CREATE VIEW feature_pending AS
                SELECT f.*
                FROM feature_at f
                JOIN ts_waterline w ON f.as_of >= w.final_before;

                -- Batch: the ticks whose values are final
                CREATE VIEW feature_final AS
                SELECT f.*
                FROM feature_at f
                JOIN ts_waterline w ON f.as_of < w.final_before;""").withStringTrim();
        // Validated on Postgres, without the row of step 5, which TX drops as late
        String none = """
                 card_id | as_of | amount_24h | amount_24h_as_served | weight
                --------------------------------------------------------------""";
        String noneSimple = """
                 card_id | amount_24h | weight
                ------------------------------""";
        // Transactions only: no tick yet
        ccs.stepMultiView("""
                INSERT INTO tx VALUES
                    ('a', '2026-01-01 10:00:00', '2026-01-01 10:00:05', 10),
                    ('a', '2026-01-01 11:00:00', '2026-01-01 11:00:05', 20),
                    ('b', '2026-01-01 11:30:00', '2026-01-01 11:30:05', 5);""", Map.of(
                "feature_now", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:30:05 | 30         | 30                   | 1
                 b       | 2026-01-01 11:30:05 | 5          | 5                    | 1""",
                "feature_now_simple", """
                 card_id | amount_24h | weight
                ------------------------------
                 a       | 30         | 1
                 b       | 5          | 1""",
                "feature_pending", none,
                "feature_final", none));
        // A tick after the waterline of ts, which is 10:30
        ccs.stepMultiView("INSERT INTO reference_points VALUES ('a', '2026-01-01 11:10:00');", Map.of(
                "feature_now", none,
                "feature_now_simple", noneSimple,
                "feature_pending", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:10:00 | 30         | 30                   | 1""",
                "feature_final", none));
        // A transaction of the window of the tick that arrives after the tick: at the tick, only
        // the value over all transactions changes.  The latest arrival time moves, so each row
        // of feature_now gets the new reference time.
        ccs.stepMultiView("""
                INSERT INTO tx VALUES ('a', '2026-01-01 11:05:00', '2026-01-01 11:40:00', 7);""", Map.of(
                "feature_now", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:30:05 | 30         | 30                   | -1
                 b       | 2026-01-01 11:30:05 | 5          | 5                    | -1
                 a       | 2026-01-01 11:40:00 | 37         | 37                   | 1
                 b       | 2026-01-01 11:40:00 | 5          | 5                    | 1""",
                "feature_now_simple", """
                 card_id | amount_24h | weight
                ------------------------------
                 a       | 30         | -1
                 a       | 37         | 1""",
                "feature_pending", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:10:00 | 30         | 30                   | -1
                 a       | 2026-01-01 11:10:00 | 37         | 30                   | 1""",
                "feature_final", none));
        // The waterline of ts moves to 11:30: the tick of 'a' becomes final.
        // The new tick of 'b' is after the waterline.
        ccs.stepMultiView("""
                INSERT INTO tx VALUES ('b', '2026-01-01 12:30:00', '2026-01-01 12:30:02', 1);
                INSERT INTO reference_points VALUES ('b', '2026-01-01 12:00:00');""", Map.of(
                "feature_now", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:40:00 | 37         | 37                   | -1
                 b       | 2026-01-01 11:40:00 | 5          | 5                    | -1
                 a       | 2026-01-01 12:30:02 | 37         | 37                   | 1
                 b       | 2026-01-01 12:30:02 | 6          | 6                    | 1""",
                "feature_now_simple", """
                 card_id | amount_24h | weight
                ------------------------------
                 b       | 5          | -1
                 b       | 6          | 1""",
                "feature_pending", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:10:00 | 37         | 30                   | -1
                 b       | 2026-01-01 12:00:00 | 5          | 5                    | 1""",
                "feature_final", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 11:10:00 | 37         | 30                   | 1"""));
        // A transaction of the window of the final tick, behind the waterline of ts:
        // the table drops it, so no view changes
        ccs.stepMultiView("""
                INSERT INTO tx VALUES ('a', '2026-01-01 11:08:00', '2026-01-01 12:40:00', 100);""", Map.of(
                "feature_now", none,
                "feature_now_simple", noneSimple,
                "feature_pending", none,
                "feature_final", none));
        // The latest arrival time moves by a day: the first transaction of 'a' leaves the window.
        // The waterline of ts passes the tick of 'b'.
        ccs.stepMultiView("""
                INSERT INTO tx VALUES ('b', '2026-01-02 10:30:00', '2026-01-02 10:30:01', 2);""", Map.of(
                "feature_now", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 a       | 2026-01-01 12:30:02 | 37         | 37                   | -1
                 b       | 2026-01-01 12:30:02 | 6          | 6                    | -1
                 a       | 2026-01-02 10:30:01 | 27         | 27                   | 1
                 b       | 2026-01-02 10:30:01 | 8          | 8                    | 1""",
                "feature_now_simple", """
                 card_id | amount_24h | weight
                ------------------------------
                 a       | 37         | -1
                 b       | 6          | -1
                 a       | 27         | 1
                 b       | 8          | 1""",
                "feature_pending", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 b       | 2026-01-01 12:00:00 | 5          | 5                    | -1""",
                "feature_final", """
                 card_id | as_of               | amount_24h | amount_24h_as_served | weight
                ----------------------------------------------------------------------------
                 b       | 2026-01-01 12:00:00 | 5          | 5                    | 1"""));
    }

    /** The MAX of an empty table is NULL: the views are empty, also for the row with the least
     * key.  The views follow the MAX when it gets a value and when it grows.  V has a lower
     * and an upper bound; W has an upper bound only. */
    @Test
    public void issue8388EmptyClock() {
        var ccs = this.getCCS("""
                CREATE TABLE seq (n INT) WITH ('append_only' = 'true');
                CREATE TABLE data (k INT, v VARCHAR);
                CREATE VIEW v AS
                SELECT d.k, d.v
                FROM data d JOIN (SELECT MAX(n) AS m FROM seq) c
                  ON d.k >= c.m - 10 AND d.k <= c.m;
                CREATE VIEW w AS
                SELECT d.k, d.v
                FROM data d JOIN (SELECT MAX(n) AS m FROM seq) c
                  ON d.k < c.m - 10;""").withStringTrim();
        // Validated on Postgres
        String none = """
                 k | v | weight
                ----------------""";
        ccs.stepMultiView(
                "INSERT INTO data VALUES (-2147483648, 'min'), (NULL, 'null'), (5, 'five'), (20, 'twenty');",
                Map.of("v", none, "w", none));
        // The MAX of NULL values is NULL
        ccs.stepMultiView("INSERT INTO seq VALUES (NULL);", Map.of("v", none, "w", none));
        ccs.stepMultiView("INSERT INTO seq VALUES (12);", Map.of(
                "v", """
                 k | v    | weight
                -------------------
                 5 | five | 1""",
                "w", """
                 k           | v   | weight
                ----------------------------
                 -2147483648 | min | 1"""));
        ccs.stepMultiView("INSERT INTO seq VALUES (25);", Map.of(
                "v", """
                 k  | v      | weight
                ----------------------
                 5  | five   | -1
                 20 | twenty | 1""",
                "w", """
                 k | v    | weight
                -------------------
                 5 | five | 1"""));
        ccs.stepMultiView("INSERT INTO data VALUES (22, 'late'), (3, 'old');", Map.of(
                "v", """
                 k  | v    | weight
                --------------------
                 22 | late | 1""",
                "w", """
                 k | v   | weight
                ------------------
                 3 | old | 1"""));
        ccs.stepMultiView("REMOVE FROM data VALUES (20, 'twenty');", Map.of(
                "v", """
                 k  | v      | weight
                ----------------------
                 20 | twenty | -1""",
                "w", none));
        ccs.stepMultiView("REMOVE FROM data VALUES (3, 'old');", Map.of(
                "v", none,
                "w", """
                 k | v   | weight
                ------------------
                 3 | old | -1"""));
    }

    /** A view that holds the value of NOW() is a virtual clock.  V has a lower and an upper
     * bound; W has an upper bound only; U has the virtual clock in its output. */
    @Test
    public void issue8388NowClock() {
        var ccs = this.getCCS("""
                CREATE TABLE data (id INT, ts TIMESTAMP);
                CREATE LOCAL VIEW clock AS SELECT NOW() AS t;
                CREATE VIEW v AS
                SELECT d.id FROM data d JOIN clock c
                  ON d.ts > c.t - INTERVAL 1 HOUR AND d.ts <= c.t;
                CREATE VIEW w AS
                SELECT d.id FROM data d JOIN clock c
                  ON d.ts < c.t - INTERVAL 1 HOUR;
                CREATE VIEW u AS
                SELECT d.id, c.t FROM data d JOIN clock c
                  ON d.ts > c.t - INTERVAL 1 HOUR AND d.ts <= c.t;""");
        // Validated on Postgres, with the latest value of NOW() as a relation with one row
        String none = """
                 id | weight
                -------------""";
        String noneU = """
                 id | t | weight
                -----------------""";
        ccs.stepMultiView("""
                INSERT INTO data VALUES
                    (1, '2026-01-01 10:00:00'), (2, '2026-01-01 10:30:00'),
                    (3, '2026-01-01 11:30:00'), (4, NULL);""", Map.of("v", none, "w", none, "u", noneU));
        ccs.stepMultiView("INSERT INTO now VALUES ('2026-01-01 11:00:00');", Map.of(
                "v", """
                 id | weight
                -------------
                 2  | 1""",
                "w", none,
                "u", """
                 id | t                   | weight
                -----------------------------------
                 2  | 2026-01-01 11:00:00 | 1"""));
        ccs.stepMultiView("INSERT INTO now VALUES ('2026-01-01 12:00:00');", Map.of(
                "v", """
                 id | weight
                -------------
                 2  | -1
                 3  | 1""",
                "w", """
                 id | weight
                -------------
                 1  | 1
                 2  | 1""",
                "u", """
                 id | t                   | weight
                -----------------------------------
                 2  | 2026-01-01 11:00:00 | -1
                 3  | 2026-01-01 12:00:00 | 1"""));
        ccs.stepMultiView("INSERT INTO data VALUES (5, '2026-01-01 11:45:00'), (6, '2026-01-01 09:00:00');", Map.of(
                "v", """
                 id | weight
                -------------
                 5  | 1""",
                "w", """
                 id | weight
                -------------
                 6  | 1""",
                "u", """
                 id | t                   | weight
                -----------------------------------
                 5  | 2026-01-01 12:00:00 | 1"""));
        ccs.stepMultiView("REMOVE FROM data VALUES (3, '2026-01-01 11:30:00');", Map.of(
                "v", """
                 id | weight
                -------------
                 3  | -1""",
                "w", none,
                "u", """
                 id | t                   | weight
                -----------------------------------
                 3  | 2026-01-01 12:00:00 | -1"""));
        ccs.stepMultiView("INSERT INTO now VALUES ('2026-01-01 13:00:00');", Map.of(
                "v", """
                 id | weight
                -------------
                 5  | -1""",
                "w", """
                 id | weight
                -------------
                 5  | 1""",
                "u", """
                 id | t                   | weight
                -----------------------------------
                 5  | 2026-01-01 12:00:00 | -1"""));
    }

    /** A virtual clock that is the join of two virtual clocks: one bound of the window from each
     * clock.  The view is empty while one clock is NULL. */
    @Test
    public void issue8388JoinOfTwoClocks() {
        String sql = """
                CREATE TABLE events (ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE TABLE events2 (ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE TABLE data (id INT, ts TIMESTAMP);
                CREATE LOCAL VIEW clock AS
                SELECT a.t, b.t2
                FROM (SELECT MAX(ts) AS t FROM events) a CROSS JOIN (SELECT MAX(ts) AS t2 FROM events2) b;
                CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t AND d.ts < c.t2;""";
        var cc = this.getCC(sql);
        Count count = new Count(cc.compiler);
        cc.visit(count);
        Assert.assertEquals(1, count.windows);

        var ccs = this.getCCS(sql);
        // Validated on Postgres
        String none = """
                 id | weight
                -------------""";
        ccs.step("INSERT INTO data VALUES (1, '2026-01-01 10:00:00'), (2, '2026-01-01 12:00:00');", none);
        ccs.step("INSERT INTO events VALUES ('2026-01-01 09:00:00');", none);
        ccs.step("INSERT INTO events2 VALUES ('2026-01-01 11:00:00');", """
                 id | weight
                -------------
                 1  | 1""");
        ccs.step("INSERT INTO events VALUES ('2026-01-01 11:00:00');", """
                 id | weight
                -------------
                 1  | -1""");
        ccs.step("INSERT INTO events2 VALUES ('2026-01-01 13:00:00');", """
                 id | weight
                -------------
                 2  | 1""");
    }

    /** A filter with an upper bound only over an integer clock.  A value that is smaller than the
     * MAX does not move the bound; a row with a NULL key is never in the view. */
    @Test
    public void issue8388UpperBoundOnly() {
        var ccs = this.getCCS("""
                CREATE TABLE events (n INT NOT NULL) WITH ('append_only' = 'true');
                CREATE TABLE data (id INT, k INT);
                CREATE LOCAL VIEW clock AS SELECT MAX(n) AS c FROM events;
                CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.k <= c.c - 5;""");
        // Validated on Postgres
        String none = """
                 id | weight
                -------------""";
        ccs.step("INSERT INTO data VALUES (1, 0), (2, 10), (3, NULL);", none);
        ccs.step("INSERT INTO events VALUES (5);", """
                 id | weight
                -------------
                 1  | 1""");
        ccs.step("INSERT INTO events VALUES (3);", none);
        ccs.step("INSERT INTO events VALUES (15);", """
                 id | weight
                -------------
                 2  | 1""");
        ccs.step("REMOVE FROM data VALUES (1, 0);", """
                 id | weight
                -------------
                 1  | -1""");
    }

    /** An aggregate grouped by the column that a MAX bounds from below.  The bound is NULL while
     * the MAX is NULL, and the aggregate uses the bound as the waterline of its group key. */
    @Test
    public void issue8388GroupByBoundedColumn() {
        String sql = """
                CREATE TABLE seq (n INT) WITH ('append_only' = 'true');
                CREATE TABLE data (k INT NOT NULL);
                CREATE VIEW v AS
                SELECT d.k, COUNT(*) AS c
                FROM data d JOIN (SELECT MAX(n) AS m FROM seq) q
                  ON d.k >= q.m - 10
                GROUP BY d.k;""";
        var cc = this.getCC(sql);
        CountGCOperators operators = new CountGCOperators(cc.compiler);
        cc.visit(operators);
        // The window, and a RetainKeys for the aggregate
        Assert.assertEquals("KW", operators.kinds());

        var ccs = this.getCCS(sql);
        // Validated on Postgres
        String none = """
                 k | c | weight
                ----------------""";
        ccs.step("INSERT INTO data VALUES (5), (5), (20), (30);", none);
        ccs.step("INSERT INTO seq VALUES (12);", """
                 k  | c | weight
                -----------------
                 5  | 2 | 1
                 20 | 1 | 1
                 30 | 1 | 1""");
        ccs.step("INSERT INTO seq VALUES (25);", """
                 k | c | weight
                ----------------
                 5 | 2 | -1""");
        // The row with 5 is below the bound
        ccs.step("INSERT INTO data VALUES (22), (5);", """
                 k  | c | weight
                -----------------
                 22 | 1 | 1""");
        ccs.step("INSERT INTO data VALUES (20);", """
                 k  | c | weight
                -----------------
                 20 | 1 | -1
                 20 | 2 | 1""");
        ccs.step("INSERT INTO seq VALUES (40);", """
                 k  | c | weight
                -----------------
                 20 | 2 | -1
                 22 | 1 | -1""");
        ccs.step("INSERT INTO data VALUES (30), (31);", """
                 k  | c | weight
                -----------------
                 30 | 1 | -1
                 30 | 2 | 1
                 31 | 1 | 1""");
    }

    /** A view that reads a virtual clock: a view CLOCK with one row.
     * @param name  Name of the shape.
     * @param clock Query of the view CLOCK.
     * @param views The views that read CLOCK. */
    record Shape(String name, String clock, String views) {
        String sql() {
            return """
                    CREATE TABLE events (ts TIMESTAMP NOT NULL, ts2 TIMESTAMP, k INT, n INT NOT NULL, m INT NOT NULL)
                      WITH ('append_only' = 'true');
                    CREATE TABLE mutable (ts TIMESTAMP NOT NULL);
                    CREATE TABLE data (id INT, ts TIMESTAMP, x INT);
                    CREATE LOCAL VIEW clock AS\s""" + this.clock + ";\n" + this.views;
        }
    }

    static final String MAX = "SELECT MAX(ts) AS t FROM events";
    static final String X_ABOVE_CLOCK = "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.x >= c.t;";

    static final List<Shape> SHAPES = List.of(
            new Shape("max", MAX,
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts > c.t - INTERVAL 1 HOUR AND d.ts <= c.t;"),
            new Shape("max_minus", "SELECT MAX(ts) - INTERVAL 1 HOUR AS t FROM events",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"),
            // The virtual clock is the value of NOW().  The join that stays makes the row of
            // CLOCK from a constant row and the row of NOW().
            new Shape("now", "SELECT NOW() AS t",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts > c.t - INTERVAL 1 HOUR AND d.ts <= c.t;"),
            new Shape("upper", MAX,
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts < c.t;"),
            new Shape("subquery", MAX,
                    "CREATE VIEW v AS SELECT id FROM data WHERE ts >= (SELECT MAX(ts) FROM events);"),
            new Shape("data_condition", MAX,
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t AND d.x > 5;"),
            new Shape("two_columns", "SELECT MAX(ts) AS t, MAX(ts2) AS t2 FROM events",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t AND d.ts <= c.t2;"),
            new Shape("two_filters", MAX, """
                    CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;
                    CREATE VIEW w AS SELECT d.id FROM data d JOIN clock c ON d.ts < c.t;"""),
            // W reads the virtual clock: a join of the rows that the window keeps with the
            // virtual clock gives the rows of W
            new Shape("two_readers", MAX, """
                    CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;
                    CREATE VIEW w AS SELECT d.id, c.t FROM data d JOIN clock c ON d.ts >= c.t;"""),
            // V reads the MAX and W reads the COUNT; a map is between the join and each filter
            new Shape("max_and_count", "SELECT MAX(ts) AS t, COUNT(*) AS n FROM events", """
                    CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;
                    CREATE VIEW w AS SELECT d.id FROM data d JOIN clock c ON d.id >= c.n;"""),
            // The join reads the rows that the window keeps
            new Shape("clock_in_output", MAX,
                    "CREATE VIEW v AS SELECT d.id, c.t FROM data d JOIN clock c ON d.ts >= c.t;"),
            // A MIN decreases
            new Shape("min", "SELECT MIN(ts) AS t FROM events",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"),
            // The MAX of a table with deletions decreases
            new Shape("not_append_only", "SELECT MAX(ts) AS t FROM mutable",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"),
            // The bound decreases when the MAX gets its first value
            new Shape("coalesce", "SELECT COALESCE(MAX(ts), TIMESTAMP '2020-01-01 00:00:00') AS t FROM events",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"),
            // Functions of MAX values that can decrease
            new Shape("max_minus_max", "SELECT MAX(n) - MAX(m) AS t FROM events", X_ABOVE_CLOCK),
            new Shape("negated_max", "SELECT -MAX(n) AS t FROM events", X_ABOVE_CLOCK),
            new Shape("negative_factor", "SELECT MAX(n) * -2 AS t FROM events", X_ABOVE_CLOCK),
            new Shape("greatest_falling", "SELECT GREATEST(MAX(n), 100 - MAX(m)) AS t FROM events", X_ABOVE_CLOCK),
            new Shape("greatest_min", "SELECT GREATEST(MAX(n), MIN(m)) AS t FROM events", X_ABOVE_CLOCK),
            new Shape("case", "SELECT CASE WHEN MAX(m) > 5 THEN 0 ELSE MAX(n) END AS t FROM events", X_ABOVE_CLOCK),
            // The compiler does not know that the function is NULL for a NULL argument
            new Shape("function_of_max", MAX,
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= FLOOR(c.t TO DAY);"),
            // One row for each group
            new Shape("grouped", "SELECT MAX(ts) AS t FROM events GROUP BY k",
                    "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"),
            // The readers of a view with LATENESS do not receive the late rows
            new Shape("lateness", MAX, """
                    LATENESS clock.t INTERVAL 0 SECONDS;
                    CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;"""));

    /** For each shape: the number of window operators and of join operators, and whether the
     * compiler reports no unbounded state. */
    static final String EXPECTED_PLANS = """
            shape            | windows | joins | bounded
            max              | 1       | 0     | yes
            max_minus        | 1       | 0     | yes
            now              | 1       | 1     | yes
            upper            | 1       | 0     | yes
            subquery         | 1       | 0     | yes
            data_condition   | 1       | 0     | yes
            two_columns      | 1       | 0     | yes
            two_filters      | 2       | 0     | yes
            two_readers      | 1       | 1     | yes
            max_and_count    | 1       | 1     | no
            clock_in_output  | 1       | 1     | yes
            min              | 0       | 1     | no
            not_append_only  | 0       | 1     | no
            coalesce         | 0       | 1     | no
            max_minus_max    | 0       | 1     | no
            negated_max      | 0       | 1     | no
            negative_factor  | 0       | 1     | no
            greatest_falling | 0       | 1     | no
            greatest_min     | 0       | 1     | no
            case             | 0       | 1     | no
            function_of_max  | 0       | 1     | no
            grouped          | 0       | 1     | no
            lateness         | 0       | 1     | no
            """;

    /** Counts the operators of a circuit. */
    static class Count extends CircuitVisitor {
        int windows = 0;
        int joins = 0;
        int noops = 0;
        int views = 0;

        Count(DBSPCompiler compiler) {
            super(compiler);
        }

        @Override
        public void postorder(DBSPOperator node) {
            if (node.is(DBSPWindowOperator.class))
                this.windows++;
            if (node.is(IJoin.class))
                this.joins++;
            if (node.is(DBSPNoopOperator.class))
                this.noops++;
            if (node.is(DBSPViewOperator.class))
                this.views++;
        }
    }

    /** A window replaces the join with the MAX of an append-only table exactly in the shapes
     * where the MAX never decreases and the readers do not read it. */
    @Test
    public void issue8388Plans() {
        StringBuilder actual = new StringBuilder("shape            | windows | joins | bounded\n");
        for (Shape shape : SHAPES) {
            var cc = this.getCC(shape.sql());
            Count count = new Count(cc.compiler);
            cc.visit(count);
            boolean bounded = true;
            for (CompilerMessages.Message message : cc.compiler.messages.messages)
                if (message.warning && message.errorType.equals(FindUnboundedState.WARNING))
                    bounded = false;
            actual.append(String.format("%-16s | %-7d | %-5d | %s\n",
                    shape.name, count.windows, count.joins, bounded ? "yes" : "no"));
        }
        Assert.assertEquals(EXPECTED_PLANS, actual.toString());
    }

    /** A view with ORDER BY has an aggregate whose value is an array, not a tuple.  The test
     * options drop ORDER BY, so this test keeps it. */
    @Test
    public void issue8388OrderBy() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.ignoreOrderBy = false;
        compiler.submitStatementsForCompilation("""
                CREATE TABLE events (ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                CREATE TABLE data (id INT, ts TIMESTAMP);
                CREATE LOCAL VIEW clock AS SELECT MAX(ts) AS t FROM events;
                CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t ORDER BY d.id;""");
        Count count = new Count(compiler);
        count.apply(getCircuit(compiler));
        Assert.assertEquals(1, count.windows);
    }

    /** Adds a Noop after each operator of the kinds that the pass matches. */
    static class InsertNoops extends CircuitCloneVisitor {
        InsertNoops(DBSPCompiler compiler) {
            super(compiler, false);
        }

        @Override
        public void replace(DBSPSimpleOperator operator) {
            boolean matched = operator.is(DBSPMapOperator.class) || operator.is(DBSPMapIndexOperator.class) ||
                    operator.is(DBSPFilterOperator.class) || operator.is(DBSPStreamJoinOperator.class) ||
                    operator.is(DBSPAggregateZeroOperator.class);
            if (!matched || this.visited.contains(operator)) {
                super.replace(operator);
                return;
            }
            this.visited.add(operator);
            List<OutputPort> sources = Linq.map(operator.inputs, this::mapped);
            DBSPSimpleOperator copy = operator.withInputs(sources, false).to(DBSPSimpleOperator.class);
            this.addOperator(copy);
            this.map(operator, new DBSPNoopOperator(operator.getRelNode(), copy.outputPort()));
        }
    }

    /** Programs where a view is between two operators of the shape that the pass matches.
     * The view CLOCK holds a virtual clock. */
    static final Map<String, String> VIEWS_ON_PATH = Map.of(
            // Between the aggregate and the join
            "clock_to_join",
            "CREATE VIEW v AS SELECT d.id FROM data d JOIN clock c ON d.ts >= c.t;",
            // Between the join and the filter; J keeps the join
            "join_to_filter", """
                    CREATE VIEW j AS SELECT d.id, d.ts, c.t FROM data d CROSS JOIN clock c;
                    CREATE VIEW v AS SELECT id FROM j WHERE ts >= t;""",
            // Between the filter and the reader; J keeps the join
            "filter_to_reader", """
                    CREATE VIEW j AS SELECT d.id, c.t FROM data d JOIN clock c ON d.ts >= c.t;
                    CREATE VIEW v AS SELECT id FROM j;""");

    static final String EXPECTED_PLANS_WITH_VIEWS = """
            shape            | windows | joins
            clock_to_join    | 1       | 0
            filter_to_reader | 1       | 1
            join_to_filter   | 1       | 1
            """;

    /** The pass goes through Noops and views.  The optimizer removes them before the pass, so
     * the test runs the pass one more time before {@link MergeSums}, where the circuit still has
     * the views, on a circuit with added Noops.  The test counts the operators before and after
     * that run. */
    @Test
    public void issue8388NoopsAndViews() {
        StringBuilder actual = new StringBuilder("shape            | windows | joins\n");
        for (String name : VIEWS_ON_PATH.keySet().stream().sorted().toList()) {
            DBSPCompiler compiler = this.testCompiler();
            Count before = new Count(compiler);
            Count after = new Count(compiler);
            compiler.optimizerHook = optimizer -> {
                optimizer.insertBefore(MergeSums.class, new InsertNoops(compiler));
                optimizer.insertBefore(MergeSums.class, before);
                optimizer.insertBefore(MergeSums.class, new ImplementVirtualClocks(compiler));
                optimizer.insertBefore(MergeSums.class, after);
            };
            compiler.submitStatementsForCompilation("""
                    CREATE TABLE events (ts TIMESTAMP NOT NULL) WITH ('append_only' = 'true');
                    CREATE TABLE data (id INT, ts TIMESTAMP);
                    CREATE VIEW clock AS SELECT MAX(ts) AS t FROM events;
                    """ + VIEWS_ON_PATH.get(name));
            getCircuit(compiler);
            Assert.assertTrue(name, before.noops > 0 && before.views > 0);
            actual.append(String.format("%-16s | %-7d | %d\n", name, after.windows, after.joins));
        }
        Assert.assertEquals(EXPECTED_PLANS_WITH_VIEWS, actual.toString());
    }

    /** A row of table EVENTS: the values that the virtual clocks follow. */
    record Event(@Nullable LocalDateTime ts, @Nullable Integer n) {}

    /** A row of table EVENTS2, for a second virtual clock. */
    record Event2(LocalDateTime t2) {}

    /** A row of table DATA, which the views compare with the virtual clocks. */
    record Data(int id, @Nullable LocalDateTime ts, @Nullable Integer k) {}

    /** The LATE_ tables of EVENTS and EVENTS2 are append-only. */
    static final TablePair<Event> EVENTS = new TablePair<>("EVENTS", true, Event.class, List.of(), true);
    static final TablePair<Event2> EVENTS2 = new TablePair<>("EVENTS2", false, Event2.class, List.of(), true);
    static final TablePair<Data> DATA = new TablePair<>("DATA", true, Data.class, List.of(), false);

    /** The clocks over the tables with prefix {@code prefix}.  Over the LATE_ tables they are
     * virtual clocks; over the PLAIN_ tables, which are not append-only, and over table CLOCK,
     * they are ordinary views. */
    static String clocks(String prefix) {
        String now = prefix.equals("LATE_") ? "SELECT NOW() AS t" : "SELECT t FROM CLOCK";
        return """
                CREATE LOCAL VIEW %1$sMAX_TS AS SELECT MAX(ts) AS t FROM %1$sEVENTS;
                CREATE LOCAL VIEW %1$sMAX_N AS SELECT MAX(n) AS c FROM %1$sEVENTS;
                CREATE LOCAL VIEW %1$sTWO AS
                SELECT a.t, b.t2 FROM %1$sMAX_TS a CROSS JOIN (SELECT MAX(t2) AS t2 FROM %1$sEVENTS2) b;
                CREATE LOCAL VIEW %1$sNOW_CLOCK AS %2$s;
                """.formatted(prefix, now);
    }

    /** A query over the tables with prefix {P}.
     * @param label   Name of the query in view D.
     * @param columns The number of columns of the query. */
    record ClockShape(String label, int columns, String query) {}

    static final List<ClockShape> CLOCK_SHAPES = List.of(
            new ClockShape("max, two bounds", 2,
                    "SELECT d.id, d.ts FROM {P}DATA d JOIN {P}MAX_TS c ON d.ts >= c.t - INTERVAL 1 HOUR AND d.ts <= c.t"),
            new ClockShape("max, lower bound", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}MAX_TS c ON d.ts > c.t - INTERVAL 30 MINUTES"),
            new ClockShape("max, upper bound", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}MAX_TS c ON d.ts < c.t - INTERVAL 1 HOUR"),
            new ClockShape("max in the output", 2,
                    "SELECT d.id, c.t FROM {P}DATA d JOIN {P}MAX_TS c ON d.ts >= c.t - INTERVAL 1 HOUR AND d.ts <= c.t"),
            new ClockShape("max, aggregate", 3,
                    "SELECT d.k, COUNT(*), SUM(d.id) FROM {P}DATA d JOIN {P}MAX_TS c " +
                            "ON d.ts > c.t - INTERVAL 2 HOURS AND d.ts <= c.t GROUP BY d.k"),
            new ClockShape("integer max, upper bound", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}MAX_N c ON d.k <= c.c - 5"),
            new ClockShape("two clocks", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}TWO c ON d.ts >= c.t AND d.ts < c.t2"),
            new ClockShape("now, two bounds", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}NOW_CLOCK c ON d.ts >= c.t - INTERVAL 1 HOUR AND d.ts <= c.t"),
            new ClockShape("now, upper bound", 1,
                    "SELECT d.id FROM {P}DATA d JOIN {P}NOW_CLOCK c ON d.ts < c.t - INTERVAL 1 HOUR"),
            new ClockShape("now in the output", 2,
                    "SELECT d.id, c.t FROM {P}DATA d JOIN {P}NOW_CLOCK c ON d.ts >= c.t - INTERVAL 1 HOUR"));

    /** The columns of views LATE_ALL and PLAIN_ALL: the label of the shape, and its columns. */
    static final List<String> CLOCK_COLUMNS = List.of("e", "c1", "c2", "c3");

    /** The branches of view ALL over the tables with prefix {@code prefix}: each shape, labeled,
     * with its columns cast to VARCHAR and padded with NULL to {@link #CLOCK_COLUMNS}. */
    static List<String> clockBranches(String prefix) {
        List<String> result = new ArrayList<>();
        for (ClockShape shape : CLOCK_SHAPES) {
            List<String> names = new ArrayList<>();
            List<String> values = new ArrayList<>();
            for (int i = 1; i < CLOCK_COLUMNS.size(); i++) {
                String column = CLOCK_COLUMNS.get(i);
                if (i <= shape.columns) {
                    names.add(column);
                    values.add("CAST(q." + column + " AS VARCHAR) AS " + column);
                } else {
                    values.add("CAST(NULL AS VARCHAR) AS " + column);
                }
            }
            result.add("SELECT '" + shape.label + "' AS e, " + String.join(", ", values) + " FROM (" +
                    shape.query.replace("{P}", prefix) + ") AS q(" + String.join(", ", names) + ")");
        }
        return result;
    }

    /** The time {@code minutes} after 2026-01-01 10:00. */
    static LocalDateTime minute(int minutes) {
        return LocalDateTime.of(2026, 1, 1, 10, 0, 0).plusMinutes(minutes);
    }

    /** Each shape gives the same output when its clock reads append-only tables or NOW() as when
     * it reads tables that are not append-only or table CLOCK, where no view is a virtual clock.
     * The circuit compacts after each step, so the windows free their state. */
    @Test
    public void issue8388SameOutputWithoutAppendOnly() {
        List<TablePair<?>> pairs = List.of(EVENTS, EVENTS2, DATA);
        StringBuilder sql = new StringBuilder(DifferentialTester.CLOCK);
        for (TablePair<?> pair : pairs) {
            sql.append(pair.create("LATE_", true));
            sql.append(pair.create("PLAIN_", false));
        }
        for (String prefix : TablePair.PREFIXES)
            sql.append(clocks(prefix))
                    .append("CREATE LOCAL VIEW ").append(prefix).append("ALL AS ")
                    .append(String.join("\nUNION ALL ", clockBranches(prefix))).append(";\n");
        sql.append(DifferentialTester.differenceView(CLOCK_COLUMNS));
        var tester = new DifferentialTester(this.getCCS(sql.toString()), pairs, CLOCK_COLUMNS);

        // Rows before any clock has a value, and an event without values
        tester.insert(new Data(1, minute(-90), 0), new Data(2, minute(-60), 3), new Data(3, minute(-30), 10),
                new Data(4, minute(0), 12), new Data(5, minute(30), null), new Data(6, null, 4),
                new Data(7, minute(90), 20), new Event(null, null));
        // 10:00: the first values of NOW() and of the clocks over EVENTS
        tester.setNow(minute(0));
        tester.insert(new Event(minute(0), 5));
        // The first value of the clock over EVENTS2
        tester.insert(new Event2(minute(45)));
        // An event that does not move the clocks, and a row in the windows
        tester.insert(new Event(minute(-20), 3), new Data(8, minute(-10), 1));
        // 11:00: all clocks move; deletes of rows in the windows and above them
        tester.setNow(minute(60));
        tester.insert(new Event(minute(60), 15));
        tester.delete(new Data(3, minute(-30), 10), new Data(5, minute(30), null));
        // A row far below the lower bounds, and a row at the time of the clocks
        tester.insert(new Data(9, minute(-120), 0), new Data(10, minute(60), 5));
        // Deletes of rows below the lower bounds, which the windows no longer store
        tester.delete(new Data(9, minute(-120), 0), new Data(1, minute(-90), 0));
        // 13:20: the clocks move past all rows
        tester.setNow(minute(200));
        tester.insert(new Event(minute(180), 30), new Event2(minute(200)));
        // Rows above all clocks, and a row between them
        tester.insert(new Data(11, minute(300), 40), new Data(12, minute(150), 25));
        tester.advance(minute(400));
    }
}
