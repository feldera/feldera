package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** TUMBLE and HOP windows for timestamps before 1970 and before the window offset.
 * Expected window starts validated with Postgres `date_bin`. */
public class TumbleHopTests extends SqlIoTest {
    @Test
    public void tumbleBefore1970() {
        var ccs = this.getCCS("""
                CREATE TABLE T (ts TIMESTAMP NOT NULL);
                CREATE VIEW V AS SELECT window_start FROM TABLE(
                  TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '1' MINUTE));""");
        ccs.step("INSERT INTO T VALUES ('1969-12-31 23:59:30');", """
                 window_start        | weight
                ------------------------------
                 1969-12-31 23:59:00 | 1""");
    }

    @Test
    public void tumbleBeforeOffset() {
        var ccs = this.getCCS("""
                CREATE TABLE T (ts TIMESTAMP NOT NULL);
                CREATE VIEW V AS SELECT window_start FROM TABLE(
                  TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '1' MINUTE, INTERVAL '45' SECOND));""");
        ccs.step("INSERT INTO T VALUES ('1970-01-01 00:00:30');", """
                 window_start        | weight
                ------------------------------
                 1969-12-31 23:59:45 | 1""");
    }

    @Test
    public void tumbleGroupBefore1970() {
        var ccs = this.getCCS("""
                CREATE TABLE T (ts TIMESTAMP NOT NULL);
                CREATE VIEW V AS SELECT TUMBLE_START(ts, INTERVAL '1' MINUTE, TIME '00:00:45') AS s
                FROM T GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE, TIME '00:00:45');""");
        ccs.step("INSERT INTO T VALUES ('1970-01-01 00:00:30');", """
                 s                   | weight
                ------------------------------
                 1969-12-31 23:59:45 | 1""");
    }

    @Test
    public void windowSizeExpressions() {
        // Each TUMBLE size is one hour: INTERVAL 1.5 HOUR is an INTERVAL HOUR.
        // The HOP has a slide of one hour and a size of two hours.
        for (boolean optimize : new boolean[] { true, false }) {
            this.setOptimize(optimize);
            var ccs = this.getCCS("""
                    CREATE TABLE T (ts TIMESTAMP NOT NULL);
                    CREATE VIEW V AS
                    SELECT window_start FROM TABLE(TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL 1.5 HOUR))
                    UNION ALL
                    SELECT window_start FROM TABLE(TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '2' HOUR / 2))
                    UNION ALL
                    SELECT window_start FROM TABLE(TUMBLE(TABLE T, DESCRIPTOR(ts), INTERVAL '1' HOUR * 1))
                    UNION ALL
                    SELECT window_start FROM TABLE(
                      HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '2' HOUR / 2, INTERVAL 2 HOURS));""");
            ccs.step("INSERT INTO T VALUES ('1970-01-01 01:30:00');", """
                     window_start        | weight
                    ------------------------------
                     1970-01-01 00:00:00 | 1
                     1970-01-01 01:00:00 | 4""");
        }
    }

    /** Sizes of one hour that the runtime computes */
    @Test
    public void computedWindowSizes() {
        List<String> sizes = List.of(
                "CAST('60' AS INTERVAL MINUTE)", "SAFE_CAST('60' AS INTERVAL MINUTE)",
                "CAST('1:00' AS INTERVAL HOUR TO MINUTE)", "CAST(INTERVAL '60' MINUTE AS INTERVAL HOUR)",
                "(TIMESTAMP '2020-01-01 01:00:00' - TIMESTAMP '2020-01-01 00:00:00') MINUTES",
                "(TIME '02:00:00' - TIME '01:00:00') MINUTES", "ABS(INTERVAL '-60' MINUTE)",
                "GREATEST(INTERVAL '60' MINUTE, INTERVAL '5' MINUTE)");
        List<String> queries = new ArrayList<>();
        for (String size : sizes)
            for (String window : List.of("TUMBLE(TABLE T, DESCRIPTOR(ts), %1$s)",
                    "HOP(TABLE T, DESCRIPTOR(ts), %1$s, %1$s)", "SESSION(TABLE T, DESCRIPTOR(ts), %1$s)"))
                queries.add("SELECT window_start, window_end FROM TABLE(" + window.formatted(size) + ")");
        queries.add("SELECT window_start, window_end FROM TABLE(" +
                "SESSION(TABLE T, DESCRIPTOR(ts), (DATE '2020-02-01' - DATE '2020-01-01') MONTH))");
        var ccs = this.getCCS("CREATE TABLE T (ts TIMESTAMP NOT NULL);\nCREATE VIEW V AS\n" +
                String.join("\nUNION ALL\n", queries) + ";");
        ccs.step("INSERT INTO T VALUES ('1970-01-01 01:30:00');", """
                 window_start        | window_end          | weight
                ----------------------------------------------------
                 1970-01-01 01:00:00 | 1970-01-01 02:00:00 | 16
                 1970-01-01 01:30:00 | 1970-01-01 02:30:00 | 8
                 1970-01-01 01:30:00 | 1970-02-01 01:30:00 | 1""");
    }

    /** The runtime rejects a computed size that is not positive, and the compiler a size that is not constant */
    @Test
    public void illegalWindowSizes() {
        String now = "(NOW() - TIMESTAMP '2020-01-01 00:00:00') MINUTE";
        // The errors for TUMBLE and HOP point to the size, and the errors for SESSION to the call
        record Window(String name, String call, int errorColumn) {}
        for (Window window : List.of(
                new Window("Tumbling", "TUMBLE(TABLE T, DESCRIPTOR(ts), %s)", 70),
                new Window("Hopping", "HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '5' MINUTE, %s)", 88),
                new Window("Session", "SESSION(TABLE T, DESCRIPTOR(ts), %s)", 38))) {
            String program = "CREATE TABLE T (ts TIMESTAMP NOT NULL);\n" +
                    "CREATE VIEW V AS SELECT * FROM TABLE(" + window.call + ");";
            this.statementsFailingInCompilation(program.formatted(now),
                    window.name + " window interval must be a constant");
            for (var size : Map.of("CAST('-5' AS INTERVAL MINUTE)", "-0 00:05:00",
                    "SAFE_CAST('x' AS INTERVAL MINUTE)", "NULL").entrySet()) {
                DBSPCompiler compiler = this.testCompiler();
                compiler.submitStatementsForCompilation(program.formatted(size.getKey()));
                this.runtimeFail(compiler, "INSERT INTO T VALUES ('1970-01-01 01:30:00');",
                        "line 2 column " + window.errorColumn + ": Interval must be positive: " + size.getValue());
            }
        }
    }

    @Test
    public void hopBefore1970() {
        var ccs = this.getCCS("""
                CREATE TABLE T (ts TIMESTAMP NOT NULL);
                CREATE VIEW V AS SELECT window_start FROM TABLE(
                  HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '1' MINUTE, INTERVAL '2' MINUTE));""");
        ccs.step("INSERT INTO T VALUES ('1969-12-31 23:59:30');", """
                 window_start        | weight
                ------------------------------
                 1969-12-31 23:58:00 | 1
                 1969-12-31 23:59:00 | 1""");
    }

    /** HOP windows with a size that is not a multiple of the slide, and with gaps between the windows */
    @Test
    public void issue8618() {
        // Validated on Calcite
        var ccs = this.getCCS("""
                CREATE TABLE T (id INT, ts TIMESTAMP);
                CREATE VIEW V AS
                SELECT 'a' AS w, id, window_start, window_end FROM TABLE(
                  HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '2' MINUTE, INTERVAL '5' MINUTE))
                UNION ALL
                SELECT 'b', id, window_start, window_end FROM TABLE(
                  HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '2' MINUTE, INTERVAL '5' MINUTE, INTERVAL '1' MINUTE))
                UNION ALL
                SELECT 'c', id, window_start, window_end FROM TABLE(
                  HOP(TABLE T, DESCRIPTOR(ts), INTERVAL '4' HOUR, INTERVAL '1' HOUR));""").withStringTrim();
        ccs.step("""
                INSERT INTO T VALUES (1, '2024-05-01 00:10:00'), (2, '2024-05-01 02:00:00'),
                (3, '1969-12-31 23:59:00'), (4, NULL);""", """
                 w | id | window_start        | window_end          | weight
                ------------------------------------------------------------
                 a | 1  | 2024-05-01 00:06:00 | 2024-05-01 00:11:00 | 1
                 a | 1  | 2024-05-01 00:08:00 | 2024-05-01 00:13:00 | 1
                 a | 1  | 2024-05-01 00:10:00 | 2024-05-01 00:15:00 | 1
                 a | 2  | 2024-05-01 01:56:00 | 2024-05-01 02:01:00 | 1
                 a | 2  | 2024-05-01 01:58:00 | 2024-05-01 02:03:00 | 1
                 a | 2  | 2024-05-01 02:00:00 | 2024-05-01 02:05:00 | 1
                 a | 3  | 1969-12-31 23:56:00 | 1970-01-01 00:01:00 | 1
                 a | 3  | 1969-12-31 23:58:00 | 1970-01-01 00:03:00 | 1
                 b | 1  | 2024-05-01 00:07:00 | 2024-05-01 00:12:00 | 1
                 b | 1  | 2024-05-01 00:09:00 | 2024-05-01 00:14:00 | 1
                 b | 2  | 2024-05-01 01:57:00 | 2024-05-01 02:02:00 | 1
                 b | 2  | 2024-05-01 01:59:00 | 2024-05-01 02:04:00 | 1
                 b | 3  | 1969-12-31 23:55:00 | 1970-01-01 00:00:00 | 1
                 b | 3  | 1969-12-31 23:57:00 | 1970-01-01 00:02:00 | 1
                 b | 3  | 1969-12-31 23:59:00 | 1970-01-01 00:04:00 | 1
                 c | 1  | 2024-05-01 00:00:00 | 2024-05-01 01:00:00 | 1""");
    }
}
