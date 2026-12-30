package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Test;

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
