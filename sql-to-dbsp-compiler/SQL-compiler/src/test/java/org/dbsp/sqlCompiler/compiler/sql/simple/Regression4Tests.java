package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Test;

import java.util.Map;

public class Regression4Tests extends SqlIoTest {
    /** The type coercion of a set operation casts a NULL literal to a ROW or MAP type */
    @Test
    public void issue8458SetOpNullRow() {
        // Validated on Postgres; "m" validated on DuckDB
        var ccs = this.getCCS("""
                CREATE TABLE t0 (i0 INT, i1 INT);
                CREATE VIEW i AS SELECT ROW(i0, i1) AS r FROM t0 INTERSECT SELECT NULL FROM t0;
                CREATE VIEW e AS SELECT ROW(i0, i1) AS r FROM t0 EXCEPT SELECT NULL FROM t0;
                CREATE VIEW n AS SELECT NULL AS r FROM t0 EXCEPT SELECT ROW(i0, i1) FROM t0;
                CREATE VIEW c AS SELECT CASE WHEN i0 IS NOT NULL THEN ROW(i0, i1) END AS r FROM t0
                INTERSECT SELECT NULL FROM t0;
                CREATE VIEW m AS SELECT CASE WHEN i0 IS NOT NULL THEN MAP[i0, i1] END AS r FROM t0
                INTERSECT SELECT NULL FROM t0;
                CREATE VIEW u AS SELECT ROW(i0, i1) AS r FROM t0 UNION SELECT NULL FROM t0;""").withStringTrim();
        ccs.stepMultiView("INSERT INTO t0 VALUES (1, 2), (NULL, NULL), (1, 2);", Map.of(
                "i", """
                 r | weight
                ------------""",
                "e", """
                 r              | weight
                -------------------------
                 { 1, 2 }       | 1
                 { NULL, NULL } | 1""",
                "n", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "c", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "m", """
                 r    | weight
                ---------------
                 NULL | 1""",
                "u", """
                 r              | weight
                -------------------------
                 { 1, 2 }       | 1
                 { NULL, NULL } | 1
                 NULL           | 1"""));
    }

    /** The remainder of DECIMAL values is exact, also when the quotient has many digits */
    @Test
    public void issue8574() {
        // Validated on Postgres
        var ccs = this.getCCS("""
                CREATE TABLE t (a DECIMAL(38, 0), b DECIMAL(10, 2), c DECIMAL(3, 0), d DECIMAL(5, 2), e DECIMAL(5, 3));
                CREATE VIEW v AS SELECT MOD(a, b) AS ab, c % 2.5 AS c0, c % 0.7 AS c1, d % e AS de, MOD(d, 0.03) AS d0
                FROM t;""");
        ccs.step("INSERT INTO t VALUES (1, 0.33, 3, 0.15, 0.125), (-1, 0.33, 765, 100, 0.125), (1, -0.33, -3, -0.15, 0.125);", """
                 ab    | c0   | c1   | de     | d0    | weight
                -----------------------------------------------
                  0.01 |  0.5 |  0.2 |  0.025 |  0.00 | 1
                 -0.01 |  0.0 |  0.6 |  0.000 |  0.01 | 1
                  0.01 | -0.5 | -0.2 | -0.025 |  0.00 | 1""");
    }
}
