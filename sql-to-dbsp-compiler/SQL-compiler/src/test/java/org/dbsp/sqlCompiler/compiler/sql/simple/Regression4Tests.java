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
}
