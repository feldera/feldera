package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.TestUtil;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Assert;
import org.junit.Test;

/** Tests for constant folds performed by the Simplify visitor. */
public class SimplifyTests extends SqlIoTest {
    @Test
    public void modByOneNullable() {
        // NULL % 1 is NULL, so the fold of x % 1 to the constant 0
        // requires a non-nullable left operand
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT x % 1 AS m FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL);", """
                 m
                ---
                NULL""");
        ccs.stepWeightOne("INSERT INTO T VALUES(5);", """
                 m
                ---
                 0""");
    }

    @Test
    public void mulByZeroInfinity() {
        // 0e0 * Infinity is NaN under IEEE semantics, so the fold of
        // 0e0 * x to the constant 0 requires an exact numeric type
        var ccs = this.getCCS("""
                CREATE TABLE T(x DOUBLE NOT NULL);
                CREATE VIEW V AS SELECT CAST(0.0e0 * (x + x) AS VARCHAR) AS p FROM T;""");
        // x + x overflows to Infinity
        ccs.stepWeightOne("INSERT INTO T VALUES(1e308);", """
                 p
                -----
                 NaN""");
    }

    @Test
    public void overflowWarning() {
        // A constant expression whose value is out of range is not folded, and fails at runtime;
        // a division by zero has only the division warning
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE VIEW v1 AS SELECT CAST(INTERVAL 2147483647 years AS VARCHAR) AS i;
                CREATE VIEW v2 AS SELECT CAST(-(INTERVAL -2147483648 months) AS VARCHAR) AS i;
                CREATE VIEW v3 AS SELECT CAST(9223372036854775807 AS BIGINT) * CAST(2 AS BIGINT) AS i;
                CREATE VIEW v4 AS SELECT 1 / 0 AS i;""");
        TestUtil.assertMessagesContain(compiler, """
                warning: Arithmetic overflow: The value of this constant expression is out of range; evaluating it fails at runtime
                    1|CREATE VIEW v1 AS SELECT CAST(INTERVAL 2147483647 years AS VARCHAR) AS i;
                                                    ^^^^^^^^^^^^^^^^^^^^^^^^^""");
        TestUtil.assertMessagesContain(compiler.messages, """
                warning: Arithmetic overflow: The value of this constant expression is out of range; evaluating it fails at runtime
                    3|CREATE VIEW v3 AS SELECT CAST(9223372036854775807 AS BIGINT) * CAST(2 AS BIGINT) AS i;
                                               ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^""");
        String messages = compiler.messages.toString();
        Assert.assertEquals(3, messages.split("warning: Arithmetic overflow", -1).length - 1);
    }
}
