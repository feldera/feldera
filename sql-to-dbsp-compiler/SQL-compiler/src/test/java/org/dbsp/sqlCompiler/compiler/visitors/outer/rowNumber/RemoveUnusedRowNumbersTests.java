package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Assert;
import org.junit.Test;

/** Tests for {@link RemoveUnusedRowNumbers}.  In each program no view reads the numbers.  A test
 * checks that the final circuit has no row number operator, and the contents of the view. */
public class RemoveUnusedRowNumbersTests extends SqlIoTest {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.incrementalize = true;
        return options;
    }

    private CompilerCircuitStream removed(String program) {
        CompilerCircuitStream ccs = this.getCCS("CREATE TABLE u(id BIGINT, x INT);\n" + program);
        for (var operator : ccs.getCircuit().allOperators)
            Assert.assertFalse(operator.is(DBSPRowNumberOperator.class));
        return ccs;
    }

    @Test
    public void withoutPartitions() {
        var ccs = this.removed("""
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER () AS rn FROM u;
                CREATE VIEW v AS SELECT id FROM m;""");
        ccs.step("INSERT INTO u VALUES (1, 10), (1, 10), (NULL, 20);", """
                 id | weight
                -------------
                 1  | 2
                 NULL| 1""");
        ccs.step("REMOVE FROM u VALUES (1, 10);", """
                 id | weight
                -------------
                 1  | -1""");
    }

    @Test
    public void withPartitions() {
        var ccs = this.removed("""
                CREATE LOCAL VIEW m AS SELECT *, ROW_NUMBER() OVER (PARTITION BY x ORDER BY id) AS rn FROM u;
                CREATE VIEW v AS SELECT id FROM m;""");
        ccs.step("INSERT INTO u VALUES (1, 10), (1, 10), (2, 10), (NULL, 20);", """
                 id | weight
                -------------
                 1  | 2
                 2  | 1
                 NULL| 1""");
        ccs.step("REMOVE FROM u VALUES (1, 10);", """
                 id | weight
                -------------
                 1  | -1""");
    }
}
