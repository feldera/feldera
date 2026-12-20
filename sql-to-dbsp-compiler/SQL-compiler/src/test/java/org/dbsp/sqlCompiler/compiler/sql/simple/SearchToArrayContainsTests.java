package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer.SearchToArrayContains;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.outer.DecomposeExpensiveFiltersTests.CountCalls;
import org.junit.Assert;
import org.junit.Test;

import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Tests for {@link SearchToArrayContains} */
public class SearchToArrayContainsTests extends SqlIoTest {
    static int countArrayContains(CompilerCircuitStream ccs) {
        CountCalls counter = new CountCalls(ccs.compiler, "array_contains");
        ccs.visit(counter.getCircuitVisitor(false));
        return counter.count;
    }

    static final String TABLE = "CREATE TABLE t(id INT NOT NULL, x INT);\n";
    static final String INSERT = "INSERT INTO t VALUES(1, 1), (2, 4), (3, NULL);";

    /** IN and NOT IN where a NULL x gives NULL (i, n), TRUE (o, no), or FALSE (a, na),
     * and for a non-null id.  Validated on Postgres. */
    @Test
    public void testNullAs() {
        var ccs = this.getCCS(TABLE + """
                CREATE VIEW v AS SELECT id,
                    x IN (1, 2, 3) AS i, x NOT IN (1, 2, 3) AS n,
                    x IN (1, 2, 3) OR x IS NULL AS o, x NOT IN (1, 2, 3) OR x IS NULL AS no,
                    x IN (1, 2, 3) AND x IS NOT NULL AS a, x NOT IN (1, 2, 3) AND x IS NOT NULL AS na,
                    id IN (2, 3) AS k, id NOT IN (2, 3) AS nk
                FROM t;""");
        Assert.assertEquals(8, countArrayContains(ccs));
        ccs.stepWeightOne(INSERT, """
                 id | i     | n     | o     | no    | a     | na    | k     | nk
                ---------------------------------------------------------------------
                 1  | true  | false | true  | false | true  | false | false | true
                 2  | false | true  | false | true  | false | true  | true  | false
                 3  |NULL|NULL| true  | true  | false | false | true  | false""");
    }

    /** An IN list with more than 50 values is a predicate, not a join with VALUES.
     * Validated on Postgres. */
    @Test
    public void testLongList() {
        String values = IntStream.rangeClosed(1, 60)
                .mapToObj(Integer::toString)
                .collect(Collectors.joining(", "));
        var ccs = this.getCCS(TABLE + "CREATE VIEW v AS SELECT id, x IN (" + values +
                ") AS i, x NOT IN (" + values + ") AS n FROM t;");
        Assert.assertEquals(0, InUnnestToInListTests.countJoins(ccs));
        Assert.assertEquals(2, countArrayContains(ccs));
        ccs.stepWeightOne("INSERT INTO t VALUES(1, 1), (2, 100), (3, NULL);", """
                 id | i     | n
                ---------------------
                 1  | true  | false
                 2  | false | true
                 3  |NULL|NULL""");
    }

    /** The NULL of the list stays outside the ARRAY_CONTAINS: 4 IN (1, 2, NULL) is NULL.
     * Validated on Postgres. */
    @Test
    public void testNullElement() {
        var ccs = this.getCCS(TABLE + """
                CREATE VIEW v AS SELECT id, x IN (1, 2, NULL) AS i, x NOT IN (1, 2, NULL) AS n FROM t;""");
        ccs.stepWeightOne(INSERT, """
                 id | i     | n
                ---------------------
                 1  | true  | false
                 2  |NULL|NULL
                 3  |NULL|NULL""");
    }

    /** Validated on Postgres */
    @Test
    public void testInterval() {
        var ccs = this.getCCS("""
                CREATE TABLE d(id INT NOT NULL, a TIMESTAMP, b TIMESTAMP);
                CREATE VIEW v AS SELECT id,
                    (a - b) DAY IN (INTERVAL '1' DAY, INTERVAL '2' DAY) AS i,
                    (a - b) DAY NOT IN (INTERVAL '1' DAY, INTERVAL '2' DAY) AS n
                FROM d;""");
        Assert.assertEquals(2, countArrayContains(ccs));
        ccs.stepWeightOne("""
                INSERT INTO d VALUES(1, '2024-01-02 00:00:00', '2024-01-01 00:00:00'),
                    (2, '2024-01-05 00:00:00', '2024-01-01 00:00:00'),
                    (3, NULL, '2024-01-01 00:00:00');""", """
                 id | i     | n
                ---------------------
                 1  | true  | false
                 2  | false | true
                 3  |NULL|NULL""");
    }

    /** A floating-point IN list keeps its comparisons, so the IN gets a single warning */
    @Test
    public void testDouble() {
        DBSPCompiler compiler = this.chattyCompiler();
        compiler.submitStatementsForCompilation("""
                CREATE TABLE f(d DOUBLE);
                CREATE VIEW v AS SELECT d IN (1e0, 2e0) AS i FROM f;""");
        compiler.getFinalCircuit(true);
        Assert.assertEquals(1, compiler.messages.warningCount());
    }
}
