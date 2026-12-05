package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitTransform;
import org.dbsp.sqlCompiler.compiler.visitors.outer.RemoveConstantFilters;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.junit.Assert;
import org.junit.Test;

/** Tests for {@link OptimizeNonNulls}.  Each test counts the IS NULL tests, COALESCE calls and
 * INDICATOR calls in the closures of the circuit after {@link RemoveConstantFilters}, and checks the
 * contents of the view with rows that hold NULL. */
public class OptimizeNonNullsTests extends SqlIoTest {
    static final String TABLES = """
            CREATE TABLE a(k INT, x INT);
            CREATE TABLE b(k INT, y INT);
            CREATE TABLE c(k INT, z INT);
            """;

    /** A pass that counts the IS NULL tests, COALESCE calls and INDICATOR calls in the closures of the
     * circuit it receives */
    static class CountNullChecks implements CircuitTransform {
        final DBSPCompiler compiler;
        String counts = "";

        CountNullChecks(DBSPCompiler compiler) {
            this.compiler = compiler;
        }

        @Override
        public DBSPCircuit apply(DBSPCircuit circuit) {
            int[] count = {0, 0, 0};
            InnerVisitor finder = new InnerVisitor(this.compiler) {
                @Override
                public void postorder(DBSPIsNullExpression expression) {
                    count[0]++;
                }

                @Override
                public void postorder(DBSPBinaryExpression expression) {
                    if (expression.opcode == DBSPOpcode.COALESCE)
                        count[1]++;
                }

                @Override
                public void postorder(DBSPUnaryExpression expression) {
                    if (expression.opcode == DBSPOpcode.INDICATOR)
                        count[2]++;
                }
            };
            for (var operator : circuit.allOperators)
                if (operator instanceof DBSPSimpleOperator simple && simple.function != null)
                    finder.apply(simple.function);
            this.counts = "isNull=" + count[0] + " coalesce=" + count[1] + " indicator=" + count[2];
            return circuit;
        }

        @Override
        public String getName() {
            return "CountNullChecks";
        }
    }

    /** Compiles a program and checks the counts of the circuit after RemoveConstantFilters.
     * @return The stream that checks the contents of the view */
    private CompilerCircuitStream compile(String view, String counts) {
        DBSPCompiler compiler = this.testCompiler();
        CountNullChecks counter = new CountNullChecks(compiler);
        compiler.optimizerHook = optimizer -> optimizer.insertAfter(RemoveConstantFilters.class, counter);
        compiler.submitStatementsForCompilation(TABLES + view);
        CompilerCircuitStream ccs = this.getCCS(compiler);
        Assert.assertEquals(counts, counter.counts);
        return ccs;
    }

    /** The WHERE clause tests the key of the left input of the join. */
    @Test
    public void whereIsNotNull() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT a.k, x, y FROM (SELECT * FROM a WHERE k IS NOT NULL) AS a
                JOIN b ON a.k = b.k;""", "isNull=2 coalesce=0 indicator=0");
        ccs.step("""
                INSERT INTO a VALUES (1, 10), (NULL, 20);
                INSERT INTO b VALUES (1, 100), (NULL, 200);""", """
                 k | x  | y   | weight
                -----------------------
                 1 | 10 | 100 | 1""");
    }

    /** The first join drops the rows whose key is NULL, so the key of its output is never NULL. */
    @Test
    public void joinOfJoin() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT ab.k, s, z FROM
                (SELECT a.k, SUM(y) AS s FROM a JOIN b ON a.k = b.k GROUP BY a.k) AS ab
                JOIN c ON ab.k = c.k;""", "isNull=5 coalesce=0 indicator=0");
        ccs.step("""
                INSERT INTO a VALUES (1, 10), (NULL, 20);
                INSERT INTO b VALUES (1, 100), (NULL, 200);
                INSERT INTO c VALUES (1, 1000), (NULL, 2000);""", """
                 k | s   | z    | weight
                ------------------------
                 1 | 100 | 1000 | 1""");
    }

    /** The key of the right input of a LEFT JOIN is NULL in the rows without a match, so the next
     * join keeps its NULL test. */
    @Test
    public void leftJoin() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT ab.k, bk, z FROM
                (SELECT a.k, b.k AS bk FROM a LEFT JOIN b ON a.k = b.k) AS ab
                JOIN c ON ab.bk = c.k;""", "isNull=4 coalesce=0 indicator=0");
        ccs.step("""
                INSERT INTO a VALUES (1, 10), (2, 20);
                INSERT INTO b VALUES (1, 100);
                INSERT INTO c VALUES (1, 1000), (NULL, 2000);""", """
                 k | bk | z    | weight
                -----------------------
                 1 | 1  | 1000 | 1""");
    }

    /** The join drops the rows whose key is NULL, so COALESCE of the key of its output is the key. */
    @Test
    public void coalesce() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT COALESCE(ab.k, x) AS k, s FROM
                (SELECT a.k, SUM(y) AS s FROM a JOIN b ON a.k = b.k GROUP BY a.k) AS ab
                JOIN a ON ab.s = a.x;""", "isNull=6 coalesce=0 indicator=0");
        ccs.step("""
                INSERT INTO a VALUES (1, 100), (NULL, 20);
                INSERT INTO b VALUES (1, 100), (NULL, 200);""", """
                 k | s   | weight
                ----------------
                 1 | 100 | 1""");
    }

    /** The WHERE clause tests x, so the linear aggregate needs no NULL test for SUM(x) and COUNT(x). */
    @Test
    public void aggregate() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT k, COUNT(x) AS c, SUM(x) AS s FROM
                (SELECT * FROM a WHERE x IS NOT NULL) AS a GROUP BY k;""", "isNull=1 coalesce=0 indicator=0");
        ccs.step("""
                INSERT INTO a VALUES (1, 10), (1, 20), (1, NULL), (NULL, 5), (2, NULL);""", """
                 k | c | s  | weight
                ---------------------
                 1 | 2 | 30 | 1
                 NULL | 1 | 5  | 1""");
    }

    /** One linear aggregate computes all the aggregates; only those of k, which may be NULL, keep
     * their NULL tests. */
    @Test
    public void aggregates() {
        var ccs = this.compile("""
                CREATE VIEW v AS SELECT x, COUNT(k) AS ck, COUNT(x) AS cx, SUM(k) AS sk, SUM(x) AS sx FROM
                (SELECT * FROM a WHERE x IS NOT NULL) AS a GROUP BY x;""", "isNull=3 coalesce=0 indicator=1");
        ccs.step("""
                INSERT INTO a VALUES (1, 10), (NULL, 10), (2, 20), (3, NULL);""", """
                 x  | ck | cx | sk | sx | weight
                ---------------------------------
                 10 | 1  | 2  | 1  | 20 | 1
                 20 | 1  | 1  | 2  | 20 | 1""");
    }
}
