package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitTransform;
import org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing.ShareIndexes;
import org.dbsp.sqlCompiler.ir.type.CollectionShape;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Column;
import org.junit.Assert;
import org.junit.Test;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Tests for {@link NonNullColumns}.  Each test compiles a program with the analysis hooked into the
 * optimizer before {@link LeftJoinChains}, or before {@link ShareIndexes} in an incremental compilation,
 * and lists the columns of view v, or of the output of one operator, that never hold NULL, whether by
 * type or by the analysis. */
public class NonNullColumnsTests extends SqlIoTest {
    static final String TABLES = """
            CREATE TABLE m(a INT NOT NULL, b INT, c INT);
            CREATE TABLE n(p INT, q INT);
            """;

    /** A pass that analyzes the circuit it receives and keeps the circuit */
    static class Analyzed implements CircuitTransform {
        final NonNullColumns nonNull;
        @Nullable
        DBSPCircuit circuit = null;

        Analyzed(DBSPCompiler compiler) {
            this.nonNull = new NonNullColumns(compiler);
        }

        @Override
        public DBSPCircuit apply(DBSPCircuit circuit) {
            this.nonNull.apply(circuit);
            this.circuit = circuit;
            return circuit;
        }

        @Override
        public String getName() {
            return "AnalyzeNonNull";
        }

        /** The columns of the collection that {@code port} produces that never hold NULL, as printed */
        String nonNull(OutputPort port) {
            CollectionShape shape = Objects.requireNonNull(port.getShape());
            List<Column> result = new ArrayList<>();
            for (Column column : shape.columns())
                if (this.nonNull.neverNull(port, column))
                    result.add(column);
            return result.toString();
        }

        /** The columns of view {@code v} that never hold NULL, as printed */
        String viewNonNull() {
            DBSPSinkOperator sink = Objects.requireNonNull(this.circuit).getSink(new ProgramIdentifier("v"));
            Assert.assertNotNull("View v not found", sink);
            return this.nonNull(sink.input());
        }

        /** The columns of the output of the only operator of class {@code operatorClass} that never hold
         * NULL, as printed */
        String outputNonNull(Class<? extends DBSPSimpleOperator> operatorClass) {
            List<DBSPSimpleOperator> found = new ArrayList<>();
            for (DBSPOperator operator : Objects.requireNonNull(this.circuit).allOperators)
                if (operatorClass.isInstance(operator))
                    found.add(operator.to(DBSPSimpleOperator.class));
            Assert.assertEquals(1, found.size());
            return this.nonNull(found.get(0).outputPort());
        }
    }

    /** Compiles a program with the analysis hooked into the optimizer before {@code anchor}. */
    private static Analyzed analyze(DBSPCompiler compiler, Class<? extends CircuitTransform> anchor, String program) {
        Analyzed analyzed = new Analyzed(compiler);
        compiler.optimizerHook = optimizer -> optimizer.insertBefore(anchor, analyzed);
        compiler.submitStatementsForCompilation(TABLES + program);
        Assert.assertNotNull(compiler.getFinalCircuit(false));
        Assert.assertNotNull("The optimizer did not reach " + anchor.getSimpleName(), analyzed.circuit);
        return analyzed;
    }

    private static void assertNonNull(
            DBSPCompiler compiler, Class<? extends CircuitTransform> anchor, String view, String expected) {
        Analyzed analyzed = analyze(compiler, anchor, view);
        Assert.assertEquals(expected, analyzed.viewNonNull());
    }

    private void assertNonNull(String view, String expected) {
        assertNonNull(this.testCompiler(), LeftJoinChains.class, view, expected);
    }

    @Test
    public void typesOnly() {
        this.assertNonNull("CREATE VIEW v AS SELECT a, b, c FROM m;", "[0]");
    }

    @Test
    public void isNotNull() {
        this.assertNonNull("CREATE VIEW v AS SELECT a, b, c FROM m WHERE b IS NOT NULL;", "[0, 1]");
    }

    /** A comparison with NULL is not true, so the filter drops the rows where c is NULL. */
    @Test
    public void comparison() {
        this.assertNonNull("CREATE VIEW v AS SELECT a, b, c FROM m WHERE c > 0;", "[0, 2]");
    }

    /** Only top-level conjuncts count. */
    @Test
    public void disjunction() {
        this.assertNonNull("CREATE VIEW v AS SELECT a, b, c FROM m WHERE b > 0 OR c > 0;", "[0]");
    }

    /** The join filters NULL keys out of both inputs before indexing them by the key. */
    @Test
    public void joinKeys() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT m.b, m.c, n.p, n.q FROM m JOIN n ON m.b = n.p AND m.c = n.q;""",
                "[0, 1, 2, 3]");
    }

    /** The two joins on the same non-null key form a star join, which gets the facts of the values
     * of its inputs: the filter on m.b runs before the joins.  Star joins replace incremental joins. */
    @Test
    public void starJoinValues() {
        DBSPCompiler compiler = this.testCompiler();
        compiler.options.languageOptions.incrementalize = true;
        assertNonNull(compiler, ShareIndexes.class, """
                CREATE VIEW v AS SELECT m.a, m.b, o.c FROM m JOIN m AS o ON m.a = o.a JOIN m AS r ON o.a = r.a
                WHERE m.b IS NOT NULL;""",
                "[0, 1]");
    }

    /** The left rows without a match keep their NULL key, and their right columns are NULL. */
    @Test
    public void leftJoin() {
        this.assertNonNull("CREATE VIEW v AS SELECT m.b, n.p, n.q FROM m LEFT JOIN n ON m.b = n.p;", "[]");
    }

    /** IN is a join with the values of the subquery. */
    @Test
    public void semiJoin() {
        this.assertNonNull("CREATE VIEW v AS SELECT b, c FROM m WHERE b IN (SELECT p FROM n);", "[0]");
    }

    /** A row of a union comes from one input. */
    @Test
    public void union() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT b FROM m WHERE b IS NOT NULL UNION ALL SELECT p FROM n;""", "[]");
        this.assertNonNull("""
                CREATE VIEW v AS SELECT b FROM m WHERE b IS NOT NULL
                UNION ALL SELECT p FROM n WHERE p IS NOT NULL;""", "[0]");
    }

    /** The ROW has a nullable type, but it is built, so it is not NULL. */
    @Test
    public void nullableRow() {
        this.assertNonNull("CREATE VIEW v AS SELECT CAST(ROW(b, c) AS ROW(x INT, y INT)) FROM m;", "[0]");
    }

    @Test
    public void groupBy() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT b, COUNT(*), MAX(c) FROM m WHERE b IS NOT NULL GROUP BY b;""", "[0, 1]");
    }

    /** The UNION casts the nullable ROW to a ROW with nullable fields; the cast keeps the ROW not NULL. */
    @Test
    public void unionNullableRow() {
        this.assertNonNull("""
                CREATE TABLE r(p ROW(x INT, y INT));
                CREATE VIEW v AS SELECT p FROM r WHERE p IS NOT NULL UNION ALL SELECT ROW(b, c) FROM m;""", "[0]");
    }

    /** The UNION casts the nullable ROW; the cast keeps the facts about its fields. */
    @Test
    public void unionNullableRowFields() {
        this.assertNonNull("""
                CREATE TABLE r(p ROW(x INT, y INT));
                CREATE LOCAL VIEW w AS SELECT p FROM r UNION ALL SELECT ROW(b, c) FROM m WHERE b IS NOT NULL;
                CREATE VIEW v AS SELECT p.x FROM w WHERE p IS NOT NULL;""", "[0]");
    }

    /** A field of a NULL ROW is NULL, so the ROW is not NULL when its field is not NULL. */
    @Test
    public void rowFieldFilter() {
        this.assertNonNull("""
                CREATE TABLE r(p ROW(x INT NULL, y INT NULL));
                CREATE VIEW v AS SELECT p FROM r WHERE p.x IS NOT NULL;""", "[0]");
    }

    /** The DISTINCT emits the ROWs that the map builds, so their field x is not NULL. */
    @Test
    public void rowFieldAcrossOperators() {
        this.assertNonNull("""
                CREATE LOCAL VIEW w AS SELECT DISTINCT CAST(ROW(b, c) AS ROW(x INT NULL, y INT NULL)) AS r
                FROM m WHERE b IS NOT NULL;
                CREATE VIEW v AS SELECT r.x FROM w;""", "[0]");
    }

    /** The right ROW of a left join is NULL when no right row matches; otherwise its field x is not NULL. */
    @Test
    public void leftJoinRowFields() {
        this.assertNonNull("""
                CREATE LOCAL VIEW w AS SELECT p, CAST(ROW(p, q) AS ROW(x INT NULL, y INT NULL)) AS r
                FROM n WHERE p IS NOT NULL;
                CREATE LOCAL VIEW u AS SELECT m.b, w.r FROM m LEFT JOIN w ON m.b = w.p;
                CREATE VIEW v AS SELECT r.x FROM u WHERE r IS NOT NULL;""", "[0]");
    }

    /** The output has every left row; the right columns are NULL when no right row matches. */
    @Test
    public void asofJoin() {
        this.assertNonNull("""
                CREATE TABLE l(id INT, ts INT NOT NULL, x INT);
                CREATE TABLE r(id INT, ts INT NOT NULL, y INT);
                CREATE VIEW v AS SELECT l.x, r.y FROM (SELECT * FROM l WHERE x IS NOT NULL) AS l
                LEFT ASOF JOIN (SELECT * FROM r WHERE y IS NOT NULL) AS r
                MATCH_CONDITION(l.ts >= r.ts) ON l.id = r.id;""", "[0]");
    }

    @Test
    public void rank() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT b, RANK() OVER (PARTITION BY a ORDER BY c) FROM m
                WHERE b IS NOT NULL;""", "[0, 1]");
    }

    /** LAG of a column that is never NULL, with a default that is not NULL, is not NULL.  LAG without a
     * default is NULL in the first row of each partition. */
    @Test
    public void lag() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT b, LAG(b, 1, 0) OVER (PARTITION BY a ORDER BY c),
                LAG(b) OVER (PARTITION BY a ORDER BY c) FROM m WHERE b IS NOT NULL;""", "[0, 1]");
    }

    /** The index of a rolling aggregate is the partition, which the filter proves not NULL. */
    @Test
    public void rollingAggregate() {
        Analyzed analyzed = analyze(this.testCompiler(), LeftJoinChains.class, """
                CREATE VIEW v AS SELECT b, SUM(c) OVER (PARTITION BY b ORDER BY a
                RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) FROM m WHERE b IS NOT NULL;""");
        Assert.assertEquals("[i0, v0]", analyzed.outputNonNull(DBSPPartitionedRollingAggregateOperator.class));
    }

    /** A window emits rows of its data input. */
    @Test
    public void window() {
        this.assertNonNull("""
                CREATE TABLE t(ts TIMESTAMP, x INT);
                CREATE LOCAL VIEW w AS SELECT * FROM t WHERE x IS NOT NULL;
                CREATE VIEW v AS SELECT x FROM w WHERE ts >= NOW() - INTERVAL 1 HOUR;""", "[0]");
    }

    /** HOP emits no rows for a NULL timestamp. */
    @Test
    public void hop() {
        this.assertNonNull("""
                CREATE TABLE t(ts TIMESTAMP, x INT);
                CREATE LOCAL VIEW w AS SELECT * FROM t WHERE x IS NOT NULL;
                CREATE VIEW v AS SELECT * FROM TABLE(
                HOP(TABLE w, DESCRIPTOR(ts), INTERVAL '1' MINUTE, INTERVAL '2' MINUTE));""", "[0, 1, 2, 3]");
    }

    /** The UNION gives the VALUES literal a nullable type; no row of the literal is NULL. */
    @Test
    public void constant() {
        this.assertNonNull("""
                CREATE VIEW v AS SELECT x FROM (VALUES (1), (2)) AS t(x)
                UNION ALL SELECT b FROM m WHERE b IS NOT NULL;""", "[0]");
    }
}
