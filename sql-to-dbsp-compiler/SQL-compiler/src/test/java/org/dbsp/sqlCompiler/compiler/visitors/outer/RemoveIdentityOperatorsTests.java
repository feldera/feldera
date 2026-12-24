package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.sql.tools.CompilerCircuitStream;
import org.dbsp.sqlCompiler.compiler.sql.tools.ExpressionBuilder;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.WaterlineAnalyzer;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.junit.Assert;
import org.junit.Test;

/** Tests for {@link RemoveIdentityOperators} and {@link RemoveNoops}. */
public class RemoveIdentityOperatorsTests extends SqlIoTest {
    @Override
    public CompilerOptions testOptions() {
        CompilerOptions options = super.testOptions();
        options.languageOptions.incrementalize = true;
        return options;
    }

    /** Inserts identity operators between each join and its left input. */
    static class InsertIdentities extends CircuitCloneVisitor {
        /** Number of operators to insert before each join. */
        final int count;
        int joins = 0;

        InsertIdentities(DBSPCompiler compiler, int count) {
            super(compiler, false);
            this.count = count;
        }

        void insert(DBSPJoinBaseOperator join) {
            OutputPort left = this.mapped(join.left());
            for (int i = 0; i < this.count; i++) {
                DBSPVariablePath var = left.getOutputIndexedZSetType().getKVRefType().var();
                DBSPClosureExpression identity = new DBSPRawTupleExpression(
                        new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.field(0).deref()), false),
                        new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.field(1).deref()), false))
                        .closure(var);
                Assert.assertTrue(RemoveIdentityOperators.isIdentityFunction(identity));
                DBSPSimpleOperator map = new DBSPMapIndexOperator(join.getRelNode(), identity, left);
                this.addOperator(map);
                left = map.outputPort();
            }
            this.map(join, join.withInputs(Linq.list(left, this.mapped(join.right())), false)
                    .to(DBSPSimpleOperator.class));
            this.joins++;
        }

        @Override
        public void postorder(DBSPJoinOperator join) {
            this.insert(join);
        }

        @Override
        public void postorder(DBSPJoinIndexOperator join) {
            this.insert(join);
        }
    }

    /** An identity function is removed from every position of a chain */
    @Test
    public void identitiesInChain() {
        ExpressionBuilder b = new ExpressionBuilder();
        DBSPTypeTuple row = b.tup(b.i32n(), b.i32n());
        DBSPVariablePath t = b.refVar(row);
        var identity = new DBSPChainOperator.Computation(
                DBSPChainOperator.ComputationKind.Map, t.deref().applyClone().closure(t));
        var filter = new DBSPChainOperator.Computation(
                DBSPChainOperator.ComputationKind.Filter, b.field(t, 0).is_null().closure(t));
        var swap = new DBSPChainOperator.Computation(
                DBSPChainOperator.ComputationKind.Map, b.tuple(b.field(t, 1), b.field(t, 0)).closure(t));
        var empty = new DBSPChainOperator.ComputationChain(new DBSPTypeZSet(row));
        var chain = empty.add(identity).add(filter).add(identity).add(swap).add(identity);
        Assert.assertEquals("FM", chain.removeIdentities().summary());
        DBSPClosureExpression collapsed = empty.add(identity).add(identity).removeIdentities()
                .collapse(this.testCompiler());
        Assert.assertEquals(row, collapsed.getResultType());
    }

    /** The integral of the aggregate output is garbage-collected.  Table b has no LATENESS, so a row
     * of b can match a group below the waterline of ts, and the join needs an integral of its own.
     * Validated on Postgres
     * @param count  Number of identity operators between the aggregate and the join. */
    void joinOfAggregate(int count) {
        DBSPCompiler compiler = this.testCompiler();
        InsertIdentities insert = new InsertIdentities(compiler, count);
        compiler.optimizerHook = optimizer -> optimizer.insertBefore(WaterlineAnalyzer.class, insert);
        compiler.submitStatementsForCompilation("""
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, x INT);
                CREATE TABLE b (k BIGINT, y INT);
                CREATE LOCAL VIEW a AS SELECT ts, COUNT(*) AS c FROM t GROUP BY ts;
                CREATE VIEW v AS SELECT a.ts, a.c, b.y FROM a JOIN b ON a.ts = b.k;""");
        CompilerCircuitStream ccs = this.getCCS(compiler).compactAfterEachStep();
        Assert.assertEquals(1, insert.joins);
        // Enough steps for the compaction after each step to prune the integrals
        for (int ts = 100; ts <= 4000; ts += 100)
            ccs.step("INSERT INTO t VALUES(" + ts + ", 1);", """
                     ts | c | y | weight
                    ---------------------""");
        ccs.step("INSERT INTO b VALUES(100, 7);", """
                 ts | c | y | weight
                ---------------------
                 100 | 1 | 7 | 1""");
    }

    @Test
    public void identitySeparatesIntegrals() {
        this.joinOfAggregate(1);
    }

    @Test
    public void identityChainSeparatesIntegrals() {
        this.joinOfAggregate(2);
    }

    /** View a has a garbage-collected integral.  Table b has no LATENESS, so a row of b can match a
     * group below the waterline of ts.  Validated on Postgres */
    @Test
    public void selfJoinOfAggregate() {
        CompilerCircuitStream ccs = this.getCCS("""
                CREATE TABLE t (ts BIGINT NOT NULL LATENESS 10, x INT);
                CREATE TABLE b (k BIGINT, y INT);
                CREATE LOCAL VIEW a AS SELECT ts, COUNT(*) AS c FROM t GROUP BY ts;
                CREATE VIEW v AS
                SELECT a.ts, a.c, z.c AS zc FROM a JOIN a AS z ON a.ts = z.ts JOIN b ON a.ts = b.k;""")
                .compactAfterEachStep();
        for (int ts = 100; ts <= 4000; ts += 100)
            ccs.step("INSERT INTO t VALUES(" + ts + ", 1);", """
                     ts | c | zc | weight
                    ----------------------""");
        ccs.step("INSERT INTO b VALUES(100, 7);", """
                 ts | c | zc | weight
                ----------------------
                 100 | 1 | 1 | 1""");
    }
}
