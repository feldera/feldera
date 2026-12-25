package org.dbsp.sqlCompiler.compiler.ir;

import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.ExpressionBuilder;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ImplementStatics;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.compiler.visitors.outer.InnerCSE;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPGeoPointConstructor;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLazyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPReturnExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPStaticExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariantExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPShortIntervalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.path.DBSPPath;
import org.dbsp.sqlCompiler.ir.path.DBSPSimplePathSegment;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPStaticItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeGeoPoint;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeShortInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeLazy;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.util.Linq;
import org.dbsp.util.Utf8String;
import org.junit.Assert;
import org.junit.Test;

import java.math.BigDecimal;
import java.util.List;

/** Unit tests for expression equivalence.
 * The alpha-equivalence tests build variables by hand: they need specific
 * names shared between distinct nodes, which {@link ExpressionBuilder}
 * avoids by construction. */
public class EquivalenceTests {
    final ExpressionBuilder b = new ExpressionBuilder();

    /** Count the LazyCell variables that CSE introduced */
    static void assertCseVariables(DBSPCompiler compiler, IDBSPInnerNode node, int expected) {
        InnerVisitor visitor = new InnerVisitor(compiler) {
            int variables = 0;

            @Override
            public void postorder(DBSPLazyExpression expression) {
                this.variables++;
            }

            @Override
            public void endVisit() {
                Assert.assertEquals(expected, this.variables);
            }
        };
        visitor.apply(node);
    }

    static IDBSPInnerNode cse(DBSPCompiler compiler, DBSPClosureExpression closure) {
        DBSPOperator fake = new DBSPConstantOperator(
                CalciteEmptyRel.INSTANCE, new DBSPZSetExpression(new DBSPBoolLiteral()));
        InnerCSE cse = new InnerCSE(compiler);
        cse.setOperatorContext(fake);
        return cse.apply(closure);
    }

    /** Fails if 'node' references a variable that is not in scope */
    static void assertResolves(DBSPCompiler compiler, IDBSPInnerNode node) {
        new ResolveReferences(compiler, false).apply(node);
    }

    /** Apply ImplementStatics to 'withCells' and to 'withoutCells', with and without declarations.
     * The result for 'withCells' has no lazy cell, resolves, and is equivalent to the result for
     * 'withoutCells' when statics are declared. */
    static void assertCellsBecomeStatics(
            DBSPCompiler compiler, IDBSPInnerNode withCells, IDBSPInnerNode withoutCells) {
        for (boolean declare : new boolean[] { true, false }) {
            DBSPExpression result = new ImplementStatics(compiler, declare).apply(withCells).to(DBSPExpression.class);
            assertCseVariables(compiler, result, 0);
            assertResolves(compiler, result);
            if (declare) {
                // A static expression is equivalent only to itself
                DBSPExpression expected = new ImplementStatics(compiler, true)
                        .apply(withoutCells).to(DBSPExpression.class);
                Assert.assertTrue(EquivalenceContext.equiv(result, expected));
            }
        }
    }

    @Test
    public void testCSE() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPClosureExpression closure = b.closure(b.tup(b.i32n(), b.i32n(), b.i32n()), t -> {
            DBSPExpression p0 = b.binary(DBSPOpcode.DIV, b.neg(b.field(t, 0)), b.field(t, 1));
            DBSPExpression a = b.binary(DBSPOpcode.MUL, p0, p0);
            DBSPExpression sum = b.add(b.field(t, 2), b.lit(1));
            return b.tuple(a, b.add(sum, sum));
        });
        // Find 2 common subexpressions; one has a single use
        assertCseVariables(compiler, cse(compiler, closure), 2);
    }

    @Test
    public void testLetEquivalenceContextUnchanged() {
        // Comparing let expressions may not modify the caller's context
        DBSPExpression let0 = b.let(b.lit(2, true), x -> b.add(x, x));
        DBSPExpression let1 = b.let(b.lit(2, true), x -> b.add(x, x));
        EquivalenceContext context = new EquivalenceContext();
        Assert.assertTrue(context.equivalent(let0, let1));
        context.leftDeclaration.mustBeEmpty();
        context.rightDeclaration.mustBeEmpty();
    }

    @Test
    public void testCSENested() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPTypeTuple tuple = b.tup(b.i32n(), b.i32n());
        DBSPVariablePath var = b.refVar(tuple);

        DBSPLetStatement stat0 = new DBSPLetStatement("t0",
                b.add(b.field(var, 0), b.field(var, 1)));

        DBSPVariablePath t = b.refVar(tuple);
        DBSPExpression let = new DBSPLetExpression(
                t, new DBSPTupleExpression(
                        stat0.getVarReference(),
                        b.neg(stat0.getVarReference())).borrow(),
                b.tuple(b.neg(b.field(t, 0)), b.neg(b.field(t, 0))));

        DBSPLetStatement stat1 = new DBSPLetStatement("t1", let);
        DBSPExpression block = new DBSPBlockExpression(
                Linq.list(stat0, stat1),
                stat1.getVarReference());
        DBSPClosureExpression closure = block.closure(var);

        // Crash on incorrect translation.
        assertResolves(compiler, cse(compiler, closure));
    }

    @Test
    public void testCSEAfterLastLet() {
        // |t| { let a = t.0; let c = t.1; Tup(a + c, a + c) }
        // The variable for a + c must follow 'let c'
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32n(), b.i32n()));
        DBSPLetStatement a = new DBSPLetStatement("a", b.field(t, 0));
        DBSPLetStatement c = new DBSPLetStatement("c", b.field(t, 1));
        DBSPExpression sum0 = b.add(a.getVarReference(), c.getVarReference());
        DBSPExpression sum1 = b.add(a.getVarReference(), c.getVarReference());
        DBSPExpression block = new DBSPBlockExpression(Linq.list(a, c), b.tuple(sum0, sum1));
        IDBSPInnerNode result = cse(compiler, block.closure(t));
        assertCseVariables(compiler, result, 1);
        assertResolves(compiler, result);
    }

    @Test
    public void testCSENestedBlocks() {
        // |t| { let a = t.0; { let c = t.1; Tup((a + c) * (a + c), f(a + 1), g(a + 1)) } }
        // CSE creates variables for a + c and a + 1; each variable must follow the let statements of its operands.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32n(), b.i32n()));
        DBSPLetStatement a = new DBSPLetStatement("a", b.field(t, 0));
        DBSPLetStatement c = new DBSPLetStatement("c", b.field(t, 1));
        DBSPExpression product = b.binary(b.i32n(), DBSPOpcode.MUL,
                b.add(a.getVarReference(), c.getVarReference()),
                b.add(a.getVarReference(), c.getVarReference()));
        DBSPExpression inner = new DBSPBlockExpression(Linq.list(c), b.tuple(product,
                b.call("f", b.add(a.getVarReference(), b.lit(1, true))),
                b.call("g", b.add(a.getVarReference(), b.lit(1, true)))));
        IDBSPInnerNode result = cse(compiler, new DBSPBlockExpression(Linq.list(a), inner).closure(t));
        assertCseVariables(compiler, result, 2);
        assertResolves(compiler, result);
    }

    @Test
    public void testCSESharedAcrossClosures() {
        // |t| Tup(f(|u| u + e), e, e), where e = t.0 + 1 is a single Java object.
        // The variable for e that the inner closure declares is not in scope in the outer closure.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32n()));
        DBSPExpression e = b.add(b.field(t, 0), b.lit(1, true));
        DBSPVariablePath u = b.i32n().var();
        DBSPClosureExpression inner = b.add(u, e).closure(u);
        DBSPClosureExpression closure = b.tuple(b.call(b.i32n(), "f", inner), e, e).closure(t);
        assertResolves(compiler, cse(compiler, closure));
    }

    @Test
    public void testCSECountsUsersPerClosure() {
        // |t| Tup(f("x"), g(t.0, |u| f("x") + (u + f("x"))))
        // Only the inner closure uses f("x") twice, so only the inner closure gets a variable.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPClosureExpression inner = b.lambda(b.i32(),
                u -> b.add(b.call("f", b.lit("x")), b.add(u, b.call("f", b.lit("x")))));
        DBSPClosureExpression closure = b.tuple(
                b.call("f", b.lit("x")), b.call("g", b.field(t, 0), inner)).closure(t);
        assertCseVariables(compiler, cse(compiler, closure), 1);
    }

    @Test
    public void testCSEDistinguishesTypes() {
        // Each pair of fields differs only in a type, so CSE may not merge them
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPType i128 = b.integer(DBSPTypeCode.INT128, false);
        DBSPType i64 = b.integer(DBSPTypeCode.INT64, false);
        DBSPVariablePath t = b.refVar(b.tup(i128, b.i32()));
        DBSPType decimal10 = b.decimal(10, 2);
        DBSPType decimal20 = b.decimal(20, 4);
        DBSPExpression toDecimal10 = b.unary(decimal10, DBSPOpcode.INTEGER_TO_DECIMAL, b.field(t, 0));
        DBSPExpression toDecimal20 = b.unary(decimal20, DBSPOpcode.INTEGER_TO_DECIMAL, b.field(t, 0));
        DBSPExpression onTuple = b.call("f", new DBSPTupleExpression(false, b.field(t, 1)));
        DBSPExpression onNullableTuple = b.call("f", new DBSPTupleExpression(true, b.field(t, 1)));
        DBSPExpression gI32 = new DBSPPath(new DBSPSimplePathSegment("g", b.i32())).toExpression();
        DBSPExpression gI64 = new DBSPPath(new DBSPSimplePathSegment("g", i64)).toExpression();
        DBSPExpression callI32 = new DBSPApplyExpression(gI32, b.i32(), b.field(t, 1));
        DBSPExpression callI64 = new DBSPApplyExpression(gI64, b.i32(), b.field(t, 1));
        DBSPClosureExpression closure = b.tuple(
                toDecimal10, toDecimal20, onTuple, onNullableTuple, callI32, callI64).closure(t);
        assertCseVariables(compiler, cse(compiler, closure), 0);
    }

    static DBSPExpression timeAddSub(DBSPType type, DBSPOpcode opcode, DBSPExpression left, DBSPExpression right) {
        return new DBSPTimeAddSub(CalciteObject.EMPTY, type, opcode, left, right);
    }

    static DBSPExpression hours(long hours) {
        return DBSPShortIntervalLiteral.fromMicroseconds(
                DBSPTypeShortInterval.Units.HOURS, hours * 3_600_000_000L, false);
    }

    @Test
    public void testCSETimeArithmetic() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPType timestamp = DBSPTypeTimestamp.create(false);

        // |t| Tup(f(t.0 - 1h), f(t.0 - 1h)): the calls are shared
        DBSPVariablePath t = b.refVar(b.tup(timestamp));
        DBSPExpression[] calls = new DBSPExpression[2];
        for (int i = 0; i < calls.length; i++)
            calls[i] = b.call("f", timeAddSub(timestamp, DBSPOpcode.SUB, b.field(t, 0), hours(1)));
        assertCseVariables(compiler, cse(compiler, b.tuple(calls).closure(t)), 1);

        // |u| Tup(g(u.0), g(u.0) + 1h), the bounds of a TUMBLE window: g(u.0) is shared
        DBSPVariablePath u = b.refVar(b.tup(timestamp));
        DBSPExpression bounds = b.tuple(
                b.call(timestamp, "g", b.field(u, 0)),
                timeAddSub(timestamp, DBSPOpcode.ADD, b.call(timestamp, "g", b.field(u, 0)), hours(1)));
        assertCseVariables(compiler, cse(compiler, bounds.closure(u)), 1);
    }

    @Test
    public void testCSEDistinguishesTimeArithmetic() {
        // Each expression differs from the others in the opcode, an operand, or the units of the result
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPType timestamp = DBSPTypeTimestamp.create(false);
        DBSPType days = new DBSPTypeShortInterval(CalciteObject.EMPTY, DBSPTypeShortInterval.Units.DAYS, false);
        DBSPType seconds = new DBSPTypeShortInterval(CalciteObject.EMPTY, DBSPTypeShortInterval.Units.SECONDS, false);
        DBSPVariablePath t = b.refVar(b.tup(timestamp, timestamp));
        DBSPExpression tuple = b.tuple(
                timeAddSub(timestamp, DBSPOpcode.ADD, b.field(t, 0), hours(1)),
                timeAddSub(timestamp, DBSPOpcode.SUB, b.field(t, 0), hours(1)),
                timeAddSub(timestamp, DBSPOpcode.SUB_SATURATING, b.field(t, 0), hours(1)),
                timeAddSub(timestamp, DBSPOpcode.SUB, b.field(t, 0), hours(2)),
                timeAddSub(timestamp, DBSPOpcode.SUB, b.field(t, 1), hours(1)),
                timeAddSub(days, DBSPOpcode.SUB, b.field(t, 0), b.field(t, 1)),
                timeAddSub(seconds, DBSPOpcode.SUB, b.field(t, 0), b.field(t, 1)));
        assertCseVariables(compiler, cse(compiler, tuple.closure(t)), 0);
    }

    /** A reference to the static that holds 'low' as a VARCHAR(width) */
    static DBSPExpression staticVarchar(DBSPCompiler compiler, int width) {
        DBSPType type = DBSPTypeString.create(CalciteObject.EMPTY, width, false, false);
        return new ImplementStatics(compiler, true)
                .apply(new DBSPStringLiteral(CalciteObject.EMPTY, type, Utf8String.fromJava("low")))
                .to(DBSPExpression.class);
    }

    @Test
    public void testStaticsWithDifferentTypes() {
        // The Rust type of a VARCHAR has no width, so both statics have the same name
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPExpression varchar4 = staticVarchar(compiler, 4);
        DBSPExpression varchar5 = staticVarchar(compiler, 5);
        Assert.assertEquals(varchar4.toString(), varchar5.toString());
        Assert.assertFalse(EquivalenceContext.equiv(varchar4, varchar5));
        Assert.assertTrue(EquivalenceContext.equiv(varchar4, staticVarchar(compiler, 4)));
    }

    @Test
    public void testCSEUsersWithoutNumber() {
        // |t| Tup(e + unwrap(t.1), e + unwrap(t.1)), where e = t.0 + 1.
        // Unwrap has no value number, so neither sum has one; e has two users.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32(), b.i32n()));
        DBSPExpression[] sums = new DBSPExpression[2];
        for (int i = 0; i < sums.length; i++) {
            DBSPExpression e = b.add(b.field(t, 0), b.lit(1));
            DBSPExpression unwrap = b.unwrap(b.field(t, 1));
            sums[i] = b.add(e, unwrap);
        }
        DBSPClosureExpression closure = b.tuple(sums).closure(t);
        assertCseVariables(compiler, cse(compiler, closure), 1);
    }

    @Test
    public void testCSEBlockInitializerAndResult() {
        // A let initializer and a block result each count as a user of f(t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        // |t| { let a = f(t.0); Tup(a, g(f(t.0))) }
        // After CSE:
        // |t: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| f(((*t).0)));
        // {
        //     let a: i32 = (*t_1);
        //     Tup2::new(a, g((*t_1)), )
        // }}
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPLetStatement a = new DBSPLetStatement("a", b.call("f", b.field(t, 0)));
        DBSPExpression initializer = new DBSPBlockExpression(Linq.list(a),
                b.tuple(a.getVarReference(), b.call("g", b.call("f", b.field(t, 0)))));
        IDBSPInnerNode result = cse(compiler, initializer.closure(t));
        assertCseVariables(compiler, result, 1);
        assertResolves(compiler, result);

        // |u| { let c = f(u.0); f(u.0) }
        // After CSE:
        // |u: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| f(((*u).0)));
        // {
        //     let c: i32 = (*t_1);
        //     (*t_1)
        // }}
        DBSPVariablePath u = b.refVar(b.tup(b.i32()));
        DBSPLetStatement c = new DBSPLetStatement("c", b.call("f", b.field(u, 0)));
        DBSPExpression last = new DBSPBlockExpression(Linq.list(c), b.call("f", b.field(u, 0)));
        result = cse(compiler, last.closure(u));
        assertCseVariables(compiler, result, 1);
        assertResolves(compiler, result);
    }

    /** True if 'node' contains a reference to a variable with the name of 'var' */
    static boolean uses(DBSPCompiler compiler, IDBSPInnerNode node, DBSPVariablePath var) {
        boolean[] found = new boolean[1];
        new InnerVisitor(compiler) {
            @Override
            public void postorder(DBSPVariablePath path) {
                if (path.variable.equals(var.variable))
                    found[0] = true;
            }
        }.apply(node);
        return found[0];
    }

    @Test
    public void testCSEInitializerAfterReturn() {
        // The LazyCell for f(t.0) is declared before the block, but the guard does not read it,
        // so f(t.0) is not evaluated when the block returns early
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        // |t| { if !c(t.0) { return None; } let a = f(t.0); Some(g(a, f(t.0))) }
        // After CSE:
        // |t: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| f(((*t).0)));
        // {
        //     (if (! c(((*t).0))) {
        //         return (i32?)null;
        //     });
        //     let a: i32 = (*t_1);
        //     Some(g(a, (*t_1)))
        // }}
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPExpression guard = new DBSPIfExpression(CalciteObject.EMPTY,
                b.call(b.bool(), "c", b.field(t, 0)).not(),
                new DBSPReturnExpression(CalciteObject.EMPTY, b.i32n().none()), null);
        DBSPLetStatement a = new DBSPLetStatement("a", b.call("f", b.field(t, 0)));
        DBSPExpression block = new DBSPBlockExpression(
                Linq.list(new DBSPExpressionStatement(guard), a),
                b.call("g", a.getVarReference(), b.call("f", b.field(t, 0))).some());
        IDBSPInnerNode result = cse(compiler, block.closure(t));
        assertCseVariables(compiler, result, 1);
        assertResolves(compiler, result);

        DBSPLetExpression cell = result.to(DBSPClosureExpression.class).body.to(DBSPLetExpression.class);
        DBSPBlockExpression translated = cell.consumer.to(DBSPBlockExpression.class);
        Assert.assertFalse(uses(compiler, translated.contents.get(0), cell.variable));
        Assert.assertTrue(uses(compiler, translated.contents.get(1), cell.variable));
    }

    static int countClones(DBSPCompiler compiler, IDBSPInnerNode node) {
        int[] count = new int[1];
        new InnerVisitor(compiler) {
            @Override
            public void postorder(DBSPCloneExpression expression) {
                count[0]++;
            }
        }.apply(node);
        return count[0];
    }

    @Test
    public void testCSEUnderWrappers() {
        // CSE does not share borrows, clones, or tuples; the expression that they wrap is shared instead
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        // |t| Tup(f(&h(t.0)), g(&h(t.0))), where h returns a String
        // After CSE:
        // |t: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| h(((*t).0)));
        // Tup2::new(f(&(*t_1)), g(&(*t_1)), )}
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPExpression borrowed = b.tuple(
                b.call("f", b.call(b.str(), "h", b.field(t, 0)).borrow()),
                b.call("g", b.call(b.str(), "h", b.field(t, 0)).borrow()));
        IDBSPInnerNode result = cse(compiler, borrowed.closure(t));
        assertCseVariables(compiler, result, 1);
        // The borrows read the cell without a clone
        Assert.assertEquals(0, countClones(compiler, result));

        // |u| Tup(f(h(u.0).clone()), g(h(u.0).clone()))
        // After CSE:
        // |u: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| h(((*u).0)));
        // Tup2::new(f(((*t_1).clone())), g(((*t_1).clone())), )}
        DBSPVariablePath u = b.refVar(b.tup(b.i32()));
        DBSPExpression cloned = b.tuple(
                b.call("f", b.call(b.str(), "h", b.field(u, 0)).applyClone()),
                b.call("g", b.call(b.str(), "h", b.field(u, 0)).applyClone()));
        result = cse(compiler, cloned.closure(u));
        assertCseVariables(compiler, result, 1);

        // |v| k(&h(v.0)) + k(&h(v.0))
        // Only k(&h(v.0)) gets a cell: h(v.0) has a single use, in the shared k(&h(v.0))
        // After CSE:
        // |v: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| k(&h(((*v).0))));
        // ((*t_1) + (*t_1))}
        DBSPVariablePath v = b.refVar(b.tup(b.i32()));
        DBSPExpression sum = b.add(
                b.call("k", b.call(b.str(), "h", b.field(v, 0)).borrow()),
                b.call("k", b.call(b.str(), "h", b.field(v, 0)).borrow()));
        result = cse(compiler, sum.closure(v));
        assertCseVariables(compiler, result, 1);

        // |w| Tup(h(w.0), h(w.0)): the tuple has no users, and each field is a use
        // After CSE:
        // |w: &Tup1<i32>|
        // {let t_1 = LazyCell::new(|| h(((*w).0)));
        // Tup2::new((*t_1), (*t_1), )}
        DBSPVariablePath w = b.refVar(b.tup(b.i32()));
        DBSPExpression pair = b.tuple(b.call("h", b.field(w, 0)), b.call("h", b.field(w, 0)));
        result = cse(compiler, pair.closure(w));
        assertCseVariables(compiler, result, 1);
    }

    @Test
    public void testCSEMutableVariables() {
        // |acc, vec: &mut Tup1<i32?>, row| Tup(f(acc.0), g(&mut acc), f(acc.0), h(vec), h(vec), f(row.0), f(row.0))
        // g can change acc between the two calls f(acc.0), and each call h(vec) can change vec.
        // Only f(row.0) is a common subexpression.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath acc = b.tup(b.i32n()).var();
        DBSPVariablePath vec = b.tup(b.i32n()).ref(true).var();
        DBSPVariablePath row = b.tup(b.i32n()).var();
        DBSPClosureExpression closure = b.tuple(
                b.call("f", acc.field(0)),
                b.call("g", acc.borrow(true)),
                b.call("f", acc.field(0)),
                b.call("h", vec),
                b.call("h", vec),
                b.call("f", row.field(0)),
                b.call("f", row.field(0))).closure(acc, vec, row);
        assertCseVariables(compiler, cse(compiler, closure), 1);
    }

    @Test
    public void testCSEMutableFieldBorrow() {
        // |acc, row| Tup(f(acc.0), g(&mut acc.0), f(acc.0), f(row.0), f(row.0))
        // g can change acc.0 between the two calls f(acc.0); only f(row.0) is a common subexpression.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath acc = b.tup(b.i32n()).var();
        DBSPVariablePath row = b.tup(b.i32n()).var();
        DBSPClosureExpression closure = b.tuple(
                b.call("f", acc.field(0)),
                b.call("g", acc.field(0).borrow(true)),
                b.call("f", acc.field(0)),
                b.call("f", row.field(0)),
                b.call("f", row.field(0))).closure(acc, row);
        assertCseVariables(compiler, cse(compiler, closure), 1);
    }

    @Test
    public void testCSEDecimalLiteral() {
        // |t| Tup(f(1.50), g(1.50))
        // A decimal literal is cheap, so CSE does not share it.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPType decimal = b.decimal(10, 2);
        DBSPExpression literal0 = b.lit(new BigDecimal("1.50"), decimal);
        DBSPExpression literal1 = b.lit(new BigDecimal("1.50"), decimal);
        DBSPClosureExpression closure = b.tuple(b.call("f", literal0), b.call("g", literal1)).closure(t);
        assertCseVariables(compiler, cse(compiler, closure), 0);
    }

    @Test
    public void testConstantCellBecomesStatic() {
        // |t| Tup(f("x"), f("x"), t.0)
        // CSE binds f("x") to a lazy cell; the static that holds f("x") replaces the cell:
        // static S0 = f("x");
        // |t| Tup(S0.clone(), S0.clone(), t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPClosureExpression closure = b.tuple(
                b.call("f", b.lit("x")), b.call("f", b.lit("x")), b.field(t, 0)).closure(t);
        IDBSPInnerNode withCell = cse(compiler, closure);
        assertCseVariables(compiler, withCell, 1);
        assertCellsBecomeStatics(compiler, withCell, closure);
    }

    @Test
    public void testConstantCellInLetStatement() {
        // |t| { let p = LazyCell::new(|| f("x")); Tup(*p, *p, t.0) }
        // The static that holds f("x") replaces the cell, and the block loses its let statement:
        // static S0 = f("x");
        // |t| { Tup(S0.clone(), S0.clone(), t.0) }
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPVariablePath p = new DBSPTypeLazy(b.i32()).var();
        DBSPLetStatement let = new DBSPLetStatement(p.variable, new DBSPLazyExpression(b.call("f", b.lit("x"))));
        DBSPClosureExpression withCell = new DBSPBlockExpression(Linq.list(let),
                b.tuple(p.deref(), p.deref(), b.field(t, 0))).closure(t);
        // |t| { Tup(f("x"), f("x"), t.0) }
        DBSPClosureExpression withoutCell = new DBSPBlockExpression(Linq.list(),
                b.tuple(b.call("f", b.lit("x")), b.call("f", b.lit("x")), b.field(t, 0))).closure(t);
        assertCellsBecomeStatics(compiler, withCell, withoutCell);
    }

    @Test
    public void testConstantCellInNestedClosure() {
        // |t| { let p = LazyCell::new(|| f("x")); Tup(*p, g(t.0, |u| u + *p)) }
        // The inner closure reads the cell of the outer closure:
        // static S0 = f("x");
        // |t| Tup(S0.clone(), g(t.0, |u| u + S0.clone()))
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPVariablePath p = new DBSPTypeLazy(b.i32()).var();
        DBSPClosureExpression inner = b.lambda(b.i32(), u -> b.add(u, p.deref()));
        DBSPExpression body = b.tuple(p.deref(), b.call("g", b.field(t, 0), inner));
        DBSPClosureExpression withCell = new DBSPLetExpression(
                p, new DBSPLazyExpression(b.call("f", b.lit("x"))), body).closure(t);
        // |t| Tup(f("x"), g(t.0, |u| u + f("x")))
        DBSPClosureExpression inlineInner = b.lambda(b.i32(), u -> b.add(u, b.call("f", b.lit("x"))));
        DBSPClosureExpression withoutCell = b.tuple(
                b.call("f", b.lit("x")), b.call("g", b.field(t, 0), inlineInner)).closure(t);
        assertCellsBecomeStatics(compiler, withCell, withoutCell);
    }

    @Test
    public void testCellWithClosureStays() {
        // |t| { let p = LazyCell::new(|| |u| u); let q = LazyCell::new(|| Tup(1, |u| u)); Tup(t.0, *p, *q) }
        // A static never holds a closure or a tuple with a closure field, so both cells stay,
        // and there are no statics.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPExpression closureValue = b.lambda(b.i32(), u -> u);
        DBSPExpression tupleValue = b.tuple(b.lit(1), b.lambda(b.i32(), u -> u));
        DBSPVariablePath p = new DBSPTypeLazy(closureValue.getType()).var();
        DBSPVariablePath q = new DBSPTypeLazy(tupleValue.getType()).var();
        DBSPExpression body = b.tuple(b.field(t, 0), p.deref(), q.deref());
        DBSPExpression lets = new DBSPLetExpression(p, new DBSPLazyExpression(closureValue),
                new DBSPLetExpression(q, new DBSPLazyExpression(tupleValue), body));
        DBSPClosureExpression closure = lets.closure(t);
        for (boolean declare : new boolean[] { true, false }) {
            IDBSPInnerNode result = new ImplementStatics(compiler, declare).apply(closure);
            assertCseVariables(compiler, result, 2);
        }
    }

    /** Apply ImplementStatics to 'closure', which returns a tuple.
     * The first field of the result only clones a static, and the result has no lazy cells.
     * @return The declarations created. */
    static List<DBSPStaticItem> assertFirstFieldIsStatic(DBSPCompiler compiler, IDBSPInnerNode closure) {
        List<DBSPStaticItem> declarations = List.of();
        for (boolean declare : new boolean[] { false, true }) {
            ImplementStatics statics = new ImplementStatics(compiler, declare);
            DBSPClosureExpression result = statics.apply(closure).to(DBSPClosureExpression.class);
            assertCseVariables(compiler, result, 0);
            assertResolves(compiler, result);
            DBSPExpression body = result.body;
            if (body.is(DBSPBlockExpression.class))
                body = body.to(DBSPBlockExpression.class).lastExpression;
            Assert.assertNotNull(body);
            DBSPExpression field = body.to(DBSPTupleExpression.class).get(0)
                    .to(DBSPCloneExpression.class).expression;
            Assert.assertTrue(declare ? field.is(DBSPPathExpression.class) : field.is(DBSPStaticExpression.class));
            declarations = statics.newDeclarations;
        }
        return declarations;
    }

    @Test
    public void testExpressionOverConstantVariable() {
        // The static for h(p, p) refers to the static that replaces p, declared before it:
        // static S0 = f("x");
        // static S1 = h(S0.clone(), S0.clone());
        // |t| Tup(S1.clone(), t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        // |t| { let p = LazyCell::new(|| f("x")) in Tup(h(*p, *p), t.0) }, made by CSE
        IDBSPInnerNode cell = cse(compiler, b.tuple(
                b.call("h", b.call("f", b.lit("x")), b.call("f", b.lit("x"))), b.field(t, 0)).closure(t));
        assertCseVariables(compiler, cell, 1);
        // |t| { let p = f("x") in Tup(h(p, p), t.0) }
        DBSPExpression let = b.let(b.call("f", b.lit("x")),
                p -> b.tuple(b.call("h", p, p.deepCopy()), b.field(t, 0))).closure(t);
        // |t| { let p = f("x"); Tup(h(p, p), t.0) }
        DBSPExpression block = b.block(b.call("f", b.lit("x")),
                p -> b.tuple(b.call("h", p, p.deepCopy()), b.field(t, 0))).closure(t);
        for (IDBSPInnerNode closure : Linq.list(cell, let, block)) {
            List<DBSPStaticItem> declarations = assertFirstFieldIsStatic(compiler, closure);
            Assert.assertEquals(2, declarations.size());
            DBSPExpression first = declarations.get(0).getReference().applyClone();
            Assert.assertTrue(EquivalenceContext.equiv(
                    b.call("h", first, first.deepCopy()), declarations.get(1).expression.initializer));
        }
    }

    @Test
    public void testClosureOverConstantVariable() {
        // |t| { let p = LazyCell::new(|| f("x")); Tup(g(1, |u| u + *p), t.0) }
        // The inner closure captures only a constant, so the call of g is constant:
        // static S0 = f("x");
        // static S1 = g(1, |u| u + S0.clone());
        // |t| Tup(S1.clone(), t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPVariablePath p = new DBSPTypeLazy(b.i32()).var();
        DBSPClosureExpression inner = b.lambda(b.i32(), u -> b.add(u, p.deref()));
        DBSPClosureExpression closure = new DBSPLetExpression(p, new DBSPLazyExpression(b.call("f", b.lit("x"))),
                b.tuple(b.call("g", b.lit(1), inner), b.field(t, 0))).closure(t);
        Assert.assertEquals(2, assertFirstFieldIsStatic(compiler, closure).size());
    }

    @Test
    public void testConstantLetExpression() {
        // |t| Tup(h({ let p = f("x") in p + p }), t.0)
        // One static holds the value of the call, and its initializer keeps the variable:
        // static S0 = h({ let p = f("x") in p + p });
        // |t| Tup(S0.clone(), t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPClosureExpression closure = b.closure(b.tup(b.i32()), t -> b.tuple(
                b.call("h", b.let(b.call("f", b.lit("x")), p -> b.add(p, p.deepCopy()))), b.field(t, 0)));
        List<DBSPStaticItem> declarations = assertFirstFieldIsStatic(compiler, closure);
        Assert.assertEquals(1, declarations.size());
        assertResolves(compiler, declarations.get(0).expression.initializer);
    }

    @Test
    public void testConstantConstructors() {
        // |t| Tup(h(ARRAY[f("x"), f("y")]), t.0), and the same for a MAP, a GEOMETRY point, and a VARIANT.
        // The value built from constants is constant, so the call is constant:
        // static S0 = h(ARRAY[f("x"), f("y")]);
        // |t| Tup(S0.clone(), t.0)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPExpression x = b.call("f", b.lit("x"));
        DBSPExpression y = b.call("f", b.lit("y"));
        for (DBSPExpression constructor : Linq.list(
                new DBSPArrayExpression(x, y),
                new DBSPMapExpression(new DBSPTypeMap(b.i32(), b.i32(), false), Linq.list(x, y)),
                new DBSPGeoPointConstructor(CalciteObject.EMPTY, x, y, DBSPTypeGeoPoint.INSTANCE),
                new DBSPVariantExpression(new DBSPArrayExpression(x, y)))) {
            DBSPClosureExpression closure = b.closure(b.tup(b.i32()), t -> b.tuple(
                    b.call("h", constructor), b.field(t, 0)));
            List<DBSPStaticItem> declarations = assertFirstFieldIsStatic(compiler, closure);
            Assert.assertEquals(1, declarations.size());
            Assert.assertTrue(EquivalenceContext.equiv(
                    b.call("h", constructor), declarations.get(0).expression.initializer));
        }
    }

    @Test
    public void testConstructorsThatStay() {
        // |t| Tup(ARRAY[f("x"), t.0], (VARIANT)null)
        // The array depends on the row, so only its first element becomes a static.
        // There is no static for a NULL value.
        // static S0 = f("x");
        // |t| Tup(ARRAY[S0.clone(), t.0], (VARIANT)null)
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPExpression x = b.call("f", b.lit("x"));
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPExpression none = new DBSPVariantExpression(null, true);
        DBSPClosureExpression closure = b.tuple(new DBSPArrayExpression(x, b.field(t, 0)), none).closure(t);
        ImplementStatics statics = new ImplementStatics(compiler, true);
        DBSPExpression result = statics.apply(closure).to(DBSPExpression.class);
        Assert.assertEquals(1, statics.newDeclarations.size());
        DBSPExpression x0 = statics.newDeclarations.get(0).getReference().applyClone();
        Assert.assertTrue(EquivalenceContext.equiv(
                b.tuple(new DBSPArrayExpression(x0, b.field(t, 0)), none).closure(t), result));
    }

    @Test
    public void testVariablesThatStay() {
        // |t| { let mut p = 1; let q = h(t.0); Tup(h(p), h(q)) }
        // A mutable variable is not constant, and neither is a value that depends on the row,
        // so there are no statics.
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPVariablePath t = b.refVar(b.tup(b.i32()));
        DBSPVariablePath p = b.i32().var();
        DBSPVariablePath q = b.i32().var();
        DBSPClosureExpression closure = new DBSPBlockExpression(Linq.list(
                new DBSPLetStatement(p.variable, b.lit(1), true),
                new DBSPLetStatement(q.variable, b.call("h", b.field(t, 0)))),
                b.tuple(b.call("h", p), b.call("h", q))).closure(t);
        ImplementStatics statics = new ImplementStatics(compiler, true);
        Assert.assertTrue(EquivalenceContext.equiv(closure, statics.apply(closure).to(DBSPExpression.class)));
        Assert.assertTrue(statics.newDeclarations.isEmpty());
    }

    @Test
    public void testConditionalCSE() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPClosureExpression closure = b.closure(b.tup(b.i32n(), b.i32n(), b.i32n()), t -> {
            DBSPExpression cond = b.binary(DBSPOpcode.GTE, b.field(t, 0), b.lit(1))
                    .wrapBoolIfNeeded();
            DBSPExpression un = b.neg(b.field(t, 1));
            return b.tuple(
                    b.ifThenElse(cond, un, b.field(t, 2)),
                    b.ifThenElse(cond, b.field(t, 2), un));
        });
        // Find 2 common subexpressions
        assertCseVariables(compiler, cse(compiler, closure), 2);
    }

    @Test
    public void testEquiv() {
        DBSPExpression zero0 = b.lit(0);
        DBSPType i32 = zero0.getType();
        DBSPExpression zero1 = b.lit(0);
        Assert.assertTrue(EquivalenceContext.equiv(zero0, zero1));

        DBSPExpression one = b.lit(1);
        Assert.assertFalse(EquivalenceContext.equiv(zero0, one));

        DBSPExpression plus0 = b.add(zero0, one);
        DBSPExpression plus1 = b.add(zero1, one);
        Assert.assertTrue(EquivalenceContext.equiv(plus0, plus1));

        DBSPExpression plus2 = b.add(one, one);
        Assert.assertFalse(EquivalenceContext.equiv(plus2, plus1));

        DBSPVariablePath var0 = new DBSPVariablePath("x", i32);
        DBSPVariablePath var1 = new DBSPVariablePath("y", i32);
        // Expressions cannot have free variables
        Assert.assertThrows(InternalCompilerError.class, () -> EquivalenceContext.equiv(var0, var1));
    }

    @SuppressWarnings("SuspiciousNameCombination")
    @Test
    public void testLambdas() {
        DBSPType i32 = b.i32();
        DBSPVariablePath x = new DBSPVariablePath("x", i32);
        DBSPExpression id0 = x.closure(x);

        DBSPVariablePath x1 = new DBSPVariablePath("x", i32);
        DBSPExpression id1 = x1.closure(x1);
        Assert.assertTrue(EquivalenceContext.equiv(id0, id1));

        DBSPVariablePath y = new DBSPVariablePath("y", i32);
        DBSPExpression id2 = y.closure(y);
        Assert.assertTrue(EquivalenceContext.equiv(id0, id2));

        DBSPVariablePath x2 = new DBSPVariablePath("x", i32);
        DBSPVariablePath y2 = new DBSPVariablePath("y", i32);
        DBSPExpression plus0 = b.add(x2, y2);
        DBSPExpression lambda0 = plus0.closure(x2, y2);

        DBSPVariablePath x3 = new DBSPVariablePath("x", i32);
        DBSPVariablePath y3 = new DBSPVariablePath("y", i32);
        DBSPExpression plus1 = b.add(y3, x3);
        DBSPExpression lambda1 = plus1.closure(x3, y3);
        // Compiler doesn't know that ADD is commutative
        Assert.assertFalse(EquivalenceContext.equiv(lambda0, lambda1));

        DBSPVariablePath x4 = new DBSPVariablePath("x", i32);
        DBSPVariablePath y4 = new DBSPVariablePath("y", i32);
        DBSPExpression plus1_1 = b.add(x4, y4);
        DBSPExpression lambda2 = plus1_1.closure(x4, y4);
        Assert.assertTrue(EquivalenceContext.equiv(lambda0, lambda2));

        DBSPLetStatement stat0 = new DBSPLetStatement("z", plus0);
        DBSPBlockExpression block0 = new DBSPBlockExpression(Linq.list(stat0), stat0.getVarReference());
        DBSPLetStatement stat1 = new DBSPLetStatement("w", plus1);
        DBSPBlockExpression block1 = new DBSPBlockExpression(Linq.list(stat1), stat1.getVarReference());
        DBSPExpression blockLambda0 = block0.closure(
                x.to(DBSPVariablePath.class),
                y.deepCopy().to(DBSPVariablePath.class));
        DBSPExpression blockLambda1 = block1.closure(
                y.deepCopy().to(DBSPVariablePath.class),
                x.deepCopy().to(DBSPVariablePath.class));
        Assert.assertTrue(EquivalenceContext.equiv(blockLambda0, blockLambda1));

        DBSPTypeTuple ii = b.tup(i32, i32);
        DBSPTypeTuple iii = b.tup(i32, i32, i32);
        DBSPVariablePath x5 = new DBSPVariablePath("x", ii);
        DBSPVariablePath y5 = new DBSPVariablePath("y", iii);
        DBSPExpression x0 = x5.field(0).closure(x5);
        DBSPExpression y0 = y5.field(0).closure(y5);
        Assert.assertFalse(EquivalenceContext.equiv(x0, y0));
    }
}
