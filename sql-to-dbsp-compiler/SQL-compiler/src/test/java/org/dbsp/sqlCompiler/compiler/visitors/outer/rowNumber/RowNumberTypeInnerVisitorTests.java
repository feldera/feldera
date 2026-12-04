package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.ExpressionBuilder;
import org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber.RowTypeValue.AbstractRowType;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPReturnExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI64Literal;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Set;

/** Tests for {@link RowNumberTypeInnerVisitor} on closures that the tests build.  The parameter
 * x of each closure holds the numbers of one row number operator. */
public class RowNumberTypeInnerVisitorTests extends BaseSQLTests {
    final ExpressionBuilder b = new ExpressionBuilder();
    final DBSPType i64 = this.b.integer(DBSPTypeCode.INT64, false);
    final DBSPType i64n = this.b.integer(DBSPTypeCode.INT64, true);
    /** The interpreter does not read the operator of an abstract value */
    final AbstractRowType number = new AbstractRowType(null);

    /** Analyzes a closure whose parameter holds the numbers. */
    private RowNumberTypeInnerVisitor analyze(DBSPClosureExpression closure) {
        RowNumberTypeInnerVisitor interpreter = new RowNumberTypeInnerVisitor(this.testCompiler());
        interpreter.analyze(closure, List.of(this.number));
        return interpreter;
    }

    /** The result is a tuple that holds the numbers, and the numbers typecheck. */
    private void copies(DBSPClosureExpression closure) {
        RowNumberTypeInnerVisitor interpreter = new RowNumberTypeInnerVisitor(this.testCompiler());
        RowTypeValue result = interpreter.analyze(closure, List.of(this.number));
        Assert.assertEquals(new RowTypeValue.Tuple(List.of(this.number)), result);
        Assert.assertEquals(Set.of(), interpreter.failed);
    }

    /** The numbers fail to typecheck. */
    private void fails(DBSPClosureExpression closure) {
        Assert.assertEquals(Set.of(this.number), this.analyze(closure).failed);
    }

    /** |x| let y = x; (y,) */
    @Test
    public void letCopies() {
        this.copies(this.b.lambda(this.i64, x -> this.b.let(x, y -> this.b.tuple(y))));
    }

    /** |x| let y = x; (y + 1,) */
    @Test
    public void letArithmetic() {
        this.fails(this.b.lambda(this.i64,
                x -> this.b.let(x, y -> this.b.tuple(this.b.add(y, new DBSPI64Literal(1))))));
    }

    /** |x| (if true { None } else { Some(x) },): the result holds x or None. */
    @Test
    public void noneBranch() {
        this.copies(this.b.lambda(this.i64, x -> this.b.tuple(
                this.b.ifThenElse(new DBSPBoolLiteral(true), this.i64n.none(), x.some()))));
    }

    /** |x| (if true { x } else { 0 },): the result may hold another value. */
    @Test
    public void ifMeet() {
        this.fails(this.b.lambda(this.i64, x -> this.b.tuple(
                this.b.ifThenElse(new DBSPBoolLiteral(true), x, new DBSPI64Literal(0)))));
    }

    /** COALESCE(x, x) holds x; COALESCE(x, 0) may hold another value. */
    @Test
    public void coalesce() {
        this.copies(this.b.lambda(this.i64,
                x -> this.b.tuple(this.b.binary(DBSPOpcode.COALESCE, x, x))));
        this.fails(this.b.lambda(this.i64,
                x -> this.b.tuple(this.b.binary(DBSPOpcode.COALESCE, x, new DBSPI64Literal(0)))));
    }

    /** |x| { let y = x; 0 }: dropping a value is legal. */
    @Test
    public void unusedVariable() {
        RowNumberTypeInnerVisitor interpreter = this.analyze(
                this.b.lambda(this.i64, x -> this.b.block(x, y -> new DBSPI64Literal(0))));
        Assert.assertEquals(Set.of(), interpreter.failed);
    }

    /** |x| (f(x),): no rule reads the argument of a call. */
    @Test
    public void callWithoutRule() {
        this.fails(this.b.lambda(this.i64, x -> this.b.tuple(this.b.call("f", x))));
    }

    /** |x| { return 0; (x,) }: the result of the closure is not the value of its body. */
    @Test
    public void returnInClosure() {
        this.fails(this.b.lambda(this.i64, x -> new DBSPBlockExpression(
                List.of(new DBSPExpressionStatement(
                        new DBSPReturnExpression(CalciteObject.EMPTY, new DBSPI64Literal(0)))),
                this.b.tuple(x))));
    }
}
