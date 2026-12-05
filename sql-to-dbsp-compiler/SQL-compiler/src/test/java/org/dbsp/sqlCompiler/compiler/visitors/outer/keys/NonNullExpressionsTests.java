package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.ExpressionBuilder;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullExpressions.Scalar;
import org.dbsp.sqlCompiler.ir.expression.DBSPAssignmentExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPReturnExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

/** Tests for {@link NonNullExpressions} on closures that the tests build.  The parameter x of each
 * closure has a nullable type and is never NULL. */
public class NonNullExpressionsTests extends BaseSQLTests {
    final ExpressionBuilder b = new ExpressionBuilder();
    final DBSPType i32n = this.b.i32n();

    /** True if the result of the closure is never NULL. */
    private boolean nonNull(DBSPClosureExpression closure) {
        NonNullExpressions interpreter = new NonNullExpressions(
                this.testCompiler(), Map.of(closure.parameters[0], Scalar.NON_NULL));
        return interpreter.analyze(closure).nonNull();
    }

    /** |x| { let y = x; y } */
    @Test
    public void letCopies() {
        Assert.assertTrue(this.nonNull(this.b.lambda(this.i32n, x -> this.b.block(x, y -> y))));
    }

    /** |x| { let mut y = x; y = None; y }: y holds NULL after the assignment. */
    @Test
    public void assignment() {
        Assert.assertFalse(this.nonNull(this.b.lambda(this.i32n, x -> {
            DBSPVariablePath y = this.i32n.var();
            DBSPStatement let = new DBSPLetStatement(y.variable, x, true);
            DBSPStatement assign = new DBSPExpressionStatement(new DBSPAssignmentExpression(y, this.i32n.none()));
            return new DBSPBlockExpression(List.of(let, assign), y.deepCopy());
        })));
    }

    /** |x| { return None; x }: the result is NULL. */
    @Test
    public void earlyReturn() {
        Assert.assertFalse(this.nonNull(this.b.lambda(this.i32n, x -> new DBSPBlockExpression(
                List.of(new DBSPExpressionStatement(new DBSPReturnExpression(CalciteObject.EMPTY, this.i32n.none()))),
                x))));
    }
}
