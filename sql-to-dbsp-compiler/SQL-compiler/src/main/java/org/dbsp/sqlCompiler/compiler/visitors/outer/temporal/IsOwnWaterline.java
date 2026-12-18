package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineTransferFunctions;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

/** Checks that the value of an expression over a clock is equal to its own waterline.
 * Such a value never decreases, because a waterline never decreases.
 *
 * <p>A clock is equal to its own waterline.  The waterline analysis gives an expression a
 * waterline at or below its value.  The two are equal when, for each operation in the
 * expression, the analysis computes the waterline of the result with the same operation on the
 * waterlines of all the operands.  The rule for {@code GREATEST(c, x)} uses only the waterline
 * of {@code c} when {@code x} has none: then the value follows {@code x}, above the waterline,
 * and can decrease.
 *
 * <p>The check requires a waterline for the expression, and for each operation inside it:
 * <ul>
 * <li>Arithmetic, MIN and MAX: a waterline for both operands.
 * <li>MIN and MAX that ignore NULL: also operands that are never NULL.  With a NULL operand
 *     the result is the other operand, and the waterline is not.
 * <li>A tuple: a waterline for every field.
 * <li>Any other binary operation fails the check.  The waterline of COALESCE is the smaller
 *     waterline of its operands, and no other operation has a waterline.
 * </ul> */
class IsOwnWaterline extends InnerVisitor {
    final WaterlineTransferFunctions mono;
    /** False when the expression is not known to be equal to its waterline */
    boolean result = true;

    IsOwnWaterline(WaterlineTransferFunctions mono) {
        super(mono.compiler);
        this.mono = mono;
    }

    void requireWaterline(DBSPExpression expression) {
        WaterlineExpression me = this.mono.maybeGet(expression);
        if (me == null || !me.mayHaveWaterline())
            this.result = false;
    }

    @Override
    public VisitDecision preorder(DBSPType type) {
        return VisitDecision.STOP;
    }

    @Override
    public void postorder(DBSPBinaryExpression expression) {
        switch (expression.opcode) {
            case ADD, SUB, MUL, DIV, MUL_INTERVAL, DIV_INTERVAL, MIN, MAX, MAX_NULL_WINS,
                 U64_TO_BINARY, U128_TO_BINARY -> {
                this.requireWaterline(expression.left);
                this.requireWaterline(expression.right);
            }
            case MIN_IGNORE_NULLS, MAX_IGNORE_NULLS -> {
                this.requireWaterline(expression.left);
                this.requireWaterline(expression.right);
                if (expression.left.getType().mayBeNull || expression.right.getType().mayBeNull)
                    this.result = false;
            }
            default -> this.result = false;
        }
    }

    @Override
    public void postorder(DBSPTimeAddSub expression) {
        this.requireWaterline(expression.left);
        this.requireWaterline(expression.right);
    }

    @Override
    public void postorder(DBSPBaseTupleExpression expression) {
        if (expression.fields == null)
            return;
        for (DBSPExpression field : expression.fields)
            this.requireWaterline(field);
    }

    /** True if the value of {@code expression} is equal to its own waterline.
     * @param mono The waterline analysis of {@code expression} and of the expressions inside it. */
    static boolean check(WaterlineTransferFunctions mono, DBSPExpression expression) {
        IsOwnWaterline visitor = new IsOwnWaterline(mono);
        visitor.requireWaterline(expression);
        visitor.apply(expression);
        return visitor.result;
    }
}
