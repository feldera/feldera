package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBorrowExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPSomeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

/** Checks that an expression is strict: it evaluates to NULL when any of the values that it
 * reads is NULL.  The values that an expression reads are its free variables and the fields
 * that it takes from them: {@code (*t).0 + (*t).1} reads two fields of the row {@code t}.
 * This is the definition of {@link DBSPOpcode#isStrict()} for one operation, applied to a
 * whole expression.  An expression that crashes for a NULL is not strict.
 * Strictness says nothing about values that are not NULL: a strict expression can be NULL
 * for them, as PARSE_TIMESTAMP is for a string that it cannot convert.
 *
 * <p>The check is conservative.  It accepts an expression only if each part is one of:
 * <ul>
 * <li>A unary or binary operation with a strict opcode.
 * <li>A cast, except a cast of a nullable value to a type that is not nullable, which fails
 *     for NULL.
 * <li>A read of a variable or of a field, a dereference, a borrow, a clone, a literal, or
 *     {@code Some}.
 * <li>A function call with no nullable argument.  The expression does not say whether a
 *     function is strict.
 * </ul> */
public class IsStrict extends InnerVisitor {
    boolean strict = true;

    public IsStrict(DBSPCompiler compiler) {
        super(compiler);
    }

    @Override
    public VisitDecision preorder(DBSPType type) {
        return VisitDecision.STOP;
    }

    /** Records that the expression is not strict; the visit does not go into the current part. */
    VisitDecision notStrict() {
        this.strict = false;
        return VisitDecision.STOP;
    }

    /** Every kind of expression without a method of its own in this class. */
    @Override
    public VisitDecision preorder(DBSPExpression expression) {
        return this.notStrict();
    }

    VisitDecision operation(DBSPOpcode opcode) {
        if (!opcode.isStrict())
            return this.notStrict();
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPBinaryExpression expression) {
        return this.operation(expression.opcode);
    }

    @Override
    public VisitDecision preorder(DBSPUnaryExpression expression) {
        return this.operation(expression.opcode);
    }

    @Override
    public VisitDecision preorder(DBSPTimeAddSub expression) {
        return this.operation(expression.opcode);
    }

    @Override
    public VisitDecision preorder(DBSPCastExpression expression) {
        if (expression.source.getType().mayBeNull && !expression.getType().mayBeNull)
            return this.notStrict();
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPApplyExpression expression) {
        for (DBSPExpression argument : expression.arguments) {
            if (argument.getType().mayBeNull)
                return this.notStrict();
            argument.accept(this);
        }
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPVariablePath expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPFieldExpression expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPDerefExpression expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPBorrowExpression expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPCloneExpression expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPSomeExpression expression) {
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPLiteral expression) {
        return VisitDecision.CONTINUE;
    }

    /** True if {@code expression} is strict. */
    public static boolean check(DBSPCompiler compiler, DBSPExpression expression) {
        IsStrict visitor = new IsStrict(compiler);
        visitor.apply(expression);
        return visitor.strict;
    }
}
