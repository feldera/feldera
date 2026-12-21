package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.Objects;

/** An expression, the parts of its type that have a waterline, and the expression that computes
 * the waterline */
public class WaterlineExpression {
    static long crtId = 0;

    final long id;
    /** Original expression which is represented */
    final DBSPExpression expression;
    /** The type of the expression, with the parts that have a waterline */
    final IMaybeHasWaterline type;
    /** Computes the waterlines of the parts of the expression that have one, from the waterlines
     * of the values that the expression reads.  It contains only parts of the original expression.
     * Null if no part has a waterline. */
    @Nullable final DBSPExpression reducedExpression;

    public WaterlineExpression(DBSPExpression expression, IMaybeHasWaterline type,
                              @Nullable DBSPExpression reducedExpression) {
        this.expression = expression;
        this.type = type;
        this.reducedExpression = reducedExpression;
        this.id = crtId++;
        DBSPType expressionType = expression.getType();
        DBSPType waterlineType = type.getType();
        Utilities.enforce(expressionType.sameType(waterlineType),
                () -> "Types differ\n" + expressionType + " and\n" + waterlineType);
    }

    public DBSPExpression getReducedExpression() {
        return Objects.requireNonNull(this.reducedExpression);
    }

    public IMaybeHasWaterline getWaterlineType() {
        return this.type;
    }

    public boolean mayHaveWaterline() {
        return this.getWaterlineType().mayHaveWaterline();
    }

    public IMaybeHasWaterline copyWaterline(DBSPType type) {
        return this.getWaterlineType().copyWaterline(type);
    }

    @Override
    public String toString() {
        return "ME(" + this.id + "): " + this.expression + ": " + this.type + " /" +
                this.reducedExpression + ": " +
                (this.reducedExpression != null ? this.reducedExpression.getType() : "");
    }
}
