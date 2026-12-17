package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

import javax.annotation.Nullable;

/** A scalar type whose value has a waterline */
public class HasWaterline extends ScalarMaybeHasWaterline {
    public HasWaterline(DBSPType type) {
        super(type);
    }

    @Override
    @Nullable public DBSPType getProjectedType() {
        return this.type.withMayBeNull(false);
    }

    @Override
    public boolean mayHaveWaterline() {
        return true;
    }

    @Override
    public IMaybeHasWaterline copyWaterline(DBSPType type) {
        return new HasWaterline(type);
    }

    @Override
    public DBSPExpression projectExpression(DBSPExpression source) {
        return source;
    }

    @Override
    public IMaybeHasWaterline withMaybeNull(boolean maybeNull) {
        return new HasWaterline(this.type.withMayBeNull(maybeNull));
    }

    @Override
    public IMaybeHasWaterline union(IMaybeHasWaterline other) {
        return this;
    }

    @Override
    public IMaybeHasWaterline intersection(IMaybeHasWaterline other) {
        return other;
    }

    @Override
    public String toString() {
        return "M(" + this.type + ")";
    }
}
