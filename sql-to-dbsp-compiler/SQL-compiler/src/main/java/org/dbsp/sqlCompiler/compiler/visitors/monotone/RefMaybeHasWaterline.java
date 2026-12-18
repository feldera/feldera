package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

import javax.annotation.Nullable;

/** A reference to a type that may have a waterline */
public class RefMaybeHasWaterline
        extends BaseMaybeHasWaterline
        implements IMaybeHasWaterline {
    final DBSPType type;
    final IMaybeHasWaterline base;

    public RefMaybeHasWaterline(IMaybeHasWaterline base) {
        this.base = base;
        this.type = base.getType().ref();
    }

    @Override
    public IMaybeHasWaterline withMaybeNull(boolean maybeNull) {
        if (maybeNull)
            throw new UnsupportedException(this.type.getNode());
        return this;
    }

    @Override
    public DBSPType getType() {
        return this.type;
    }

    @Nullable
    @Override
    public DBSPType getProjectedType() {
        DBSPType type = this.base.getProjectedType();
        if (type == null)
            return null;
        return type.ref();
    }

    @Override
    public boolean mayHaveWaterline() {
        return this.base.mayHaveWaterline();
    }

    @Override
    public DBSPExpression projectExpression(DBSPExpression source) {
        return this.base.projectExpression(source.deref()).borrow();
    }

    @Override
    public IMaybeHasWaterline union(IMaybeHasWaterline other) {
        return new RefMaybeHasWaterline(this.base.union(other.to(RefMaybeHasWaterline.class).base));
    }

    @Override
    public IMaybeHasWaterline intersection(IMaybeHasWaterline other) {
        return new RefMaybeHasWaterline(this.base.intersection(other.to(RefMaybeHasWaterline.class).base));
    }

    @Override
    public String toString() {
        return "Ref(" + this.base + ")";
    }
}
