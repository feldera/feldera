package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPComparatorType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeUser;
import org.dbsp.util.Linq;

import javax.annotation.Nullable;

/** A scalar type whose value has no waterline. */
public class NoWaterline extends ScalarMaybeHasWaterline {
    public NoWaterline(DBSPType type) {
        super(type);
    }

    static TupleMaybeHasWaterline noWaterlineTuple(DBSPTypeTupleBase tuple) {
        return new TupleMaybeHasWaterline(
                Linq.map(Linq.list(tuple.tupFields), NoWaterline::noWaterline), tuple.isRaw(), tuple.mayBeNull);
    }

    /** Create a version of the specified type where no part has a waterline */
    public static IMaybeHasWaterline noWaterline(DBSPType type) {
        if (type.is(DBSPTypeBaseType.class) || type.is(DBSPTypeArray.class) ||
                type.is(DBSPTypeMap.class) || type.is(DBSPTypeAny.class) ||
                type.is(DBSPComparatorType.class) || type.is(DBSPTypeFunction.class) ||
                type.is(DBSPTypeUser.class)) {
            return new NoWaterline(type);
        } else if (type.is(DBSPTypeTupleBase.class)) {
            return noWaterlineTuple(type.to(DBSPTypeTupleBase.class));
        } else if (type.is(DBSPTypeRef.class)) {
            return new RefMaybeHasWaterline(noWaterline(type.to(DBSPTypeRef.class).type));
        }
        throw new UnsupportedException("Creating a non-waterline type from " + type, type.getNode());
    }

    @Override
    @Nullable
    public DBSPType getProjectedType() {
        return null;
    }

    @Override
    public boolean mayHaveWaterline() {
        return false;
    }

    @Override
    public IMaybeHasWaterline copyWaterline(DBSPType type) {
        return new NoWaterline(type);
    }

    @Override
    public DBSPExpression projectExpression(DBSPExpression source) {
        throw new InternalCompilerError("Projecting a non-waterline type " + this);
    }

    @Override
    public IMaybeHasWaterline withMaybeNull(boolean maybeNull) {
        return new NoWaterline(this.type.withMayBeNull(maybeNull));
    }

    @Override
    public IMaybeHasWaterline union(IMaybeHasWaterline other) {
        return other;
    }

    @Override
    public IMaybeHasWaterline intersection(IMaybeHasWaterline other) {
        return this;
    }

    @Override
    public String toString() {
        return this.type.toString();
    }
}
