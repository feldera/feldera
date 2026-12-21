package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.util.Linq;

import javax.annotation.Nullable;

/** The type of a closure expression, with the waterline information of its body */
public class ClosureMaybeHasWaterline
        extends BaseMaybeHasWaterline
        implements IMaybeHasWaterline {
    private final IMaybeHasWaterline bodyType;
    /** Parameters of the original closure whose waterlines are represented */
    private final DBSPParameter[] params;
    /** Parameters of the projected closure, containing only the fields of the input that
     * have a waterline */
    private final DBSPParameter[] projectedParameters;

    public ClosureMaybeHasWaterline(IMaybeHasWaterline bodyType,
                               DBSPParameter[] params,
                               DBSPParameter[] projectedParameters) {
        this.bodyType = bodyType;
        this.params = params;
        this.projectedParameters = projectedParameters;
    }

    @Override
    public DBSPType getType() {
        return new DBSPTypeFunction(this.bodyType.getType(), parameterTypes(this.params));
    }

    public IMaybeHasWaterline getBodyType() {
        return this.bodyType;
    }

    @Nullable
    @Override
    public DBSPType getProjectedType() {
        DBSPType pBodyType = this.bodyType.getProjectedType();
        if (pBodyType == null)
            return null;
        return new DBSPTypeFunction(pBodyType, parameterTypes(this.projectedParameters));
    }

    static DBSPType[] parameterTypes(DBSPParameter[] params) {
        return Linq.map(params, p -> p.type, DBSPType.class);
    }

    @Override
    public DBSPExpression projectExpression(DBSPExpression source) {
        throw new InternalCompilerError("Projecting a closure");
    }

    @Override
    public IMaybeHasWaterline withMaybeNull(boolean maybeNull) {
        throw new UnsupportedException(this.getType().getNode());
    }

    @Override
    public IMaybeHasWaterline union(IMaybeHasWaterline other) {
        throw new InternalCompilerError("'union' called on a ClosureMaybeHasWaterline");
    }

    @Override
    public IMaybeHasWaterline intersection(IMaybeHasWaterline other) {
        throw new InternalCompilerError("'intersection' called on a ClosureMaybeHasWaterline");
    }

    @Override
    public boolean mayHaveWaterline() {
        return this.bodyType.mayHaveWaterline();
    }

    @Override
    public String toString() {
        StringBuilder builder = new StringBuilder();
        builder.append("ClosureMaybeHasWaterline(|");
        for (DBSPParameter param: this.projectedParameters)
            builder.append(param.type).append(",");
        builder.append("| -> ")
                .append(this.bodyType)
                .append(")");
        return builder.toString();
    }
}
