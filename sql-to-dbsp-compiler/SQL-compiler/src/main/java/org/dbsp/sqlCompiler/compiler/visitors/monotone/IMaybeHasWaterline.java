package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.util.ICastable;
import org.dbsp.util.IHasId;

import javax.annotation.Nullable;
import java.util.List;

/** A type with the information which of its parts have a waterline.
 *
 * <p>For a column of a stream, the waterline at a step is a lower bound of the column in every
 * row that the stream inserts or deletes at a later step; a NULL in the column has no bound.
 * A waterline never decreases and is never NULL.
 *
 * <p>A value that has a waterline can decrease: {@code GREATEST(ts, x)} has the waterline of
 * {@code ts} for any {@code x}. */
public interface IMaybeHasWaterline extends ICastable, IHasId {
    /** The type whose waterlines are represented */
    DBSPType getType();
    /** A type that contains only the fields of this type that have a waterline, none of them
     * nullable: the type of a waterline, which is never NULL.  May return 'null' if no component
     * of the type has a waterline. */
    @Nullable
    DBSPType getProjectedType();
    /** True if some part of the type has a waterline */
    boolean mayHaveWaterline();
    /** Copy the waterline information of the current type */
    default IMaybeHasWaterline copyWaterline(DBSPType type) {
        return this.to(ScalarMaybeHasWaterline.class).copyWaterline(type);
    }
    DBSPExpression projectExpression(DBSPExpression source);

    IMaybeHasWaterline withMaybeNull(boolean maybeNull);

    /** Given two types, create a type that is the "union",
     * i.e., a field has a waterline if it has one in *either* type. */
    IMaybeHasWaterline union(IMaybeHasWaterline other);

    /** Given two types, create a type that is the "intersection",
     * i.e., a field has a waterline if it has one in *both* types. */
    IMaybeHasWaterline intersection(IMaybeHasWaterline other);

    static IMaybeHasWaterline intersection(List<IMaybeHasWaterline> types) {
        IMaybeHasWaterline result = types.get(0);
        for (int i = 1; i < types.size(); i++)
            result = result.intersection(types.get(i));
        return result;
    }
}
