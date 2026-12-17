package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;

/** A tuple type that records for each field whether the field has a waterline */
public class TupleMaybeHasWaterline
        extends BaseMaybeHasWaterline
        implements IMaybeHasWaterline {
    final List<IMaybeHasWaterline> fields;
    public final boolean raw;
    final DBSPTypeTupleBase type;
    final boolean anyMonotone;
    public final boolean mayBeNull;

    public TupleMaybeHasWaterline(List<IMaybeHasWaterline> fields, boolean raw, boolean mayBeNull) {
        this.fields = fields;
        this.raw = raw;
        this.mayBeNull = mayBeNull;
        List<DBSPType> fieldTypes = Linq.map(fields, IMaybeHasWaterline::getType);
        // An empty tuple always has a waterline
        this.anyMonotone = Linq.any(fields, IMaybeHasWaterline::mayHaveWaterline) ||
                // Tup0<> has a waterline, but Option<Tup0> does not.
                (fields.isEmpty() && !mayBeNull);
        if (raw) {
            Utilities.enforce(!mayBeNull);
            this.type = new DBSPTypeRawTuple(CalciteObject.EMPTY, fieldTypes);
        } else {
            this.type = new DBSPTypeTuple(CalciteObject.EMPTY, mayBeNull, fieldTypes);
        }
    }

    /** Create a tuple type where no field has a waterline */
    public static TupleMaybeHasWaterline noWaterlineFields(DBSPTypeTupleBase tuple) {
        int keySize = tuple.size();
        List<IMaybeHasWaterline> parts = new ArrayList<>();
        for (int i = 0; i < keySize; i++)
            parts.add(NoWaterline.noWaterline(tuple.getFieldType(i)));
        return new TupleMaybeHasWaterline(parts, tuple.isRaw(), tuple.mayBeNull);
    }

    /** Number of fields in the tuple */
    public int size() {
        return this.fields.size();
    }

    @Override
    public DBSPType getType() {
        return this.type;
    }

    @Override @Nullable
    public DBSPType getProjectedType() {
        // May return an empty tuple
        List<IMaybeHasWaterline> monotone = Linq.where(this.fields, IMaybeHasWaterline::mayHaveWaterline);
        List<DBSPType> fields = Linq.map(monotone, IMaybeHasWaterline::getProjectedType);
        if (this.raw)
            return new DBSPTypeRawTuple(CalciteObject.EMPTY, false, fields);
        else
            return new DBSPTypeTuple(CalciteObject.EMPTY, false, fields);
    }

    @Override
    public boolean mayHaveWaterline() {
        return this.anyMonotone;
    }

    @Override
    public DBSPExpression projectExpression(DBSPExpression source) {
        List<DBSPExpression> results = new ArrayList<>();
        int index = 0;
        for (IMaybeHasWaterline type: this.fields) {
            if (type.mayHaveWaterline()) {
                results.add(type.projectExpression(source.field(index)));
            }
            index++;
        }
        if (this.raw)
            return new DBSPRawTupleExpression(results);
        else
            return new DBSPTupleExpression(source.getNode(), results);
    }

    @Override
    public IMaybeHasWaterline withMaybeNull(boolean maybeNull) {
        return new TupleMaybeHasWaterline(this.fields, this.raw, maybeNull);
    }

    @Override
    public IMaybeHasWaterline union(IMaybeHasWaterline other) {
        return new TupleMaybeHasWaterline(
                Linq.zip(this.fields, other.to(TupleMaybeHasWaterline.class).fields, IMaybeHasWaterline::union),
                this.raw, this.mayBeNull);
    }

    @Override
    public IMaybeHasWaterline intersection(IMaybeHasWaterline other) {
        return new TupleMaybeHasWaterline(
                Linq.zip(this.fields, other.to(TupleMaybeHasWaterline.class).fields, IMaybeHasWaterline::intersection),
                this.raw, this.mayBeNull);
    }

    /** The declared type of field {@code index}, with its waterline information. */
    public IMaybeHasWaterline getFieldType(int index) {
        return this.fields.get(index);
    }

    /** The type of an expression of the form t.i, where t has this type, with its waterline
     * information: a field read from a nullable tuple is itself nullable. */
    public IMaybeHasWaterline getFieldExpressionType(int index) {
        IMaybeHasWaterline result = this.getFieldType(index);
        if (this.mayBeNull)
            result = result.withMaybeNull(true);
        return result;
    }

    /** Given an index in the original type, return an index into a type
     * that contains only the components that may have a waterline. */
    public int compressedIndex(int fieldNo) {
        int result = 0;
        for (int i = 0; i < fieldNo; i++) {
            IMaybeHasWaterline field = this.getFieldType(i);
            if (field.mayHaveWaterline())
                result++;
        }
        return result;
    }

    @Override
    public String toString() {
        StringBuilder result = new StringBuilder();
        if (!this.raw) {
            result.append("Tup").append(this.size());
        }
        if (this.mayBeNull) {
            result.append("?");
        }
        result.append("(");
        for (IMaybeHasWaterline field: this.fields) {
            result.append(field.toString());
            result.append(", ");
        }
        result.append(")");
        return result.toString();
    }
}
