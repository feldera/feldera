package org.dbsp.sqlCompiler.compiler.visitors.outer.expandCasts;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Repeat;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;

/** Convert complex casts to simpler ones */
public class ExpandCasts extends Passes {
    public ExpandCasts(DBSPCompiler compiler) {
        super("ExpandCasts", compiler);
        this.add(new RepeatExpandSafeCasts(compiler));
        this.add(new RepeatExpandUnsafeCasts(compiler));
        this.add(new ExpandMetadataCasts(compiler));
    }

    /** True if the type contains a ROW, which sqllib cannot decode from a VARIANT */
    public static boolean containsTuple(DBSPType type) {
        if (type.is(DBSPTypeTupleBase.class))
            return true;
        if (type.is(DBSPTypeArray.class))
            return containsTuple(type.to(DBSPTypeArray.class).getElementType());
        if (type.is(DBSPTypeMap.class)) {
            DBSPTypeMap map = type.to(DBSPTypeMap.class);
            return containsTuple(map.getKeyType()) || containsTuple(map.getValueType());
        }
        return false;
    }

    /** The type of the fields of a VARIANT converted to a structure: a nullable
     * {@code MAP<VARCHAR, VARIANT>} with nullable values */
    public static DBSPTypeMap fieldMapType() {
        return new DBSPTypeMap(DBSPTypeString.varchar(false), DBSPTypeVariant.create(true), true);
    }

    /** An expression of type nullable VARIANT that reads a field from a map of fields.
     *
     * @param node  Calcite node of the cast.
     * @param map   Variable of type {@link #fieldMapType}.
     * @param name  Name of the field to read. */
    public static DBSPExpression variantField(CalciteObject node, DBSPVariablePath map, ProgramIdentifier name) {
        return new DBSPBinaryExpression(node, DBSPTypeVariant.create(true), DBSPOpcode.MAP_INDEX,
                map, new DBSPStringLiteral(name.toString()));
    }

    /** An expression that evaluates {@code decoded} once, stores its value in {@code map}, and
     * then evaluates {@code result}.  If {@code result} is nullable, the expression is NULL when
     * {@code map} is NULL.
     *
     * @param node     Calcite node of the cast.
     * @param map      Variable of type {@link #fieldMapType} that {@code result} reads.
     * @param decoded  The VARIANT cast to {@link #fieldMapType}; NULL when the VARIANT does not
     *                 hold a MAP.
     * @param result   The structure built from the fields read from {@code map}. */
    public static DBSPExpression nullIfNotMap(
            CalciteObject node, DBSPVariablePath map, DBSPExpression decoded, DBSPExpression result) {
        if (result.getType().mayBeNull)
            result = new DBSPIfExpression(node, map.is_null(), result.getType().none(), result);
        return new DBSPLetExpression(map, decoded, result);
    }

    public static void unsupported(DBSPExpression source, DBSPType type) {
        throw new UnsupportedException("Casting of value with type '" +
                source.getType().asSqlString() +
                "' to the target type '" + type.asSqlString() + "' not supported", source.getNode());
    }

    public static class RepeatExpandUnsafeCasts extends Repeat {
        public RepeatExpandUnsafeCasts(DBSPCompiler compiler) {
            super(compiler, new ExpandUnsafeCasts(compiler).circuitRewriter(true));
        }
    }

    public static class RepeatExpandSafeCasts extends Repeat {
        public RepeatExpandSafeCasts(DBSPCompiler compiler) {
            super(compiler, new ExpandSafeCasts(compiler).circuitRewriter(true));
        }
    }
}
