/*
 * Copyright 2023 VMware, Inc.
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.dbsp.sqlCompiler.ir.expression;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.IsIntervalType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDouble;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeFP;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeLongInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeReal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeShortInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTime;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestampTz;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeNull;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUuid;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.sqlCompiler.ir.type.primitive.IHasPrecision;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeSqlResult;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Utilities;

import java.math.BigInteger;

/** This class represents a cast of an expression to a given type.
 * There are actually multiple kinds of casts, depending on the {@link #safe} value.
 *
 * <p>In the beginning all casts have safe set to one of {@link CastType#SqlUnsafe} and {@link CastType#SqlSafe}.
 * These represent the abstract SQL casts.  In later stages, while lowering to Rust,
 * each such cast is usually converted to a pair of casts: Unwrap(RustCast()).
 *
 * <p>All the cast_* functions in sqllib return values with type Result.
 * So each Sql cast is converted into a pair of operations: one which performs the cast and can return Err,
 * and another one which unwraps the Err to the expected type.  Unwrapping returns None for safe casts,
 * and causes panics for unsafe casts. */
public final class DBSPCastExpression extends DBSPExpression {
    public final DBSPExpression source;
    public enum CastType {
        /** An unsafe cast, which may crash at runtime.  Represents SQL CAST(x AS type) expression. */
        SqlUnsafe,
        /** Represents a high-level SAFE_CAST(x as type) expression.  Result type must always be nullable,
         * since on failure the cast returns NULL. */
        SqlSafe,
        /** Equivalent to IF SAFE_CAST(x AS type) = x THEN SAFE_CAST(x AS type) ELSE NULL: the value of the type
         * that is equal to x, or NULL if there is no such value.  The spaces that a cast to CHAR(n) adds do
         * not make the values different. */
        SqlExact,

        /** A Rust cast which converts a result of type SqlResult[T] to a value of type T.
         * Used to implement unsafe SQL CASTs.  Later these casts are replaced with {@link DBSPHandleErrorExpression},
         * with a {@link DBSPHandleErrorExpression.RuntimeBehavior#Panic}.
         * For scalar types, a {@link CastType#SqlUnsafe} cast will be converted to a pair of casts
         * UnwrapResultUnsafe(RustCast(source, ...)), which will be later converted to a
         * HandleErrorExpression(RustCast(source, ...)). */
        UnwrapResultUnsafe,
        /** A Rust cast which converts a result of type SqlResult[Option[T]] to a value of type Option[T].
         * Later these are replaced with {@link DBSPHandleErrorExpression} with a value of
         * {@link DBSPHandleErrorExpression.RuntimeBehavior#ReturnNone}.
         * For scalar types, a {@link CastType#SqlSafe} cast will be converted to a pair of casts
         * UnwrapResultSafe(RustCast(source, ...)), which will be later converted to a
         * HandleErrorExpression(RustCast(source, ...)). */
        UnwrapResultSafe,

        /** A call to a Rust function in sqllib, which always returns a SqlResult[T] value. */
        RustCast,
        /** A cast between scalar types that never fails, for values that are not nullable: a value
         * above the range of the target type converts to its maximum, and a value below the range
         * to its minimum. */
        Saturating;

        public boolean isSql() {
            return this == SqlUnsafe || this == SqlSafe || this == SqlExact;
        }

        public boolean isUnwrap() {
            return this == UnwrapResultSafe || this == UnwrapResultUnsafe;
        }

        public boolean isSafe() {
            return this == SqlSafe || this == SqlExact || this == UnwrapResultSafe;
        }

        public CastType getUnwrap() {
            return switch (this) {
                case SqlUnsafe -> UnwrapResultUnsafe;
                case SqlSafe -> UnwrapResultSafe;
                default -> this;
            };
        }
    }

    public final CastType safe;

    public DBSPCastExpression(CalciteObject node, DBSPExpression source, DBSPType to, CastType safe) {
        super(node, to);
        this.source = source;
        this.safe = safe;
        // SQL Casts never produce SqlResult results
        Utilities.enforce(!safe.isSql() || to.as(DBSPTypeSqlResult.class) == null);
        // RustCast must produce a sqllib SqlResult type
        Utilities.enforce(safe != CastType.RustCast || to.is(DBSPTypeSqlResult.class));
        // UnwrapResult must have an input which has type SqlResult<T>
        Utilities.enforce(!safe.isUnwrap() || source.getType().is(DBSPTypeSqlResult.class));
        // UnwrapResult must produce an output which has type T
        Utilities.enforce(!safe.isUnwrap() ||
                to.sameType(source.getType().to(DBSPTypeSqlResult.class).getWrappedType()),
                () -> "Target type " + to + " does not match unwrapped type " +
                        source.getType().to(DBSPTypeSqlResult.class).getWrappedType());
        // Safe casts must produce a nullable type
        Utilities.enforce(!safe.isSafe() || to.mayBeNull);
        Utilities.enforce(safe != CastType.Saturating || (!to.mayBeNull && !source.getType().mayBeNull),
                () -> "Saturating cast of a nullable value " + source.getType() + " to " + to);
        Utilities.enforce(source.getType().is(DBSPTypeNull.class)
                        || source.getType().is(DBSPTypeTupleBase.class) == to.is(DBSPTypeTupleBase.class)
                        || source.getType().is(DBSPTypeVariant.class) || to.is(DBSPTypeVariant.class)
                        || source.getType().is(DBSPTypeSqlResult.class),
                () -> "Cast to/from tuple from/to non-tuple " + source.getType() + " to " + to);
    }

    public DBSPCastExpression replaceSource(DBSPExpression source) {
        Utilities.enforce(source.getType().sameType(this.source.getType()));
        return new DBSPCastExpression(this.getNode(), source, this.type, this.safe);
    }

    /** True if {@code type} is an interval in one unit: years, months, days, hours, minutes or
     * seconds. */
    static boolean isSingleUnitInterval(DBSPType type) {
        DBSPTypeShortInterval shortInterval = type.as(DBSPTypeShortInterval.class);
        if (shortInterval != null)
            return switch (shortInterval.units) {
                case DAYS, HOURS, MINUTES, SECONDS -> true;
                default -> false;
            };
        DBSPTypeLongInterval longInterval = type.as(DBSPTypeLongInterval.class);
        return longInterval != null && longInterval.units != DBSPTypeLongInterval.Units.YEARS_TO_MONTHS;
    }

    /** True if {@code type} is a TIMESTAMP, with or without a time zone. */
    static boolean isTimestamp(DBSPType type) {
        return type.is(DBSPTypeTimestamp.class) || type.is(DBSPTypeTimestampTz.class);
    }

    /** True if {@code type} is an integer of at most 64 bits. */
    static boolean isNarrowInteger(DBSPType type) {
        DBSPTypeInteger integer = type.as(DBSPTypeInteger.class);
        return integer != null && integer.getWidth() <= 64;
    }

    /** True if the runtime has a saturating cast from {@code source} to {@code target}.  These
     * casts are from a number to an integer or a DECIMAL, except from a 128-bit integer to a
     * DECIMAL; between an interval in one unit or a TIMESTAMP and an integer of at most 64 bits
     * or a DECIMAL; and to a TIMESTAMP from a DOUBLE or a REAL. */
    public static boolean hasSaturatingForm(DBSPType source, DBSPType target) {
        boolean decimalSource = source.is(DBSPTypeDecimal.class);
        boolean floatSource = source.is(DBSPTypeDouble.class) || source.is(DBSPTypeReal.class);
        if (isSingleUnitInterval(source))
            return isNarrowInteger(target) || target.is(DBSPTypeDecimal.class);
        if (isSingleUnitInterval(target))
            return isNarrowInteger(source) || decimalSource;
        if (isTimestamp(source))
            return isNarrowInteger(target) || target.is(DBSPTypeDecimal.class);
        if (isTimestamp(target))
            return isNarrowInteger(source) || decimalSource || floatSource;
        boolean integerSource = source.is(DBSPTypeInteger.class);
        boolean numericSource = integerSource || decimalSource || floatSource;
        return numericSource && (target.is(DBSPTypeInteger.class) ||
                (target.is(DBSPTypeDecimal.class) && (!integerSource || isNarrowInteger(source))));
    }

    /** True if the conversion of this cast fails for some argument, e.g. from INT to TINYINT;
     * a SAFE_CAST returns NULL instead.  True for every conversion not known to succeed for all
     * arguments. */
    public boolean canFail() {
        if (this.safe == CastType.SqlExact)
            return !holdsAllValues(this.source.getType(), this.type);
        return canFail(this.source.getType(), this.type);
    }

    /** True if the conversion from type {@code from} to type {@code to} fails for some argument, or
     * is not known to succeed for all arguments. */
    private static boolean canFail(DBSPType from, DBSPType to) {
        if (from.sameTypeIgnoringNullability(to))
            return false;
        // The date and time types convert to TIMESTAMP, and a TIMESTAMP converts to a DATE,
        // without leaving the legal range
        boolean fromTimestamp = isTimestamp(from);
        boolean toTimestamp = isTimestamp(to);
        boolean fromDateOrTime = from.is(DBSPTypeDate.class) || from.is(DBSPTypeTime.class);
        if (toTimestamp && (fromTimestamp || fromDateOrTime))
            return false;
        if (fromTimestamp && to.is(DBSPTypeDate.class))
            return false;
        // A cast between two units truncates the interval
        boolean shortIntervals = from.is(DBSPTypeShortInterval.class) && to.is(DBSPTypeShortInterval.class);
        boolean longIntervals = from.is(DBSPTypeLongInterval.class) && to.is(DBSPTypeLongInterval.class);
        if (shortIntervals || longIntervals)
            return false;

        DBSPTypeInteger fromInteger = from.as(DBSPTypeInteger.class);
        DBSPTypeDecimal fromDecimal = from.as(DBSPTypeDecimal.class);
        DBSPTypeInteger toInteger = to.as(DBSPTypeInteger.class);
        // A TIMESTAMP converts to its number of milliseconds, a BIGINT
        if (fromTimestamp && toInteger != null)
            return !toInteger.signed || toInteger.getWidth() != 64;
        // A conversion to DOUBLE or REAL rounds, and gives an infinity for a value out of range
        boolean toFloat = to.is(DBSPTypeDouble.class) || to.is(DBSPTypeReal.class);
        boolean fromFloat = from.is(DBSPTypeDouble.class) || from.is(DBSPTypeReal.class);
        if (toFloat)
            return fromInteger == null && fromDecimal == null && !fromFloat && !fromTimestamp;

        DBSPTypeDecimal toDecimal = to.as(DBSPTypeDecimal.class);
        if (fromInteger != null && toInteger != null)
            return toInteger.minimum().compareTo(fromInteger.minimum()) > 0 ||
                    toInteger.maximum().compareTo(fromInteger.maximum()) < 0;
        if (fromInteger != null && toDecimal != null) {
            // The DECIMAL holds the integers below 10^(precision - scale) in absolute value
            BigInteger limit = BigInteger.TEN.pow(toDecimal.precision - toDecimal.scale);
            return fromInteger.minimum().compareTo(limit.negate()) <= 0 ||
                    fromInteger.maximum().compareTo(limit) >= 0;
        }
        if (fromDecimal != null && toInteger != null) {
            // Rounding gives at most 10^(precision - scale) in absolute value
            BigInteger limit = BigInteger.TEN.pow(fromDecimal.precision - fromDecimal.scale);
            return toInteger.minimum().compareTo(limit.negate()) > 0 ||
                    toInteger.maximum().compareTo(limit) < 0;
        }
        if (fromDecimal != null && toDecimal != null)
            return toDecimal.scale < fromDecimal.scale ||
                    toDecimal.precision - toDecimal.scale < fromDecimal.precision - fromDecimal.scale;
        return true;
    }

    /** True if a string or binary type with length {@code to} holds the values with length {@code from} */
    private static boolean holdsLength(int from, int to) {
        return to == IHasPrecision.UNLIMITED_PRECISION ||
                (from != IHasPrecision.UNLIMITED_PRECISION && from <= to);
    }

    /** Number of characters of a UUID converted to a string */
    private static final int UUID_LENGTH = 36;

    /** True if type {@code to} holds every value of type {@code from}, ignoring nullability.  The
     * padding that a fixed length adds does not count as a change.  False for every pair of types
     * not known to have this property. */
    public static boolean holdsAllValues(DBSPType from, DBSPType to) {
        if (from.sameTypeIgnoringNullability(to) || from.is(DBSPTypeNull.class) || to.is(DBSPTypeVariant.class))
            return true;
        if (from.is(DBSPTypeArray.class) && to.is(DBSPTypeArray.class))
            return holdsAllValues(from.to(DBSPTypeArray.class).getElementType(),
                    to.to(DBSPTypeArray.class).getElementType());
        if (from.is(DBSPTypeTupleBase.class) && to.is(DBSPTypeTupleBase.class)) {
            DBSPTypeTupleBase fromTuple = from.to(DBSPTypeTupleBase.class);
            DBSPTypeTupleBase toTuple = to.to(DBSPTypeTupleBase.class);
            if (fromTuple.size() != toTuple.size())
                return false;
            for (int i = 0; i < fromTuple.size(); i++)
                if (!holdsAllValues(fromTuple.getFieldType(i), toTuple.getFieldType(i)))
                    return false;
            return true;
        }
        if (from.is(DBSPTypeString.class) && to.is(DBSPTypeString.class))
            return holdsLength(from.to(DBSPTypeString.class).precision, to.to(DBSPTypeString.class).precision);
        if (from.is(DBSPTypeUuid.class) && to.is(DBSPTypeString.class))
            return holdsLength(UUID_LENGTH, to.to(DBSPTypeString.class).precision);
        if (from.is(DBSPTypeBinary.class) && to.is(DBSPTypeBinary.class))
            return holdsLength(from.to(DBSPTypeBinary.class).precision, to.to(DBSPTypeBinary.class).precision);
        if (from.is(IsIntervalType.class) && to.is(IsIntervalType.class))
            return from.code == to.code &&
                    from.to(IsIntervalType.class).resolution() >= to.to(IsIntervalType.class).resolution();
        if (isTimestamp(to))
            return isTimestamp(from) || from.is(DBSPTypeDate.class);

        DBSPTypeInteger fromInteger = from.as(DBSPTypeInteger.class);
        DBSPTypeDecimal fromDecimal = from.as(DBSPTypeDecimal.class);
        if (to.is(DBSPTypeFP.class)) {
            int significantBits = to.is(DBSPTypeDouble.class) ? 53 : 24;
            return from.is(DBSPTypeReal.class) ||
                    (fromInteger != null && fromInteger.getWidth() <= significantBits);
        }
        if (to.is(DBSPTypeInteger.class))
            return (fromInteger != null || (fromDecimal != null && fromDecimal.scale == 0)) && !canFail(from, to);
        if (to.is(DBSPTypeDecimal.class))
            return (fromInteger != null || fromDecimal != null) && !canFail(from, to);
        return false;
    }

    @Override
    public void accept(InnerVisitor visitor) {
        VisitDecision decision = visitor.preorder(this);
        if (decision.stop()) return;
        visitor.push(this);
        visitor.property("source");
        this.source.accept(visitor);
        visitor.property("type");
        this.type.accept(visitor);
        visitor.pop(this);
        visitor.postorder(this);
    }

    @Override
    public boolean sameFields(IDBSPInnerNode other) {
        DBSPCastExpression o = other.as(DBSPCastExpression.class);
        if (o == null)
            return false;
        return this.source == o.source &&
                this.safe == o.safe &&
                this.hasSameType(o);
    }

    @Override
    public IIndentStream toString(IIndentStream builder) {
        return builder
                .append("((")
                .append(this.type)
                .append(")")
                .append(this.source)
                //.append(", ")
                //.append(this.safe.name())
                .append(")");
    }

    @Override
    public DBSPExpression deepCopy() {
        return new DBSPCastExpression(this.getNode(), this.source.deepCopy(), this.getType(), this.safe);
    }

    @Override
    public boolean equivalent(EquivalenceContext context, DBSPExpression other) {
        DBSPCastExpression otherExpression = other.as(DBSPCastExpression.class);
        if (otherExpression == null)
            return false;
        return context.equivalent(this.source, otherExpression.source) &&
                this.safe == otherExpression.safe &&
                this.hasSameType(other) &&
                this.type.sameFieldNames(otherExpression.type) &&
                this.source.getType().sameFieldNames(otherExpression.source.getType());
    }

    @SuppressWarnings("unused")
    public static DBSPCastExpression fromJson(JsonNode node, JsonDecoder decoder) {
        DBSPExpression source = fromJsonInner(node, "source", decoder, DBSPExpression.class);
        CastType safe = CastType.valueOf(Utilities.getStringProperty(node, "safe"));
        DBSPType type = getJsonType(node, decoder);
        return new DBSPCastExpression(CalciteObject.EMPTY, source, type, safe);
    }
}
