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

package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.apache.calcite.runtime.SqlFunctions;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.IsIntervalLiteral;
import org.dbsp.sqlCompiler.ir.IsNumericLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyMethodExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBorrowExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFailExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPSomeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDateLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDecimalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDoubleLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPISizeLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPIntLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPRealLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimeLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimestampLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPUSizeLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPUuidLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPVoidLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.IHasZero;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDouble;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeFP;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeISize;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeReal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTime;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUSize;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUuid;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.util.Logger;
import org.dbsp.util.Utf8String;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;

/** Visitor which does some Rust-level expression simplifications. */
public class Simplify extends ExpressionTranslator {
    public Simplify(DBSPCompiler compiler) {
        super(compiler);
    }

    public static DBSPExpression simplify(DBSPCompiler compiler, DBSPExpression expression) {
        Simplify simplify = new Simplify(compiler);
        return simplify.apply(expression).to(DBSPExpression.class);
    }

    @Override
    public void startVisit(IDBSPInnerNode node) {
        super.startVisit(node);
        Logger.INSTANCE.belowLevel(this, 3)
                .append("Starting Simplify on ")
                .appendSupplier(node::toString)
                .newline();
    }

    @Override
    public VisitDecision preorder(DBSPExpression expression) {
        // Effectively memoize results
        if (this.translationMap.containsKey(expression))
            return VisitDecision.STOP;
        return VisitDecision.CONTINUE;
    }

    @Override
    public void postorder(DBSPIsNullExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.is_null();
        if (!source.getType().mayBeNull || source.is(DBSPSomeExpression.class))
            result = new DBSPBoolLiteral(false);
        else if (source.is(DBSPCloneExpression.class))
            result = source.to(DBSPCloneExpression.class).expression.is_null();
        else if (source.isNone())
            result = new DBSPBoolLiteral(true);
        else if (source.is(DBSPIfExpression.class)) {
            DBSPIfExpression ifExp = source.to(DBSPIfExpression.class);
            Utilities.enforce(ifExp.negative != null);
            result = new DBSPIfExpression(
                    ifExp.getNode(),
                    ifExp.condition,
                    ifExp.positive.is_null(),
                    ifExp.negative.is_null());
        } else if (source.is(DBSPBaseTupleExpression.class)) {
            // An explicit tuple constructor is never null
            result = new DBSPBoolLiteral(false);
        }
        this.map(expression, result);
    }

    @Override
    public void postorder(DBSPUnwrapExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.unwrap(expression.getNode(), expression.message);
        this.map(expression, result);
    }

    @Override
    public void postorder(DBSPCloneExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.applyCloneIfNeeded();
        if (source.is(DBSPCloneExpression.class) ||
            source.is(DBSPApplyMethodExpression.class) ||
            source.is(DBSPApplyExpression.class) ||
            source.is(DBSPIfExpression.class) ||
            source.is(DBSPCastExpression.class)
        ) {
            result = source;
        }
        if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(
                    expression.getNode(), expression.getType(), source.to(DBSPFailExpression.class).message);
        }
        this.map(expression, result);
    }

    /** True if the floating point number {@code fp} is exactly {@code value}. */
    static boolean isExactly(double fp, BigInteger value) {
        return Double.isFinite(fp) && new BigDecimal(fp).compareTo(new BigDecimal(value)) == 0;
    }

    /** The literal that {@code cast} produces from the integer {@code value}, or null if the runtime
     * cast fails or rounds the value. */
    @Nullable
    DBSPLiteral castInteger(DBSPCastExpression cast, BigInteger value) {
        CalciteObject node = cast.source.getNode();
        DBSPType type = cast.getType();
        if (type.is(DBSPTypeInteger.class))
            return type.to(DBSPTypeInteger.class).getLiteral(node, value);
        if (type.is(DBSPTypeDecimal.class)) {
            DBSPTypeDecimal decType = type.to(DBSPTypeDecimal.class);
            BigDecimal decimal = new BigDecimal(value).setScale(decType.scale);
            if (decimal.precision() > decType.precision) {
                // The runtime cast fails; keep the cast so the error surfaces at runtime.
                // A saturating cast does not fail.
                if (cast.safe != DBSPCastExpression.CastType.Saturating)
                    this.compiler.reportWarning(cast.getSourcePosition(), "Invalid DECIMAL",
                            "cannot represent " + value + " as DECIMAL(" + decType.precision + ", " + decType.scale +
                                    "): precision of DECIMAL type too small to represent value");
                return null;
            }
            return new DBSPDecimalLiteral(node, type, decimal);
        }
        if (type.is(DBSPTypeDouble.class)) {
            double fp = value.doubleValue();
            return isExactly(fp, value) ? new DBSPDoubleLiteral(node, type, fp) : null;
        }
        if (type.is(DBSPTypeReal.class)) {
            float fp = value.floatValue();
            return isExactly(fp, value) ? new DBSPRealLiteral(node, type, fp) : null;
        }
        if (type.is(DBSPTypeISize.class))
            return value.bitLength() < Long.SIZE ? new DBSPISizeLiteral(node, type, value.longValueExact()) : null;
        if (type.is(DBSPTypeUSize.class))
            return value.signum() >= 0 && value.bitLength() <= Long.SIZE ? new DBSPUSizeLiteral(node, type, value) : null;
        return null;
    }

    /** True if {@code type} is the type of {@code lit} or its nullable version. */
    static boolean onlyAddsNullability(DBSPLiteral lit, DBSPType type) {
        DBSPType litType = lit.getType();
        // Casting to VARCHAR may change a string even if the source is the same type
        return !litType.mayBeNull && type.sameTypeIgnoringNullability(litType) && !type.is(DBSPTypeString.class);
    }

    /** Converts {@code result} to {@code type}.  A NULL becomes a NULL literal of
     * {@code type}, and a result that only becomes nullable is wrapped in Some,
     * instead of a SQL cast. */
    static DBSPExpression castResult(CalciteObject node, DBSPExpression result, DBSPType type) {
        DBSPType resultType = result.getType();
        if (resultType.sameType(type))
            return result;
        if (type.mayBeNull && result.isNone())
            return DBSPLiteral.none(type);
        boolean onlyBecomesNullable = type.mayBeNull && !resultType.mayBeNull &&
                type.sameTypeIgnoringNullability(resultType);
        if (onlyBecomesNullable)
            return result.applyCloneIfNeeded().some(node);
        return result.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
    }

    /** The array {@code array} cast to the type of {@code expression}, as an array of
     * constants; null if the cast of an element does not fold into a constant. */
    @Nullable
    DBSPArrayExpression castArrayElements(DBSPCastExpression expression, DBSPArrayExpression array) {
        if (array.data == null)
            return null;
        DBSPTypeArray type = expression.getType().to(DBSPTypeArray.class);
        DBSPType elementType = type.getElementType();
        if (expression.safe.isSafe() && !elementType.mayBeNull)
            // A safe cast of an element needs a nullable type
            return null;
        List<DBSPExpression> elements = new ArrayList<>();
        for (DBSPExpression element : array.data) {
            DBSPExpression cast = element.cast(expression.getNode(), elementType, expression.safe);
            DBSPCastExpression elementCast = cast.as(DBSPCastExpression.class);
            DBSPExpression folded = elementCast != null ? this.simplifyCast(elementCast, element) : cast;
            // An element cast that does not fold can fail at runtime; a failure in a safe
            // cast makes the whole array NULL, not only the element
            if (!folded.isCompileTimeConstant())
                return null;
            elements.add(folded);
        }
        return new DBSPArrayExpression(expression.getNode(), type, elements);
    }

    /** The simplified form of {@code expression}, whose source simplifies to {@code source} */
    DBSPExpression simplifyCast(DBSPCastExpression expression, DBSPExpression source) {
        DBSPType type = expression.getType();
        DBSPExpression result = source.cast(expression.getNode(), type, expression.safe);
        if (expression.safe == DBSPCastExpression.CastType.SqlExact)
            // Becomes a safe cast and a comparison, which can be simplified
            return result;
        // (array<T>)(array<unknown>)a -> array<T>.
        // This should not be necessary, but there is a bug in Calcite somewhere
        if (source.is(DBSPCastExpression.class)) {
            if (source.getType().is(DBSPTypeArray.class) && type.is(DBSPTypeArray.class)) {
                DBSPTypeArray arr = source.getType().to(DBSPTypeArray.class);
                if (arr.getElementType().is(DBSPTypeAny.class)) {
                    result = source.to(DBSPCastExpression.class).source
                            .cast(expression.getNode(), type, expression.safe);
                }
            }
        } else if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(expression.getNode(), expression.getType(),
                    source.to(DBSPFailExpression.class).message);
        } else if (source.is(DBSPArrayExpression.class) && type.is(DBSPTypeArray.class)) {
            DBSPArrayExpression folded = this.castArrayElements(expression, source.to(DBSPArrayExpression.class));
            if (folded != null)
                result = folded;
        }
        DBSPLiteral lit = source.as(DBSPLiteral.class);
        if (lit != null) {
            if (onlyAddsNullability(lit, type)) {
                // Cast from type to Option<type>
                result = lit.getWithNullable(type.mayBeNull);
            } else if (lit.isNull()) {
                if (type.mayBeNull) {
                    result = DBSPLiteral.none(type);
                }
                // Otherwise this expression will certainly generate
                // a runtime error if evaluated.  But it may never be evaluated.
            } else if (lit.is(DBSPStringLiteral.class)) {
                // Constant folding string values
                // This is mostly useful for testing code, to fold various literals.
                DBSPStringLiteral str = lit.to(DBSPStringLiteral.class);
                Utf8String utf8 = Objects.requireNonNull(str.value);
                String text = utf8.toJavaString();
                // Java parsers accept digits outside ASCII, which the runtime rejects.
                // Such text becomes empty, which no parser accepts, so the cast stays.
                String ascii = Objects.requireNonNullElse(utf8.asciiText(), "");
                // The runtime casts to these types remove the characters that Java's trim removes
                String trimmed = ascii.trim();
                if (type.is(DBSPTypeBool.class)) {
                    String normalized = trimmed.toLowerCase(Locale.ENGLISH);
                    Boolean value = null;
                    if (normalized.equals("false"))
                        value = false;
                    else if (normalized.equals("true"))
                        value = true;
                    if (value == null) {
                        this.compiler.reportWarning(expression.getSourcePosition(), "Suspicious argument",
                                "String " + Utilities.singleQuote(text) +
                                        " cannot be interpreted as a BOOLEAN");
                    } else {
                        result = new DBSPBoolLiteral(lit.getNode(), type, value);
                    }
                } else if (type.is(DBSPTypeDate.class)) {
                    // LocalDate checks the calendar date. DateString also requires a
                    // four-digit year from 0001 through 9999.
                    DateTimeFormatter dateFormatter = DateTimeFormatter.ofPattern("uuuu-MM-dd", Locale.US)
                            .withResolverStyle(ResolverStyle.STRICT);
                    try {
                        LocalDate.parse(trimmed, dateFormatter); // executed for exception
                        result = new DBSPDateLiteral(lit.getNode(), type, new DateString(trimmed));
                    } catch (DateTimeParseException | IllegalArgumentException ex) {
                        if (!RuntimeDateStrings.isDate(trimmed))
                            this.compiler.reportWarning(expression.getSourcePosition(), "Suspicious argument",
                                    "String " + Utilities.singleQuote(text) +
                                            " cannot be interpreted as a DATE");
                    }
                } else if (type.is(DBSPTypeTime.class)) {
                    try {
                        TimeString ts = new TimeString(trimmed);
                        result = new DBSPTimeLiteral(lit.getNode(), type, ts);
                    } catch (DateTimeParseException | IllegalArgumentException ex) {
                        if (!RuntimeDateStrings.isTime(trimmed))
                            this.compiler.reportWarning(expression.getSourcePosition(), "Not a TIME",
                                    " String " + Utilities.singleQuote(text) +
                                            " cannot be interpreted as a time");
                    }
                } else if (type.is(DBSPTypeTimestamp.class)
                        // The literal would truncate the digits after the 6th, which the runtime rounds
                        && Utilities.fractionalDigits(trimmed) <= 6) {
                    try {
                        TimestampString ts = new TimestampString(trimmed);
                        new DateString(trimmed.substring(0, 10)); // requires a year from 0001 through 9999
                        result = new DBSPTimestampLiteral(lit.getNode(), type, ts);
                    } catch (DateTimeException | IllegalArgumentException ex) {
                        if (!RuntimeDateStrings.isTimestamp(trimmed))
                            this.compiler.reportWarning(expression.getSourcePosition(), "Not a TIMESTAMP",
                                    " String " + Utilities.singleQuote(text) +
                                            " cannot be interpreted as a timestamp");
                    }
                } else if (type.is(DBSPTypeDecimal.class)) {
                    try {
                        DBSPTypeDecimal decType = type.to(DBSPTypeDecimal.class);
                        // The runtime rounds excess digits half-to-even
                        BigDecimal value = new BigDecimal(trimmed)
                                .setScale(decType.scale, RoundingMode.HALF_EVEN);
                        if (value.precision() > decType.precision) {
                            // The runtime cast fails; keep the cast so the error surfaces at runtime
                            this.compiler.reportWarning(expression.getSourcePosition(), "Invalid DECIMAL",
                                    "cannot represent " + Utilities.singleQuote(text) +
                                            " as DECIMAL(" + decType.precision + ", " + decType.scale +
                                            "): precision of DECIMAL type too small to represent value");
                        } else {
                            result = new DBSPDecimalLiteral(type, value);
                        }
                    } catch (NumberFormatException ex) {
                        // Keep the cast; the runtime reports a parse error
                        this.compiler.reportWarning(expression.getSourcePosition(), "Not a number",
                                " String " + Utilities.singleQuote(text) +
                                        " cannot be interpreted as a DECIMAL");
                    }
                } else if (type.is(DBSPTypeUuid.class)) {
                    try {
                        UUID value = SqlFunctions.stringToUuid(ascii);
                        result = new DBSPUuidLiteral(value, expression.type.mayBeNull);
                    } catch (IllegalArgumentException ex) {
                        // Keep the cast; the runtime reports a parse error
                        this.compiler.reportWarning(expression.getSourcePosition(), "Not a UUID",
                                " String " + Utilities.singleQuote(text) +
                                        " cannot be interpreted as a UUID");
                    }
                } else if (type.is(DBSPTypeString.class)) {
                    DBSPTypeString typeString = type.to(DBSPTypeString.class);
                    if (typeString.precision == DBSPTypeString.UNLIMITED_PRECISION) {
                        result = new DBSPStringLiteral(CalciteObject.EMPTY, type, utf8);
                    } else {
                        Utf8String value = utf8.prefix(typeString.precision);
                        if (typeString.fixed)
                            value = value.padRight(typeString.precision);
                        result = new DBSPStringLiteral(expression.getNode(), type, value);
                    }
                } else if (type.is(DBSPTypeInteger.class)) {
                    DBSPTypeInteger integerType = type.to(DBSPTypeInteger.class);
                    Long value = utf8.asLong();
                    // The runtime rejects a minus sign for an unsigned type, even in '-0'
                    if (!integerType.signed && trimmed.startsWith("-"))
                        value = null;
                    DBSPLiteral folded = value == null ? null :
                            integerType.getLiteral(lit.getNode(), BigInteger.valueOf(value));
                    if (folded != null)
                        result = folded;
                    else
                        // Keep the cast; the runtime reports a parse error
                        this.compiler.reportWarning(expression.getSourcePosition(), "Not a number",
                                " String " + Utilities.singleQuote(text) +
                                        " cannot be interpreted as a number");
                }
            } else if (lit.is(DBSPIntLiteral.class)) {
                BigInteger value = Objects.requireNonNull(lit.to(DBSPIntLiteral.class).getValue());
                DBSPLiteral folded = this.castInteger(expression, value);
                if (folded != null)
                    result = folded;
            } else if (lit.is(DBSPDecimalLiteral.class)) {
                DBSPDecimalLiteral dec = lit.to(DBSPDecimalLiteral.class);
                BigDecimal value = Objects.requireNonNull(dec.value);
                // TODO: fold casts to DOUBLE and REAL
                if (type.is(DBSPTypeDecimal.class)) {
                    // must adjust precision and scale; the runtime truncates excess digits
                    DBSPTypeDecimal decType = type.to(DBSPTypeDecimal.class);
                    value = value.setScale(decType.scale, RoundingMode.DOWN);
                    if (value.precision() > decType.precision) {
                        // The runtime cast fails; keep the cast so the error surfaces at runtime.
                        // A saturating cast does not fail.
                        if (expression.safe != DBSPCastExpression.CastType.Saturating)
                            this.compiler.reportWarning(expression.getSourcePosition(),
                                    "Invalid DECIMAL",
                                    "cannot represent " + lit + " as DECIMAL(" + decType.precision + ", " +
                                            decType.scale + "): precision of DECIMAL type too small to represent value"
                            );
                    } else {
                        result = new DBSPDecimalLiteral(source.getNode(), type, value);
                    }
                } else if (type.is(DBSPTypeInteger.class)) {
                    // Like the runtime, toBigInteger truncates toward zero
                    DBSPLiteral folded = this.castInteger(expression, value.toBigInteger());
                    if (folded != null)
                        result = folded;
                }
            }
        }
        Utilities.enforce(expression.getType().sameType(result.getType()));
        return result;
    }

    @Override
    public void postorder(DBSPCastExpression expression) {
        DBSPExpression source = this.getE(expression.source);
        this.map(expression, this.simplifyCast(expression, source));
    }

    @Override
    public void postorder(DBSPFieldExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.field(expression.fieldNo);
        if (source.is(DBSPBaseTupleExpression.class)) {
            result = source.to(DBSPBaseTupleExpression.class).get(expression.fieldNo);
            if (source.getType().mayBeNull && !result.getType().mayBeNull)
                result = result.some();
        } else if (source.is(DBSPBlockExpression.class)) {
            DBSPBlockExpression block = source.to(DBSPBlockExpression.class);
            Utilities.enforce(block.lastExpression != null);
            result = new DBSPBlockExpression(block.contents,
                    block.lastExpression.field(expression.fieldNo));
        } else if (source.is(DBSPIfExpression.class)) {
            DBSPIfExpression conditional = source.to(DBSPIfExpression.class);
            DBSPExpression positive = conditional.positive.field(expression.fieldNo).applyCloneIfNeeded();
            DBSPExpression negative = conditional.negative != null ?
                    conditional.negative.field(expression.fieldNo).applyCloneIfNeeded() : null;
            result = new DBSPIfExpression(source.getNode(), conditional.condition, positive, negative);
        } else if (source.is(DBSPCloneExpression.class)) {
            result = new DBSPFieldExpression(expression.getNode(),
                    source.to(DBSPCloneExpression.class).expression,
                    expression.fieldNo);
        } else if (source.is(DBSPSomeExpression.class)) {
            // Some(Tup(x, y)).1 -> y or Some(y)
            DBSPSomeExpression some = source.to(DBSPSomeExpression.class);
            if (some.expression.is(DBSPBaseTupleExpression.class)) {
                result = some.expression.to(DBSPBaseTupleExpression.class).get(expression.fieldNo);
                if (!result.getType().mayBeNull)
                    result = result.some();
            }
        } else if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(expression.getNode(), expression.getType(),
                    source.to(DBSPFailExpression.class).message);
        }
        this.map(expression, result);
    }

    @Override
    public void postorder(DBSPDerefExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.deref();
        if (source.is(DBSPBorrowExpression.class))
            result = source.to(DBSPBorrowExpression.class).expression;
        else if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(expression.getNode(), expression.getType(),
                    source.to(DBSPFailExpression.class).message);
        }
        this.map(expression, result);
    }

    @Override
    public void postorder(DBSPBorrowExpression expression) {
        DBSPExpression source = this.getE(expression.expression);
        DBSPExpression result = source.borrow(expression.mut);
        if (source.is(DBSPDerefExpression.class)) {
            result = source.to(DBSPDerefExpression.class).expression;
        } else if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(expression.getNode(), expression.getType(),
                    source.to(DBSPFailExpression.class).message);
        }
        this.map(expression, result);
    }

    @Override
    public void postorder(DBSPIfExpression expression) {
        DBSPExpression condition = this.getE(expression.condition);
        @Nullable DBSPExpression negative = this.getEN(expression.negative);
        DBSPExpression positive = this.getE(expression.positive);
        DBSPExpression result = new DBSPIfExpression(expression.getNode(), condition, positive, negative);
        if (condition.is(DBSPBoolLiteral.class)) {
            DBSPBoolLiteral cond = condition.to(DBSPBoolLiteral.class);
            if (!cond.isNull()) {
                if (Objects.requireNonNull(cond.value)) {
                    result = positive;
                } else {
                    result = negative;
                    if (result == null)
                        result = new DBSPVoidLiteral();
                }
            }
        } else if (negative != null &&
                positive.isCompileTimeConstant() &&
                negative.isCompileTimeConstant() &&
                positive.equivalent(negative)) {
            result = positive;
        } else if (negative != null &&
                // if (condition) then { true } else { false } == condition
                positive.getType().sameType(condition.getType()) &&
                positive.is(DBSPBoolLiteral.class) &&
                positive.to(DBSPBoolLiteral.class).hasValue(true) &&
                negative.is(DBSPBoolLiteral.class) &&
                negative.to(DBSPBoolLiteral.class).hasValue(false)) {
            result = condition;
        } else if (negative != null &&
                // if (condition) then { false } else { true } == !condition
                positive.getType().sameType(condition.getType()) &&
                positive.is(DBSPBoolLiteral.class) &&
                positive.to(DBSPBoolLiteral.class).hasValue(false) &&
                negative.is(DBSPBoolLiteral.class) &&
                negative.to(DBSPBoolLiteral.class).hasValue(true)) {
            result = condition.not();
        }
        this.map(expression, result);
    }

    // Push a unary expression in both branches of a conditional
    private DBSPExpression pushIntoConditional(
            DBSPExpression newSource, DBSPUnaryExpression originalExpression, DBSPExpression currentResult) {
        if (newSource.is(DBSPIfExpression.class)) {
            DBSPIfExpression ifExp = newSource.to(DBSPIfExpression.class);
            Utilities.enforce(ifExp.negative != null);
            return new DBSPIfExpression(
                    ifExp.getNode(),
                    ifExp.condition,
                    originalExpression.replaceSource(ifExp.positive),
                    originalExpression.replaceSource(ifExp.negative));
        }
        return currentResult;
    }

    /** Name of the warning; silenced by {@code SET FELDERA_IGNORE_WARNING_ARITHMETIC_OVERFLOW = ON} */
    public static final String ARITHMETIC_OVERFLOW = "Arithmetic overflow";

    /** Warns that the value of the constant {@code expression} is out of range,
     * so that evaluating it fails at runtime */
    private void warnOverflow(DBSPExpression expression) {
        this.compiler.reportWarning(expression.getSourcePosition(), ARITHMETIC_OVERFLOW,
                "The value of this constant expression is out of range; evaluating it fails at runtime");
    }

    @SuppressWarnings("ReplaceNullCheck")
    @Override
    public void postorder(DBSPUnaryExpression expression) {
        DBSPExpression source = this.getE(expression.source);
        DBSPExpression result = new DBSPUnaryExpression(
                expression.getNode(), expression.type, expression.opcode, source);
        if (source.is(DBSPFailExpression.class)) {
            result = new DBSPFailExpression(expression.getNode(), expression.getType(),
                    source.to(DBSPFailExpression.class).message);
        } else if (expression.opcode == DBSPOpcode.NEG) {
            if (source.is(DBSPLiteral.class)) {
                DBSPLiteral lit = source.to(DBSPLiteral.class);
                if (lit.is(IsNumericLiteral.class)) {
                    try {
                        result = lit.to(IsNumericLiteral.class).negate().to(DBSPExpression.class);
                    } catch (ArithmeticException ex) {
                        // leave unchanged
                        this.warnOverflow(expression);
                    }
                }
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.WRAP_BOOL) {
            // wrap_bool(cast_to_bn_b(expression)) => expression
            if (source.is(DBSPCastExpression.class)) {
                DBSPCastExpression cast = source.to(DBSPCastExpression.class);
                if (cast.source.getType().is(DBSPTypeBool.class) &&
                    !cast.source.getType().mayBeNull) {
                    result = cast.source;
                }
            } else if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                boolean r = b.value != null && b.value;
                result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), r);
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.NOT) {
            if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                if (b.value == null)
                    result = b;
                else
                    result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), !b.value);
            } else if (source.is(DBSPUnaryExpression.class)) {
                // !!e = e, true in ternary logic too
                DBSPUnaryExpression unarySource = source.to(DBSPUnaryExpression.class);
                if (unarySource.opcode == DBSPOpcode.NOT) {
                    result = unarySource.source;
                }
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.IS_FALSE) {
            if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                boolean r;
                if (b.value == null)
                    r = false;
                else
                    r = !b.value;
                result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), r);
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.IS_TRUE) {
            if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                boolean r;
                if (b.value == null)
                    r = false;
                else
                    r = b.value;
                result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), r);
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.IS_NOT_FALSE) {
            if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                boolean r;
                if (b.value == null)
                    r = true;
                else
                    r = b.value;
                result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), r);
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        } else if (expression.opcode == DBSPOpcode.IS_NOT_TRUE) {
            if (source.is(DBSPBoolLiteral.class)) {
                DBSPBoolLiteral b = source.to(DBSPBoolLiteral.class);
                boolean r;
                if (b.value == null)
                    r = true;
                else
                    r = !b.value;
                result = new DBSPBoolLiteral(expression.getNode(), expression.getType(), r);
            } else {
                result = this.pushIntoConditional(source, expression, result);
            }
        }
        this.map(expression, castResult(expression.getNode(), result, expression.getType()));
    }

    @Override
    public void postorder(DBSPBinaryExpression expression) {
        DBSPExpression left = this.getE(expression.left);
        DBSPExpression right = this.getE(expression.right);
        DBSPType leftType = left.getType();
        DBSPType rightType = right.getType();
        boolean leftMayBeNull = leftType.mayBeNull;
        boolean rightMayBeNull = rightType.mayBeNull;
        DBSPExpression result = new DBSPBinaryExpression(
                expression.getNode(), expression.type, expression.opcode, left, right);
        DBSPOpcode opcode = expression.opcode;

        if (opcode == DBSPOpcode.MAP_INDEX ||
                opcode == DBSPOpcode.SQL_INDEX ||
                opcode == DBSPOpcode.RUST_INDEX) {
            if (left.is(DBSPCloneExpression.class)) {
                result = new DBSPBinaryExpression(
                        expression.getNode(), expression.type, expression.opcode,
                        left.to(DBSPCloneExpression.class).expression, right);
            }
        }
        try {
            if (opcode == DBSPOpcode.AND) {
                if (left.is(DBSPBoolLiteral.class)) {
                    DBSPBoolLiteral bLeft = left.to(DBSPBoolLiteral.class);
                    if (!bLeft.isNull()) {
                        if (Objects.requireNonNull(bLeft.value)) {
                            result = right;
                        } else {
                            result = left;
                        }
                    }
                } else if (right.is(DBSPBoolLiteral.class)) {
                    DBSPBoolLiteral bRight = right.to(DBSPBoolLiteral.class);
                    if (!bRight.isNull()) {
                        if (Objects.requireNonNull(bRight.value)) {
                            result = left;
                        } else {
                            result = right;
                        }
                    }
                }
                // Do not rewrite (bool) a && (bool) b to (bool)(a && b):
                // the SQL AND also evaluates b when a is NULL, and b can fail
            } else if (opcode == DBSPOpcode.OR) {
                if (left.is(DBSPBoolLiteral.class)) {
                    DBSPBoolLiteral bLeft = left.to(DBSPBoolLiteral.class);
                    if (!bLeft.isNull()) {
                        if (Objects.requireNonNull(bLeft.value)) {
                            result = left;
                        } else {
                            result = right;
                        }
                    }
                } else if (right.is(DBSPBoolLiteral.class)) {
                    DBSPBoolLiteral bRight = right.to(DBSPBoolLiteral.class);
                    if (!bRight.isNull()) {
                        if (Objects.requireNonNull(bRight.value)) {
                            result = right;
                        } else {
                            result = left;
                        }
                    }
                }
            } else if (opcode == DBSPOpcode.ADD) {
                if (left.is(DBSPLiteral.class)) {
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    IHasZero iLeftType = leftType.as(IHasZero.class);
                    if (iLeftType != null) {
                        if (iLeftType.isZero(leftLit)) {
                            result = right;
                        } else if (leftLit.isNull()) {
                            // null + anything is null
                            result = left;
                        }
                    }
                    if (left.getType().is(IsNumericType.class) &&
                            right.is(DBSPLiteral.class) &&
                            result.is(DBSPBinaryExpression.class)) {
                        result = left.getType().to(IsNumericType.class).fold(result.to(DBSPBinaryExpression.class));
                    }
                } else if (right.is(DBSPLiteral.class)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    IHasZero iRightType = rightType.as(IHasZero.class);
                    if (iRightType != null) {
                        if (iRightType.isZero(rightLit)) {
                            result = left;
                        } else if (rightLit.isNull()) {
                            result = right;
                        }
                    }
                }
            } else if (opcode == DBSPOpcode.SUB) {
                if (left.is(DBSPLiteral.class)) {
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    if (leftLit.isNull()) {
                        // null - anything is null
                        result = left;
                    }
                    if (left.getType().is(IsNumericType.class) &&
                            right.is(DBSPLiteral.class) &&
                            result.is(DBSPBinaryExpression.class)) {
                        result = left.getType().to(IsNumericType.class).fold(result.to(DBSPBinaryExpression.class));
                    }
                } else if (right.is(DBSPLiteral.class)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    IHasZero iRightType = rightType.as(IHasZero.class);
                    if (iRightType != null) {
                        if (iRightType.isZero(rightLit)) {
                            result = left;
                        } else if (rightLit.isNull()) {
                            result = right;
                        }
                    }
                }
            }  else if (opcode == DBSPOpcode.MUL || opcode == DBSPOpcode.MUL_INTERVAL) {
                if (left.is(DBSPLiteral.class) && leftType.is(IsNumericType.class)) {
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    IsNumericType iLeftType = leftType.to(IsNumericType.class);
                    if (iLeftType.isOne(leftLit)) {
                        // This works even for null
                        result = castResult(expression.getNode(), right, expression.getType());
                    } else if (iLeftType.isZero(leftLit) && !rightMayBeNull && !leftType.is(DBSPTypeFP.class)) {
                        // Not true for null values; for floats 0 * Infinity is NaN
                        result = left;
                    } else if (leftLit.isNull()) {
                        result = left;
                    } else if (leftLit.is(DBSPIntLiteral.class) && right.is(IsIntervalLiteral.class)) {
                        result = right.to(IsIntervalLiteral.class)
                                .multiply(leftLit.to(DBSPIntLiteral.class).getValue())
                                .to(DBSPExpression.class);
                    }
                    if (left.getType().is(IsNumericType.class) &&
                            right.is(DBSPLiteral.class) &&
                            result.is(DBSPBinaryExpression.class)) {
                        result = left.getType().to(IsNumericType.class).fold(result.to(DBSPBinaryExpression.class));
                    }
                } else if (right.is(DBSPLiteral.class) && rightType.is(IsNumericType.class)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    IsNumericType iRightType = rightType.to(IsNumericType.class);
                    if (iRightType.isOne(rightLit)) {
                        result = left;
                    } else if (iRightType.isZero(rightLit) && !leftMayBeNull && !rightType.is(DBSPTypeFP.class)) {
                        // Not true for null values; for floats Infinity * 0 is NaN
                        result = right;
                    } else if (rightLit.isNull()) {
                        result = right;
                    } else if (rightLit.is(DBSPIntLiteral.class) && left.is(IsIntervalLiteral.class)) {
                        result = left.to(IsIntervalLiteral.class)
                                .multiply(rightLit.to(DBSPIntLiteral.class).getValue())
                                .to(DBSPExpression.class);
                    }
                }
            } else if (opcode == DBSPOpcode.DIV || opcode == DBSPOpcode.DIV_INTERVAL) {
                if (right.is(DBSPLiteral.class)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    IsNumericType iRightType = rightType.to(IsNumericType.class);
                    if (iRightType.isOne(rightLit)) {
                        result = left;
                    } else if (iRightType.isZero(rightLit) && !rightType.is(DBSPTypeFP.class)) {
                        // No warning for floats, where division by zero produces infinities
                        this.compiler.reportWarning(expression.getSourcePosition(), "Division by zero",
                                " Division by constant zero value.");
                    }
                    if (left.getType().is(IsNumericType.class) &&
                            right.is(DBSPLiteral.class) &&
                            result.is(DBSPBinaryExpression.class)) {
                        result = left.getType().to(IsNumericType.class).fold(result.to(DBSPBinaryExpression.class));
                    }
                }
            } else if (opcode == DBSPOpcode.MOD) {
                if (right.is(DBSPLiteral.class)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    IsNumericType iRightType = rightType.to(IsNumericType.class);
                    // Fold x % 1 to 0 only for non-nullable integers:
                    // NULL % 1 is NULL, and 5.5 % 1 is 0.5
                    if (iRightType.isOne(rightLit) && !leftMayBeNull && leftType.is(DBSPTypeInteger.class)) {
                        result = iRightType.getZero();
                    } else if (iRightType.isZero(rightLit) && !rightType.is(DBSPTypeFP.class)) {
                        // No warning for floats, where the result is NaN
                        this.compiler.reportWarning(expression.getSourcePosition(),
                                "Division by zero",
                                " Modulus by constant zero value as divisor."
                        );
                    }
                }
            } else if (opcode == DBSPOpcode.EQ || opcode == DBSPOpcode.NEQ) {
                if (left.is(DBSPLiteral.class) && right.is(DBSPLiteral.class) && leftType.sameType(rightType)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    if (leftLit.isNull() || rightLit.isNull()) {
                        Utilities.enforce(expression.type.mayBeNull);
                        result = expression.type.none();
                    } else {
                        boolean same = leftLit.sameValue(rightLit);
                        //noinspection SimplifiableConditionalExpression
                        result = new DBSPBoolLiteral(expression.getNode(), expression.type,
                                opcode == DBSPOpcode.NEQ ? !same : same);
                    }
                }
            } else if (opcode == DBSPOpcode.GT || opcode == DBSPOpcode.GTE ||
                    opcode == DBSPOpcode.LTE || opcode == DBSPOpcode.LT) {
                if (left.is(DBSPLiteral.class) && right.is(DBSPLiteral.class) && leftType.sameType(rightType)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    if (leftLit.isNull() || rightLit.isNull()) {
                        Utilities.enforce(expression.type.mayBeNull);
                        result = expression.type.none();
                    } else {
                        if (leftLit.is(IsNumericLiteral.class)) {
                            int compare = leftLit.to(IsNumericLiteral.class).compare(rightLit.to(IsNumericLiteral.class));
                            boolean r = switch (opcode) {
                                case GT -> compare > 0;
                                case LT -> compare < 0;
                                case GTE -> compare >= 0;
                                case LTE -> compare <= 0;
                                default -> throw new InternalCompilerError("Unexpected comparison " + opcode);
                            };
                            result = new DBSPBoolLiteral(expression.getNode(), expression.type, r);
                        }
                    }
                }
            } else if (opcode == DBSPOpcode.IS_DISTINCT) {
                if (left.is(DBSPLiteral.class) && right.is(DBSPLiteral.class) && leftType.sameType(rightType)) {
                    DBSPLiteral rightLit = right.to(DBSPLiteral.class);
                    DBSPLiteral leftLit = left.to(DBSPLiteral.class);
                    boolean same = leftLit.sameValue(rightLit);
                    result = new DBSPBoolLiteral(expression.getNode(), expression.type, !same);
                }
            } else if (opcode == DBSPOpcode.COALESCE) {
                if (left.is(DBSPLiteral.class)) {
                    // COALESCE(NULL, x) = x; COALESCE(literal, x) = literal
                    result = left.to(DBSPLiteral.class).isNull() ? right : left;
                } else if (right.is(DBSPLiteral.class) && right.to(DBSPLiteral.class).isNull()) {
                    // COALESCE(x, NULL) = x
                    result = left;
                }
            }
        } catch (ArithmeticException unused) {
            // leave unchanged; a division by a constant zero has its own warning
            boolean byZero = (opcode == DBSPOpcode.DIV || opcode == DBSPOpcode.DIV_INTERVAL || opcode == DBSPOpcode.MOD)
                    && right.is(DBSPLiteral.class)
                    && rightType.is(IsNumericType.class)
                    && rightType.to(IsNumericType.class).isZero(right.to(DBSPLiteral.class));
            if (!byZero)
                this.warnOverflow(expression);
        }
        this.map(expression, castResult(expression.getNode(), result, expression.getType()));
    }

    @Override
    protected void map(DBSPExpression expression, DBSPExpression result) {
        if (!expression.sameFields(result)) {
            Logger.INSTANCE.belowLevel(this, 1)
                    .append("Simplified ")
                    .appendSupplier(expression::toString)
                    .append(" to ")
                    .appendSupplier(result::toString)
                    .newline();
        }
        Utilities.enforce(expression.getType().sameType(result.getType()),
                () -> "Expression with type " + expression.getType() + " has type " + result.getType() +
                        " after simplification");
        super.map(expression, result);
    }
}
