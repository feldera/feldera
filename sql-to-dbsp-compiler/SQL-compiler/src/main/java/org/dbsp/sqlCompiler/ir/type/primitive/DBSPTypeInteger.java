/*
 * Copyright 2022 VMware, Inc.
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

package org.dbsp.sqlCompiler.ir.type.primitive;

import com.fasterxml.jackson.databind.JsonNode;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI128Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI16Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI64Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI8Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU128Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU16Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU64Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU8Literal;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;
import org.dbsp.util.Utilities;

import java.math.BigInteger;
import java.util.Objects;

import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.*;

public class DBSPTypeInteger extends DBSPTypeBaseType
        implements IsNumericType {
    private final int width;
    public final boolean signed;

    public static DBSPTypeCode getCode(int width, boolean signed) {
        if (signed) {
            switch (width) {
                case 8: return INT8;
                case 16: return INT16;
                case 32: return INT32;
                case 64: return INT64;
                case 128: return INT128;
            }
        } else {
            switch (width) {
                case 8: return UINT8;
                case 16: return UINT16;
                case 32: return UINT32;
                case 64: return UINT64;
                case 128: return UINT128;
            }
        }
        throw new InternalCompilerError("Unexpected integer type: " +
                "width=" + width + " signed=" + signed);
    }

    /** Return the opcode of the smallest integer that can represent values with the specified precision */
    @Nullable
    public static DBSPTypeCode smallestInteger(int precision) {
        if (precision < 3)
            return INT8;
        else if (precision < 5)
            return INT16;
        else if (precision < 10)
            return INT32;
        else if (precision < 19)
            return INT64;
        else if (precision <= 38)
            return INT128;
        return null;
    }

    UnsupportedException unsupported() {
        return new UnsupportedException("Unexpected type " + this, this);
    }

    public DBSPTypeInteger(CalciteObject node, int width, boolean signed, boolean mayBeNull) {
        super(node, getCode(width, signed), mayBeNull);
        this.width = width;
        this.signed = signed;
    }

    @Override
    public int hashCode() {
        return Objects.hash(this.width, this.signed);
    }

    @Override
    public DBSPLiteral getZero() {
        if (this.signed) {
            switch (this.width) {
                case 8: return new DBSPI8Literal((byte)0, this.mayBeNull);
                case 16: return new DBSPI16Literal((short)0, this.mayBeNull);
                case 32: return new DBSPI32Literal(0, this.mayBeNull);
                case 64: return new DBSPI64Literal(0L, this.mayBeNull);
                case 128: return new DBSPI128Literal(0, this.mayBeNull);
            }
        } else {
            switch (this.width) {
                case 8: return new DBSPU8Literal(0, this.mayBeNull);
                case 16: return new DBSPU16Literal(0, this.mayBeNull);
                case 32: return new DBSPU32Literal(0L, this.mayBeNull);
                case 64: return new DBSPU64Literal(BigInteger.ZERO, this.mayBeNull);
                case 128: return new DBSPU128Literal(BigInteger.ZERO, this.mayBeNull);
            }
        }
        throw this.unsupported();
    }

    @Override
    public DBSPLiteral getOne() {
        if (this.signed) {
            switch (this.width) {
                case 8: return new DBSPI8Literal((byte)1, this.mayBeNull);
                case 16: return new DBSPI16Literal((short)1, this.mayBeNull);
                case 32: return new DBSPI32Literal(1, this.mayBeNull);
                case 64: return new DBSPI64Literal(1L, this.mayBeNull);
                case 128: return new DBSPI128Literal(1, this.mayBeNull);
            }
        } else {
            switch (this.width) {
                case 8: return new DBSPU8Literal(1, this.mayBeNull);
                case 16: return new DBSPU16Literal(1, this.mayBeNull);
                case 32: return new DBSPU32Literal(1L, this.mayBeNull);
                case 64: return new DBSPU64Literal(BigInteger.ONE, this.mayBeNull);
                case 128: return new DBSPU128Literal(BigInteger.ONE, this.mayBeNull);
            }
        }
        throw this.unsupported();
    }

    /** The smallest value of the type. */
    public BigInteger minimum() {
        if (!this.signed)
            return BigInteger.ZERO;
        return BigInteger.ONE.shiftLeft(this.width - 1).negate();
    }

    /** The largest value of the type. */
    public BigInteger maximum() {
        int valueBits = this.signed ? this.width - 1 : this.width;
        return BigInteger.ONE.shiftLeft(valueBits).subtract(BigInteger.ONE);
    }

    /** A literal of this type with the specified value, or null if the type cannot represent the value. */
    @Nullable
    public DBSPLiteral getLiteral(CalciteObject node, BigInteger value) {
        if (value.compareTo(this.minimum()) < 0 || value.compareTo(this.maximum()) > 0)
            return null;
        if (this.signed) {
            switch (this.width) {
                case 8: return new DBSPI8Literal(node, this, value.byteValueExact());
                case 16: return new DBSPI16Literal(node, this, value.shortValueExact());
                case 32: return new DBSPI32Literal(node, this, value.intValueExact());
                case 64: return new DBSPI64Literal(node, this, value.longValueExact());
                case 128: return new DBSPI128Literal(node, this, value);
            }
        } else {
            switch (this.width) {
                case 8: return new DBSPU8Literal(node, this, value.intValueExact());
                case 16: return new DBSPU16Literal(node, this, value.intValueExact());
                case 32: return new DBSPU32Literal(node, this, value.longValueExact());
                case 64: return new DBSPU64Literal(node, this, value);
                case 128: return new DBSPU128Literal(node, this, value);
            }
        }
        throw this.unsupported();
    }

    @Override
    public DBSPExpression getMaxValue() {
        return Objects.requireNonNull(this.getLiteral(CalciteObject.EMPTY, this.maximum()));
    }

    @Override
    public DBSPExpression getMinValue() {
        return Objects.requireNonNull(this.getLiteral(CalciteObject.EMPTY, this.minimum()));
    }

    @Override
    public DBSPType withMayBeNull(boolean mayBeNull) {
        if (mayBeNull == this.mayBeNull)
            return this;
        return new DBSPTypeInteger(this.getNode(), this.width, this.signed, mayBeNull);
    }

    @Override
    public DBSPExpression defaultValue() {
        if (this.mayBeNull)
            return this.none();
        return this.getZero();
    }

    public int getWidth() {
        return this.width;
    }

    /** Expressed in decimal digits */
    public int getPrecision() {
        return switch (this.width) {
            case 8 -> 3;
            case 16 -> 5;
            case 32 -> 10;
            case 64 -> this.signed ? 19 : 20;
            case 128 -> 38;
            default -> throw new UnsupportedException(this.getNode());
        };
    }

    byte checkOverflowI8(int value) {
        if (value < -128 || value > 127)
            throw new ArithmeticException("Overflow in I8 computation");
        return (byte) value;
    }

    short checkOverflowI16(int value) {
        if (value < Short.MIN_VALUE || value > Short.MAX_VALUE)
            throw new ArithmeticException("Overflow in I16 computation");
        return (short) value;
    }

    @Override
    public DBSPExpression fold(DBSPBinaryExpression expression) {
        DBSPLiteral ll = expression.left.as(DBSPLiteral.class);
        DBSPLiteral rl = expression.right.as(DBSPLiteral.class);
        if (ll == null || rl == null)
            return expression;
        if ((ll.isNull()) && expression.opcode.isStrict())
            return ll;
        if ((rl.isNull()) && expression.opcode.isStrict())
            return rl;
        switch (this.width) {
            case 8: {
                DBSPI8Literal left = expression.left.as(DBSPI8Literal.class);
                DBSPI8Literal right = expression.right.as(DBSPI8Literal.class);
                if (left == null || right == null)
                    return expression;
                Utilities.enforce(left.value != null && right.value != null);
                return switch (expression.opcode) {
                    case SUB -> new DBSPI8Literal(left.getNode(), this, this.checkOverflowI8(left.value - right.value));
                    case ADD -> new DBSPI8Literal(left.getNode(), this, this.checkOverflowI8(left.value + right.value));
                    case MUL -> new DBSPI8Literal(left.getNode(), this, this.checkOverflowI8(left.value * right.value));
                    case DIV -> new DBSPI8Literal(left.getNode(), this, this.checkOverflowI8(left.value / right.value));
                    default -> expression;
                };
            }
            case 16: {
                DBSPI16Literal left = expression.left.as(DBSPI16Literal.class);
                DBSPI16Literal right = expression.right.as(DBSPI16Literal.class);
                if (left == null || right == null)
                    return expression;
                Utilities.enforce(left.value != null && right.value != null);
                return switch (expression.opcode) {
                    case SUB -> new DBSPI16Literal(left.getNode(), this, this.checkOverflowI16(left.value - right.value));
                    case ADD -> new DBSPI16Literal(left.getNode(), this, this.checkOverflowI16(left.value + right.value));
                    case MUL -> new DBSPI16Literal(left.getNode(), this, this.checkOverflowI16(left.value * right.value));
                    case DIV -> new DBSPI16Literal(left.getNode(), this, this.checkOverflowI16(left.value / right.value));
                    default -> expression;
                };
            }
            case 32: {
                DBSPI32Literal left = expression.left.as(DBSPI32Literal.class);
                DBSPI32Literal right = expression.right.as(DBSPI32Literal.class);
                if (left == null || right == null)
                    return expression;
                Utilities.enforce(left.value != null && right.value != null);
                return switch (expression.opcode) {
                    case SUB -> new DBSPI32Literal(left.getNode(), this, Math.subtractExact(left.value, right.value));
                    case ADD -> new DBSPI32Literal(left.getNode(), this, Math.addExact(left.value, right.value));
                    case MUL -> new DBSPI32Literal(left.getNode(), this, Math.multiplyExact(left.value, right.value));
                    case DIV -> new DBSPI32Literal(left.getNode(), this, Math.divideExact(left.value, right.value));
                    default -> expression;
                };
            }
            case 64: {
                DBSPI64Literal left = expression.left.as(DBSPI64Literal.class);
                DBSPI64Literal right = expression.right.as(DBSPI64Literal.class);
                if (left == null || right == null)
                    return expression;
                Utilities.enforce(left.value != null && right.value != null);
                return switch (expression.opcode) {
                    case SUB -> new DBSPI64Literal(left.getNode(), this, Math.subtractExact(left.value, right.value));
                    case ADD -> new DBSPI64Literal(left.getNode(), this, Math.addExact(left.value, right.value));
                    case MUL -> new DBSPI64Literal(left.getNode(), this, Math.multiplyExact(left.value, right.value));
                    case DIV -> new DBSPI64Literal(left.getNode(), this, Math.divideExact(left.value, right.value));
                    default -> expression;
                };
            }
            default:
                return expression;
        }
    }

    public static DBSPTypeInteger getType(CalciteObject node, DBSPTypeCode code, boolean mayBenull) {
        return switch (code) {
            case INT8 -> new DBSPTypeInteger(node, 8, true, mayBenull);
            case INT16 -> new DBSPTypeInteger(node, 16, true, mayBenull);
            case INT32 -> new DBSPTypeInteger(node, 32, true, mayBenull);
            case INT64 -> new DBSPTypeInteger(node, 64, true, mayBenull);
            case INT128 -> new DBSPTypeInteger(node, 128, true, mayBenull);
            case UINT8 -> new DBSPTypeInteger(node, 8, false, mayBenull);
            case UINT16 -> new DBSPTypeInteger(node, 16, false, mayBenull);
            case UINT32 -> new DBSPTypeInteger(node, 32, false, mayBenull);
            case UINT64 -> new DBSPTypeInteger(node, 64, false, mayBenull);
            case UINT128 -> new DBSPTypeInteger(node, 128, false, mayBenull);
            default -> throw new InternalCompilerError("Opcode does not represent an integer type");
        };
    }

    /** Given an integer type, return a signed integer type that is larger */
    public static DBSPTypeCode largerSigned(DBSPTypeCode code) {
        return switch (code) {
            case INT8, UINT8, INT16, UINT16, INT32, UINT32 -> INT64;
            case INT64, UINT64 -> INT128;
            default -> code;
        };
    }

    @Override
    public boolean sameType(DBSPType type) {
        if (!super.sameNullability(type))
            return false;
        if (!type.is(DBSPTypeInteger.class))
            return false;
        DBSPTypeInteger other = type.to(DBSPTypeInteger.class);
        return this.width == other.width && this.signed == other.signed;
    }

    @Override
    public void accept(InnerVisitor visitor) {
        VisitDecision decision = visitor.preorder(this);
        if (decision.stop()) return;
        visitor.push(this);
        visitor.pop(this);
        visitor.postorder(this);
    }

    @SuppressWarnings("unused")
    public static DBSPTypeInteger fromJson(JsonNode node, JsonDecoder decoder) {
        boolean mayBeNull = DBSPType.fromJsonMayBeNull(node);
        int width = Utilities.getIntProperty(node, "width");
        boolean signed = Utilities.getBooleanProperty(node, "signed");
        return new DBSPTypeInteger(CalciteObject.EMPTY, width, signed, mayBeNull);
    }
}
