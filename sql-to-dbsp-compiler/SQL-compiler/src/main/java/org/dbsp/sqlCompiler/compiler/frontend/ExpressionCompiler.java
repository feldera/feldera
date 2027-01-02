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

package org.dbsp.sqlCompiler.compiler.frontend;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLambdaRef;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.fun.SqlQuantifyOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.DateString;
import org.apache.calcite.util.TimeString;
import org.apache.calcite.util.TimestampString;
import org.apache.calcite.util.TimestampWithTimeZoneString;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ICompilerComponent;
import org.dbsp.sqlCompiler.compiler.errors.BaseCompilerException;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.SourcePosition;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.AssertPositiveIntervalFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.ExternalFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.NonBmpLiterals;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.WarnFloatingPointEquality;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Scopes;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IsNumericLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPConstructorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBinaryLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDateLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDecimalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDoubleLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPGeoPointConstructor;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI16Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI64Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI8Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPIntLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPShortIntervalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLongIntervalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPKeywordLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPNullLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPRealLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimeLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimestampLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPTimestampTzLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU32Literal;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPUuidLiteral;
import org.dbsp.sqlCompiler.ir.path.DBSPPath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.IsDateType;
import org.dbsp.sqlCompiler.ir.type.IsIntervalType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.IHasZero;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeFP;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeKeyword;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTime;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.sqlCompiler.ir.type.primitive.IHasPrecision;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeResult;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeStruct;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeUser;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.IsTimeRelatedType;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDouble;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeShortInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeLongInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeNull;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeReal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestampTz;
import org.dbsp.util.IWritesLogs;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utf8String;
import org.dbsp.util.Utilities;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Point;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.function.Function;

import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.*;

public class ExpressionCompiler extends RexVisitorImpl<DBSPExpression>
        implements IWritesLogs, ICompilerComponent {
    /** Supported replacements for the date and time functions that SQL calls without
     * parentheses; the other such functions, CURRENT_USER e.g., have none. */
    static final Map<String, String> NILADIC_REPLACEMENTS = Map.of(
            "CURRENT_TIMESTAMP", "NOW()",
            "LOCALTIMESTAMP", "NOW()",
            "CURRENT_DATE", "CAST(NOW() AS DATE)",
            "CURRENT_TIME", "CAST(NOW() AS TIME)",
            "LOCALTIME", "CAST(NOW() AS TIME)");

    private final TypeCompiler typeCompiler;
    @Nullable
    public final DBSPVariablePath inputRow;
    private final RexBuilder rexBuilder;
    protected final List<RexLiteral> constants;
    private final DBSPCompiler compiler;
    /** Context in which the rex nodes are defined */
    @Nullable
    protected final RelNode context;
    /** Variables of the enclosing lambdas, keyed by the SQL name of the lambda parameter */
    private final Scopes<String, DBSPVariablePath> lambdaParameters;

    public ExpressionCompiler(@Nullable RelNode context,
                              @Nullable DBSPVariablePath inputRow, DBSPCompiler compiler) {
        this(context, inputRow, Linq.list(), compiler);
    }

    /**
     * Create a compiler that will translate expressions pertaining to a row.
     *
     * @param context   Rel to which the RexNodes belong.
     * @param inputRow  Variable representing the row being compiled.
     * @param constants Additional constants.  Expressions compiled
     *                  may use RexInputRef, which are field references
     *                  within the row.  Calcite seems to number constants
     *                  as additional fields within the row, after the end of
     *                  the input row.
     * @param compiler  Handle to the compiler.
     */
    public ExpressionCompiler(@Nullable RelNode context, @Nullable DBSPVariablePath inputRow,
                              List<RexLiteral> constants,
                              DBSPCompiler compiler) {
        super(true);
        this.context = context;
        this.inputRow = inputRow;
        this.constants = constants;
        this.rexBuilder = compiler.sqlToRelCompiler.getRexBuilder();
        this.compiler = compiler;
        this.typeCompiler = compiler.getTypeCompiler();
        this.lambdaParameters = new Scopes<>();
        if (inputRow != null &&
                !inputRow.getType().is(DBSPTypeRef.class))
            throw new InternalCompilerError("Expected a reference type for row", inputRow.getNode());
    }

    /** Expand casts to tuple types into component-wise casts */
    public static DBSPExpression expandTupleCast(CalciteObject node, DBSPExpression source, DBSPType destinationType) {
        if (destinationType.is(DBSPTypeBaseType.class)) {
            return source.cast(node, destinationType, DBSPCastExpression.CastType.SqlUnsafe)
                    .applyCloneIfNeeded();
        } else return switch (destinationType.code) {
            case ARRAY, MAP -> source.cast(node, destinationType, DBSPCastExpression.CastType.SqlUnsafe)
                    .applyCloneIfNeeded();
            case TUPLE, RAW_TUPLE -> {
                DBSPTypeTupleBase tuple = destinationType.to(DBSPTypeTupleBase.class);
                DBSPExpression[] fields = new DBSPExpression[tuple.size()];
                DBSPExpression safeSource = source.unwrapIfNullable(
                        node, "Cast to non-nullable type applied to NULL value");
                for (int i = 0; i < tuple.size(); i++) {
                    if (source.is(DBSPBaseTupleExpression.class) &&
                            source.to(DBSPBaseTupleExpression.class).isNull()) {
                        // NULL tuple literal
                        fields[i] = source.getType().to(DBSPTypeTupleBase.class).getFieldExpressionType(i).none();
                    } else {
                        fields[i] = expandTupleCast(node, safeSource.field(i), tuple.getFieldType(i));
                    }
                }
                DBSPExpression convertedTuple;
                if (destinationType.code == RAW_TUPLE) {
                    convertedTuple = new DBSPRawTupleExpression(node, destinationType.to(DBSPTypeRawTuple.class), fields);
                } else {
                    convertedTuple = new DBSPTupleExpression(node, destinationType.to(DBSPTypeTuple.class), fields);
                }
                if (destinationType.mayBeNull) {
                    if (!source.getType().mayBeNull) {
                        yield convertedTuple;
                    } else {
                        DBSPExpression condition = source.is_null();
                        DBSPExpression positive = destinationType.none();
                        yield new DBSPIfExpression(node, condition, positive, convertedTuple);
                    }
                } else {
                    // This will panic at runtime if the source tuple is null
                    yield convertedTuple;
                }
            }
            default -> throw new InternalCompilerError("Unexpected type in cast " + destinationType);
        };
    }

    public static DBSPExpression expandTuple(CalciteObject node, DBSPExpression source) {
        return expandTupleCast(node, source, source.getType());
    }

    public DBSPExpression inputIndex(CalciteObject node, int index) {
        if (this.inputRow == null)
            throw new InternalCompilerError("Row referenced without a row context", node);
        // Unfortunately it looks like we can't trust the type coming from Calcite.
        DBSPTypeTuple type = this.inputRow.getType().deref().to(DBSPTypeTuple.class);
        if (index < type.size()) {
            DBSPExpression field = this.inputRow.deref().field(index);
            if (field.getType().is(DBSPTypeNull.class)) {
                // Optimize away field accesses in ROW members which have null types.
                return field.getType().none();
            }
            return field.applyCloneIfNeeded();
        }
        if (index - type.size() < this.constants.size())
            return this.visitLiteral(this.constants.get(index - type.size()));
        throw new InternalCompilerError("Index in row out of bounds ", node);
    }

    /** Convert an expression that refers to a field in the input row.
     * @param inputRef   index in the input row.
     * @return           the corresponding DBSP expression. */
    @SuppressWarnings("UnnecessaryLocalVariable")
    @Override
    public DBSPExpression visitInputRef(RexInputRef inputRef) {
        CalciteObject node = CalciteObject.create(this.context, inputRef);
        DBSPExpression result = this.inputIndex(node, inputRef.getIndex());
        // It is strange that the following does not hold
        // DBSPType type = this.typeCompiler.convertType(inputRef.getType(), false);
        // Utilities.enforce(type.sameType(result.getType()));
        return result;
    }

    @Override
    public DBSPExpression visitCorrelVariable(RexCorrelVariable correlVariable) {
        CalciteObject node = CalciteObject.create(this.context, correlVariable);
        if (this.inputRow == null)
            throw new InternalCompilerError("Correlation variable referenced without a row context", node);
        return this.inputRow.deref();
    }

    /** The Calcite optimizer must remove all subqueries */
    @Override
    public DBSPExpression visitSubQuery(RexSubQuery subQuery) {
        CalciteObject node = CalciteObject.create(this.context, subQuery);
        throw new InternalCompilerError("Subquery was not removed by the optimizer", node);
    }

    @Override
    public DBSPExpression visitLiteral(RexLiteral literal) {
        CalciteObject node = CalciteObject.create(this.context, literal);
        try {
            DBSPType type = this.typeCompiler.convertType(node.getPositionRange(), literal.getType(), false);
            if (literal.isNull())
                return DBSPLiteral.none(type);
            switch (type.code) {
                case INT8, INT16, INT32, INT64, UINT8, UINT16, UINT32, UINT64:
                    DBSPTypeInteger intType = type.to(DBSPTypeInteger.class);
                    return switch (intType.getWidth()) {
                        case 8 -> new DBSPI8Literal(Objects.requireNonNull(literal.getValueAs(Byte.class)));
                        case 16 -> new DBSPI16Literal(Objects.requireNonNull(literal.getValueAs(Short.class)));
                        case 32 -> new DBSPI32Literal(Objects.requireNonNull(literal.getValueAs(Integer.class)));
                        case 64 -> new DBSPI64Literal(Objects.requireNonNull(literal.getValueAs(Long.class)));
                        default -> throw new UnsupportedOperationException("Unsupported integer width type " +
                                intType.getWidth());
                    };
                case DOUBLE:
                    return new DBSPDoubleLiteral(Objects.requireNonNull(literal.getValueAs(Double.class)));
                case REAL:
                    return new DBSPRealLiteral(Objects.requireNonNull(literal.getValueAs(Float.class)));
                case STRING:
                    String str = Objects.requireNonNull(literal.getValueAs(String.class));
                    return new DBSPStringLiteral(CalciteObject.EMPTY, type, Utf8String.fromJava(str));
                case BOOL:
                    return new DBSPBoolLiteral(Objects.requireNonNull(literal.getValueAs(Boolean.class)));
                case DECIMAL:
                    return new DBSPDecimalLiteral(
                            node, type, Objects.requireNonNull(literal.getValueAs(BigDecimal.class)));
                case KEYWORD:
                    return new DBSPKeywordLiteral(node, Objects.requireNonNull(literal.getValue()).toString());
                case INTERVAL_SHORT: {
                    BigDecimal milliseconds = literal.getValueAs(BigDecimal.class);
                    // Multiply by 1000 to get microseconds
                    long value = Objects.requireNonNull(milliseconds).movePointRight(3).longValue();
                    return DBSPShortIntervalLiteral.fromMicroseconds(node, type, value);
                }
                case INTERVAL_LONG: {
                    int value = Objects.requireNonNull(literal.getValueAs(Integer.class));
                    return new DBSPLongIntervalLiteral(node, type, value);
                }
                case TIMESTAMP:
                    return new DBSPTimestampLiteral(node, type,
                            Objects.requireNonNull(literal.getValueAs(TimestampString.class)));
                case TIMESTAMP_TZ:
                    return new DBSPTimestampTzLiteral(node, type,
                            Objects.requireNonNull(literal.getValueAs(TimestampWithTimeZoneString.class)));
                case DATE:
                    return new DBSPDateLiteral(node, type, Objects.requireNonNull(literal.getValueAs(DateString.class)));
                case GEOPOINT:
                    Point point = literal.getValueAs(Point.class);
                    Coordinate c = Objects.requireNonNull(point).getCoordinate();
                    return new DBSPGeoPointConstructor(node,
                            new DBSPDoubleLiteral(c.getOrdinate(0)),
                            new DBSPDoubleLiteral(c.getOrdinate(1)),
                            type);
                case TIME:
                    return new DBSPTimeLiteral(node, type, Objects.requireNonNull(
                            literal.getValueAs(TimeString.class)));
                case BYTES:
                    DBSPTypeBinary bin = type.to(DBSPTypeBinary.class);
                    byte[] data = literal.getValueAs(byte[].class);
                    if (bin.precision != IHasPrecision.UNLIMITED_PRECISION && bin.fixed) {
                        if (data != null && data.length != bin.precision) {
                            // There is a bug in Calcite where the value does not match the type.
                            byte[] actual = new byte[bin.precision];
                            System.arraycopy(data, 0, actual, 0, Math.min(data.length, bin.precision));
                            data = actual;
                        }
                    }
                    return new DBSPBinaryLiteral(node, type, data);
                case UUID:
                    return new DBSPUuidLiteral(node, type, literal.getValueAs(UUID.class));
                default:
                    break;
            }
        } catch (BaseCompilerException ex) {
            throw ex;
        } catch (Throwable ex) {
            throw new UnimplementedException(node, ex);
        }
        throw new UnimplementedException(
                "Support for literals of type " + literal.getType() + " not yet implemented", node);
    }

    // Like makeBinaryExpression, but accepts multiple operands.
    public static DBSPExpression makeBinaryExpressions(
            CalciteObject node, DBSPType type, DBSPOpcode opcode, List<DBSPExpression> operands) {
        Utilities.enforce(operands.size() >= 2,
                () -> "Expected at least two operands for binary expression " + opcode);

        boolean sameType = true;
        for (DBSPExpression expr: operands) {
            if (!expr.getType().sameType(type)) {
                sameType = false;
                break;
            }
        }

        if (!sameType) {
            // Combine from left to right
            DBSPExpression accumulator = operands.get(0);
            for (int i = 1; i < operands.size(); i++)
                accumulator = makeBinaryExpression(node, type, opcode, accumulator, operands.get(i));
            return accumulator.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
        } else {
            // If all expressions have the same type, use a balanced binary tree
            List<DBSPExpression> results = new ArrayList<>();
            for (int i = 0; i < (operands.size() / 2) * 2; i += 2) {
                DBSPExpression tmp = makeBinaryExpression(node, type, opcode, operands.get(i), operands.get(i + 1));
                results.add(tmp);
            }
            if (operands.size() % 2 == 1) {
                results.add(operands.get(operands.size() - 1));
            }
            if (results.size() == 1) {
                return results.get(0).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
            }
            return makeBinaryExpressions(node, type, opcode, results);
        }
    }

    /** AND a list of Boolean expressions */
    public static DBSPExpression conjunction(List<DBSPExpression> operands) {
        if (operands.size() == 1)
            return operands.get(0);
        boolean nullable = false;
        for (DBSPExpression operand : operands)
            nullable |= operand.getType().mayBeNull;
        return makeBinaryExpressions(
                operands.get(0).getNode(), DBSPTypeBool.create(nullable), DBSPOpcode.AND, operands);
    }

    @SuppressWarnings("unused")
    public static boolean needCommonType(DBSPOpcode opcode, DBSPType result, DBSPType left, DBSPType right) {
        if (opcode == DBSPOpcode.CONCAT) return false;
        if (opcode == DBSPOpcode.SUB && left.is(IsDateType.class) && right.is(IsDateType.class))
            return true;
        if (opcode.isComparison()) {
            // A comparison with a date or time value needs a common type
            if (left.is(IsDateType.class) || right.is(IsDateType.class))
                return true;
            // A comparison between a string and an interval needs a common type;
            // intervals with different units are compared without casts
            if (left.is(DBSPTypeString.class) && right.is(IsIntervalType.class) ||
                    left.is(IsIntervalType.class) && right.is(DBSPTypeString.class))
                return true;
        }
        // Dates can be mixed with interval types in a binary operation
        if (left.is(IsTimeRelatedType.class)) return false;
        if (right.is(IsTimeRelatedType.class)) return false;
        // Allow arithmetic on different DECIMAL types
        if (left.is(DBSPTypeDecimal.class) && right.is(DBSPTypeDecimal.class))
            return false;
        // Allow mixing different string types in an operation
        return !left.is(DBSPTypeString.class) || !right.is(DBSPTypeString.class);
    }

    public static DBSPExpression makeBinaryExpression(
            CalciteObject node, DBSPType type, DBSPOpcode opcode, List<DBSPExpression> operands) {
        if (operands.size() != 2)
            throw new InternalCompilerError("Expected 2 operands, got " + operands.size(), node);
        DBSPExpression left = operands.get(0);
        DBSPExpression right = operands.get(1);
        Utilities.enforce(left != null && right != null,
                () -> "Null operand for binary expression " + opcode + ": " + left + ", " + right);
        return makeBinaryExpression(node, type, opcode, left, right);
    }

    /** Creates a call to the INDICATOR function, which returns 0 for None and 1 for Some.
     * For tuples it returns the multiplication of the indicator for all fields.
     * This is used in the implementation of COUNT(a, b). */
    public static DBSPExpression makeIndicator(
            CalciteObject node, DBSPType resultType, DBSPExpression argument) {
        Utilities.enforce(!resultType.mayBeNull);
        Utilities.enforce(resultType.is(IsNumericType.class));
        DBSPType argType = argument.getType();
        if (argType.is(DBSPTypeTuple.class) &&
                argType.to(DBSPTypeTuple.class).originalStruct == null) {
            // This means this is a composite count: COUNT(a, b, c)
            DBSPTypeTupleBase tuple = argument.getType().to(DBSPTypeTuple.class);
            DBSPExpression result = resultType.to(IsNumericType.class).getOne();
            for (int i = 0; i < tuple.size(); i++) {
                DBSPExpression next = makeIndicator(node, resultType, argument.field(i));
                result = new DBSPBinaryExpression(node, resultType, DBSPOpcode.MUL, result, next);
            }
            return result;
        } else {
            // scalar types, but not only.  Nullable structs fall here too.
            if (!argType.mayBeNull) {
                return resultType.to(IsNumericType.class).getOne();
            } else {
                return new DBSPUnaryExpression(node, resultType, DBSPOpcode.INDICATOR, argument.borrow());
            }
        }
    }

    /** Convert an integer to a DECIMAL without a fraction; other expressions do not change */
    static DBSPExpression integerToDecimal(CalciteObject node, DBSPExpression expression) {
        DBSPTypeInteger type = expression.getType().as(DBSPTypeInteger.class);
        if (type == null)
            return expression;
        return expression.cast(node, new DBSPTypeDecimal(node, type.getPrecision(), 0, type.mayBeNull),
                DBSPCastExpression.CastType.SqlUnsafe);
    }

    public static DBSPExpression makeBinaryExpression(
            CalciteObject node, DBSPType type, DBSPOpcode opcode,
            DBSPExpression left, DBSPExpression right) {
        if (opcode.isStrict()) {
            if (left.is(DBSPLiteral.class) && left.to(DBSPLiteral.class).isNull())
                return type.none();
            if (right.is(DBSPLiteral.class) && right.to(DBSPLiteral.class).isNull())
                return type.none();
        }

        if (opcode == DBSPOpcode.DIV || opcode == DBSPOpcode.DIV_NULL || opcode == DBSPOpcode.MOD) {
            // The operands can have different DECIMAL types
            if (right.getType().is(DBSPTypeDecimal.class))
                left = integerToDecimal(node, left);
            else if (left.getType().is(DBSPTypeDecimal.class))
                right = integerToDecimal(node, right);
        }

        // Unfortunately Calcite does not insert implicit casts, so operations
        // may have different argument and result types.  So here we have to
        // potentially insert casts on either operands, and on the result.
        DBSPType leftType = left.getType();
        DBSPType rightType = right.getType();
        boolean anyNull = leftType.mayBeNull || rightType.mayBeNull;
        // DIV_NULL can return NULL even if no operand is nullable
        DBSPType typeWithNull = type.withMayBeNull(anyNull || opcode == DBSPOpcode.DIV_NULL);

        Utilities.enforce(opcode != DBSPOpcode.DIV_NULL || type.mayBeNull,
                () -> "DIV_NULL should produce a nullable result");
        // Type produced by this operation; if different from 'type', a cast may be needed.
        DBSPType expressionResultType;
        if (needCommonType(opcode, type, leftType, rightType)) {
            // Need to cast both operands to a common type.  Find out what it is.
            DBSPType commonBase = TypeCompiler.reduceType(node, leftType, rightType, "", opcode.isComparison());
            expressionResultType = commonBase.withMayBeNull(anyNull);
            if (commonBase.is(DBSPTypeDecimal.class))
                expressionResultType = DBSPTypeDecimal.getDefault().withMayBeNull(anyNull);  // no limits
            if (commonBase.is(IsDateType.class) && opcode == DBSPOpcode.SUB) {
                expressionResultType = type;
            } else if (opcode == DBSPOpcode.DIV_NULL) {
                expressionResultType = commonBase.withMayBeNull(true);
            } else if (opcode == DBSPOpcode.BW_AND ||
                    opcode == DBSPOpcode.BW_OR || opcode == DBSPOpcode.XOR ||
                    opcode == DBSPOpcode.MAX || opcode == DBSPOpcode.MIN ||
                    opcode == DBSPOpcode.ADD ||
                    opcode == DBSPOpcode.SUB || opcode == DBSPOpcode.MUL) {
                // Use the inferred Calcite type for the output as the common type
                commonBase = typeWithNull;
                expressionResultType = commonBase;
            }
            if (opcode == DBSPOpcode.IS_DISTINCT)
                // Never null
                expressionResultType = DBSPTypeBool.create(false);
            else if (opcode.isComparison())
                expressionResultType = DBSPTypeBool.create(anyNull);
            if (commonBase.is(DBSPTypeNull.class)) {
                // Result is always NULL - evaluate to the NULL literal directly
                return DBSPLiteral.none(type);
            }
            if (leftType.code == NULL || !leftType.withMayBeNull(false).sameType(commonBase))
                left = left.cast(node, commonBase.withMayBeNull(leftType.mayBeNull), DBSPCastExpression.CastType.SqlUnsafe);
            if (rightType.code == NULL || !rightType.withMayBeNull(false).sameType(commonBase))
                right = right.cast(node, commonBase.withMayBeNull(rightType.mayBeNull), DBSPCastExpression.CastType.SqlUnsafe);
            if (expressionResultType.is(IsTimeRelatedType.class)) {
                return new DBSPTimeAddSub(node, expressionResultType, opcode, left, right);
            }
        } else {
            // no common base.  Cases:
            // - one operand is a date/time/timestamp
            // - one operand is a string
            // - one operand is a binary
            // - both operands are decimal
            if (leftType.is(DBSPTypeNull.class) || rightType.is(DBSPTypeNull.class)) {
                // Result is always NULL - evaluate to the NULL literal directly
                return DBSPLiteral.none(type);
            }
            if (opcode == DBSPOpcode.MUL || opcode == DBSPOpcode.DIV || opcode == DBSPOpcode.DIV_INTERVAL_NULL) {
                // Multiplication between an interval and a numeric value.
                if (leftType.is(IsIntervalType.class) || rightType.is(IsIntervalType.class)) {
                    // swap operands so that the numeric operand is always right
                    opcode = switch (opcode) {
                        case MUL -> DBSPOpcode.MUL_INTERVAL;
                        case DIV -> DBSPOpcode.DIV_INTERVAL;
                        default -> opcode;
                    };
                    if (rightType.is(IsIntervalType.class) && opcode == DBSPOpcode.MUL_INTERVAL) {
                        if (leftType.is(IsIntervalType.class)) {
                            throw new CompilationError("Operation " + opcode + " between " + leftType.asSqlString() +
                                    " and " + rightType.asSqlString() + " not supported", node);
                        }
                        DBSPExpression tmp = left;
                        left = right;
                        right = tmp;

                        leftType = left.getType();
                        rightType = right.getType();
                    }

                    Utilities.enforce(rightType.is(IsNumericType.class));
                    // Canonicalize the type on the right without information loss
                    if (rightType.is(DBSPTypeInteger.class)) {
                        if (leftType.is(DBSPTypeShortInterval.class)) {
                            right = right.cast(node, DBSPTypeInteger.getType(rightType.getNode(), INT64, rightType.mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                        } else {
                            right = right.cast(node, DBSPTypeInteger.getType(rightType.getNode(), INT32, rightType.mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                        }
                    } else if (rightType.is(DBSPTypeReal.class)) {
                        right = right.cast(node, new DBSPTypeDouble(rightType.getNode(), rightType.mayBeNull),
                                DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    // The result has the type of the interval: compute it in the finest type and cast it,
                    // which truncates it toward zero to the last field of the type
                    DBSPType finest = type.to(IsIntervalType.class).finestType();
                    DBSPExpression result = new DBSPBinaryExpression(node, finest, opcode, left, right);
                    return result.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                }
            }
            if (opcode == DBSPOpcode.SUB || opcode == DBSPOpcode.ADD) {
                // Addition involving a date
                if (leftType.is(IsTimeRelatedType.class) || rightType.is(IsTimeRelatedType.class)) {
                    if (rightType.is(IsNumericType.class))
                        throw new CompilationError("Cannot apply operation " + Utilities.singleQuote(opcode.toString()) +
                                " to arguments of type " + leftType.asSqlString() + " and " + rightType.asSqlString(), node);
                    if (leftType.is(IsIntervalType.class) && !rightType.is(IsIntervalType.class)) {
                        // Move the interval to the right when computing a date +/- interval
                        DBSPExpression tmp = left;
                        left = right;
                        right = tmp;
                    }
                    // There seems to be a bug in Calcite's type inference which returns
                    // nullable results when subtracting non-nullable values.  Correct for that.
                    DBSPExpression result = new DBSPTimeAddSub(node, typeWithNull, opcode, left, right);
                    if (!typeWithNull.sameType(type)) {
                        result = result.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    return result;
                }
            }
            if (leftType.is(IsTimeRelatedType.class) || rightType.is(IsTimeRelatedType.class))
                expressionResultType = typeWithNull;
            else if (leftType.is(DBSPTypeString.class) && rightType.is(DBSPTypeString.class))
                expressionResultType = typeWithNull;
            else if (leftType.is(DBSPTypeBinary.class) && rightType.is(DBSPTypeBinary.class))
                expressionResultType = typeWithNull;
            else if (leftType.is(DBSPTypeDecimal.class) && rightType.is(DBSPTypeDecimal.class))
                // DECIMAL(p, 0) % INT has type INT; the type of the divisor holds every remainder
                expressionResultType = type.is(DBSPTypeDecimal.class) ? typeWithNull : rightType.withMayBeNull(anyNull);
            else
                throw new UnsupportedException("Operation " + opcode + " on " +
                        left.getType().asSqlString() + " and " + right.getType().asSqlString(), node);
            if (opcode == DBSPOpcode.IS_DISTINCT)
                // Never null
                expressionResultType = DBSPTypeBool.create(false);
            else if (opcode.isComparison())
                expressionResultType = DBSPTypeBool.create(anyNull);
        }
        DBSPExpression call = new DBSPBinaryExpression(node, expressionResultType, opcode, left, right);
        return call.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
    }

    public static DBSPExpression makeUnaryExpression(
            CalciteObject node, DBSPType type, DBSPOpcode op, List<DBSPExpression> operands) {
        if (operands.size() != 1)
            throw new InternalCompilerError("Expected 1 operands, got " + operands.size(), node);
        DBSPExpression operand = operands.get(0);
        if (operand == null)
            throw new UnimplementedException("Found unimplemented expression in " + node, node);
        DBSPType resultType = operand.getType();
        if (op.toString().startsWith("is_"))
            // these do not produce nullable results
            resultType = resultType.withMayBeNull(false);
        DBSPExpression expr = new DBSPUnaryExpression(node, resultType, op, operand);
        return expr.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
    }

    static void validateArgCount(CalciteObject node, String name, int argCount, Integer... expectedArgCount) {
        boolean legal = false;
        for (int e: expectedArgCount) {
            if (e == argCount) {
                legal = true;
                break;
            }
        }
        if (!legal) {
            throw operandCountError(node, name, argCount);
        }
    }

    static String getCallName(SqlOperator operator) {
        return operator.getName().toLowerCase();
    }

    static String getCallName(RexCall call) {
        return getCallName(call.op);
    }

    /** Build a call to a runtime function whose name encodes the types of its operands.
     * Such a function returns a nullable value only when one of its operands is nullable.
     *
     * @param adjustNullability If false, trust resultType instead. */
    static DBSPExpression makeCall(CalciteObject node, String functionName, DBSPType resultType,
                                   boolean adjustNullability, DBSPExpression[] operands) {
        boolean operandNullable = Linq.any(operands, op -> op.getType().mayBeNull);
        if (operands.length == 0 || !adjustNullability || !resultType.mayBeNull || operandNullable)
            return new DBSPApplyExpression(node, functionName, resultType, operands);
        DBSPExpression call = new DBSPApplyExpression(
                node, functionName, resultType.withMayBeNull(false), operands);
        return call.castToNullable();
    }

    /** Returns {@code interval}; fails at runtime if it is NULL or not positive */
    static DBSPExpression assertPositiveInterval(CalciteObject node, DBSPExpression interval) {
        DBSPType type = interval.getType();
        String functionName = AssertPositiveIntervalFunction.NAME + "_" +
                type.to(DBSPTypeBaseType.class).shortName() + type.nullableSuffix();
        return new DBSPApplyExpression(node, functionName, type.withMayBeNull(false), interval);
    }

    public static DBSPExpression compilePolymorphicFunction(
            boolean adjustNullability, String opName, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        validateArgCount(node, opName, ops.size(), expectedArgCount);
        StringBuilder functionName = new StringBuilder(opName);
        DBSPExpression[] operands = ops.toArray(new DBSPExpression[0]);
        for (DBSPExpression op: ops)
            // Form the function name from the argument types
            functionName.append("_").append(op.getType().baseTypeWithSuffix());
        return makeCall(node, functionName.toString(), resultType, adjustNullability, operands);
    }

    /**
     * Compile a function call into a family of Rust functions,
     * depending on the argument types.
     * @param  call Operation that is compiled.
     * @param  node CalciteObject holding the call.
     * @param  adjustNullability  If true infer nullability from arguments' nullability.  Else trust the supplied type.
     * @param  resultType Type of result produced by call.  We assume that
     *                    the typechecker is right, and this is the correct
     *                    result produced by this function, modulo nullability.  No cast needed.
     * @param  ops  Translated operands for the call.
     * @param  expectedArgCount A list containing all known possible argument counts. */
    static DBSPExpression compilePolymorphicFunction(
            boolean adjustNullability,
            RexCall call, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        String opName = getCallName(call);
        return compilePolymorphicFunction(adjustNullability, opName, node, resultType, ops, expectedArgCount);
    }

    static String typeString(DBSPType type) {
        DBSPTypeArray vec = type.as(DBSPTypeArray.class);
        String result = "";
        if (vec != null)
            // This is the reverse of what you may expect
            result = vec.getElementType().nullableUnderlineSuffix() + "vec";
        result += type.nullableUnderlineSuffix();
        return result;
    }

    /**
     * Compile a function call into a Rust function.
     *
     * @param adjustNullability If true infer nullability from the arguments' nullability.
     *                          Else trust the supplied type.
     * @param baseName         Base name of the called function in Rust.
     *                         To this name we append information about argument nullabilty.
     * @param node             CalciteObject holding the call.
     * @param resultType       Type of result produced by call.
     * @param ops              Translated operands for the call.
     * @param expectedArgCount A list containing all known possible argument counts.
     */
    static DBSPExpression compileFunction(boolean adjustNullability, String baseName, CalciteObject node,
                                          DBSPType resultType, List<DBSPExpression> ops, Integer... expectedArgCount) {
        StringBuilder builder = new StringBuilder(baseName);
        validateArgCount(node, baseName, ops.size(), expectedArgCount);
        DBSPExpression[] operands = ops.toArray(new DBSPExpression[0]);
        if (expectedArgCount.length > 1)
            // If the function can have a variable number of arguments, postfix with the argument count
            builder.append(operands.length);
        for (DBSPExpression e: ops) {
            DBSPType type = e.getType();
            builder.append(typeString(type));
        }
        return makeCall(node, builder.toString(), resultType, adjustNullability, operands);
    }

    static DBSPExpression compileFunction(String baseName, CalciteObject node,
                                          DBSPType resultType, List<DBSPExpression> ops, Integer... expectedArgCount) {
        return compileFunction(true, baseName, node, resultType, ops, expectedArgCount);
    }

    /**
     * Compile a function call into a Rust function.
     * @param  adjustNullability If true infer nullability from the arguments' nullability.
     *                           Else trust the supplied type.
     * @param  call Call that is being compiled.
     * @param  node CalciteObject holding the call.
     * @param  resultType Type of result produced by call.
     * @param  ops  Translated operands for the call.
     * @param  expectedArgCount A list containing all known possible argument counts.
     */
    static DBSPExpression compileFunction(
            boolean adjustNullability, RexCall call, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        return compileFunction(adjustNullability, getCallName(call), node, resultType, ops, expectedArgCount);
    }

    static DBSPExpression compileFunction(
            RexCall call, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        return compileFunction(true, call, node, resultType, ops, expectedArgCount);
    }

    /**
     * Compile a function call into a Rust function; if any of the arguments is NULL, the result is NULL.
     * @param  adjustNullability If true infer nullability from the arguments' nullability.
     *                           Pass false for a function that returns NULL for non-NULL
     *                           arguments, e.g., parse_date.
     * @param  call Call that is being compiled.
     * @param  node CalciteObject holding the call.
     * @param  resultType Type of result produced by call.
     * @param  ops  Translated operands for the call.
     * @param  expectedArgCount A list containing all known possible argument counts.
     */
    static DBSPExpression compileStrictFunction(
            boolean adjustNullability, String baseName, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        for (DBSPExpression op: ops) {
            if (op.is(DBSPLiteral.class) && op.to(DBSPLiteral.class).isNull())
                return resultType.none();
        }
        return compileFunction(adjustNullability, baseName, node, resultType, ops, expectedArgCount);
    }

    static DBSPExpression compileStrictFunction(
            boolean adjustNullability, RexCall call, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        return compileStrictFunction(adjustNullability, getCallName(call), node, resultType, ops, expectedArgCount);
    }

    static DBSPExpression compileStrictFunction(
            RexCall call, CalciteObject node, DBSPType resultType,
            List<DBSPExpression> ops, Integer... expectedArgCount) {
        return compileStrictFunction(true, call, node, resultType, ops, expectedArgCount);
    }

    /**
     * Compile a function call into a Rust function.
     * One of the arguments is a keyword.
     * @param  call Call operation that is translated.
     * @param  node CalciteObject holding the call.
     * @param  functionName Name to use for function; if not specified name is derived from call.
     * @param  resultType Type of result produced by call.
     * @param  ops  Translated operands for the call.
     * @param  keywordIndex  Index in ops of the argument that is a keyword.
     * @param  expectedArgCount A list containing all known possible argument counts.
     */
    static DBSPExpression compileKeywordFunction(
            RexCall call, CalciteObject node, @Nullable String functionName,
            DBSPType resultType, List<DBSPExpression> ops,
            int keywordIndex, Integer... expectedArgCount) {
        DBSPKeywordLiteral keyword = ops.get(keywordIndex).to(DBSPKeywordLiteral.class);
        StringBuilder name = new StringBuilder();
        String baseName = functionName != null ? functionName : getCallName(call);
        validateArgCount(node, baseName, ops.size(), expectedArgCount);
        if (ops.size() <= keywordIndex)
            throw operandCountError(node, baseName,  ops.size());
        name.append(baseName)
                .append("_")
                .append(keyword);
        DBSPExpression[] operands = new DBSPExpression[ops.size() - 1];
        int index = 0;
        for (int i = 0; i < ops.size(); i++) {
            DBSPExpression op = ops.get(i);
            if (i == keywordIndex)
                continue;
            operands[index] = op;
            index++;
            name.append("_").append(op.getType().baseTypeWithSuffix());
        }
        return makeCall(node, name.toString(), resultType, true, operands);
    }

    void ensureString(List<DBSPExpression> ops, int argument) {
        DBSPExpression arg = ops.get(argument);
        if (!arg.getType().is(DBSPTypeString.class))
            ops.set(argument, arg.cast(arg.getNode(), DBSPTypeString.varchar(arg.getType().mayBeNull),
                    DBSPCastExpression.CastType.SqlUnsafe));
    }

    void ensureDouble(CalciteObject node, List<DBSPExpression> ops, int argument) {
        DBSPExpression arg = ops.get(argument);
        if (!arg.getType().is(DBSPTypeDouble.class))
            ops.set(argument, arg.cast(node, new DBSPTypeDouble(arg.getType().getNode(), arg.getType().mayBeNull),
                    DBSPCastExpression.CastType.SqlUnsafe));
    }

    void ensureInteger(CalciteObject node, List<DBSPExpression> ops, int argument) {
        DBSPExpression arg = ops.get(argument);
        DBSPTypeInteger expected = DBSPTypeInteger.getType(arg.getType().getNode(), INT32, arg.getType().mayBeNull);
        if (!arg.getType().sameType(expected))
            ops.set(argument, arg.cast(node, expected, DBSPCastExpression.CastType.SqlUnsafe));
    }

    /** Ensure that a specific operand is interpreted as a KEYWORD */
    void ensureKeyword(CalciteObject node, List<DBSPExpression> ops, int argument) {
        DBSPExpression arg = ops.get(argument);
        if (arg.getType().sameType(DBSPTypeKeyword.INSTANCE))
            return;
        if (arg.is(DBSPStringLiteral.class)) {
            Utf8String keyword = Objects.requireNonNull(arg.to(DBSPStringLiteral.class).value);
            ops.set(argument, new DBSPKeywordLiteral(node, keyword.toJavaString()));
            return;
        }
        throw new CompilationError("Unknown keyword", node);
    }

    @SuppressWarnings("SameParameterValue")
    void nullLiteralToNullArray(List<DBSPExpression> ops, int arg) {
        if (ops.get(arg).is(DBSPNullLiteral.class)) {
            ops.set(arg, new DBSPTypeArray(DBSPTypeNull.INSTANCE, true).none());
        }
    }

    /** The name of the runtime function that implements the array or map function
     * {@code operator}: the lowercase operator name, followed by N (nullable) or _ for each
     * operand type */
    public static String getArrayOrMapCallName(SqlOperator operator, DBSPType... operandTypes) {
        StringBuilder builder = new StringBuilder(getCallName(operator));
        for (DBSPType type : operandTypes)
            builder.append(type.nullableUnderlineSuffix());
        return builder.toString();
    }

    String getArrayOrMapCallName(RexCall call, DBSPExpression... ops) {
        DBSPType[] types = Linq.map(ops, DBSPExpression::getType, DBSPType.class);
        return getArrayOrMapCallName(call.op, types);
    }

    /** The name of the runtime function that implements SORT_ARRAY for an array of type
     * {@code arrayType}: the lowercase operator name, followed by N if the array is nullable */
    public static String getSortArrayCallName(SqlOperator operator, DBSPType arrayType) {
        String name = getCallName(operator);
        return arrayType.mayBeNull ? name + "N" : name;
    }

    /**
     * Creates the method name of the array function with the final character
     * being "_" (not null) or "N" (nullable) based on the nullability of the array elements
     * <br>
     * Example:
     * <br>
     * if array_max({1?, 2?, null, 3?}) => array_max_N <br>
     * if array_max({1?, 2?, null, 3?}?) => array_maxNN
     * @param call  The call that is being compiled.
     * @param ops   Translated operands for the call.
     * @return  The method name with final character considering the nullability of array elements
     */
    String getArrayCallNameWithElemNullability(RexCall call, DBSPExpression... ops) {
        String s = getArrayOrMapCallName(call, ops);
        DBSPTypeArray vec = ops[0].type.to(DBSPTypeArray.class);
        DBSPType elemType = vec.getElementType();
        s = s + elemType.nullableUnderlineSuffix();
        return s;
    }

    DBSPArrayExpression arrayConstructor(CalciteObject node, DBSPType type, List<DBSPExpression> ops) {
        DBSPTypeArray vec = type.to(DBSPTypeArray.class);
        DBSPType elemType = vec.getElementType();
        List<DBSPExpression> args = Linq.map(ops, o -> o.cast(node, elemType,
                DBSPCastExpression.CastType.SqlUnsafe));
        return new DBSPArrayExpression(node, type, args);
    }

    /** Ensures that all the elements of array 'vec' are of the expectedType
     * @param vec the Array of elements
     * @param expectedElementType the expected type of the elements */
    DBSPExpression ensureArrayElementsOfType(CalciteObject node, DBSPExpression vec, DBSPType expectedElementType) {
        DBSPTypeArray argType = vec.getType().to(DBSPTypeArray.class);
        DBSPType argElemType = argType.getElementType();
        DBSPType expectedVecType = new DBSPTypeArray(expectedElementType, vec.type.mayBeNull);
        if (!argElemType.sameType(expectedElementType))
            vec = vec.cast(node, expectedVecType, DBSPCastExpression.CastType.SqlUnsafe);
        return vec;
    }

    @Override
    public DBSPExpression visitFieldAccess(RexFieldAccess field) {
        CalciteObject node = CalciteObject.create(this.context, field);
        DBSPExpression source = field.getReferenceExpr().accept(this);
        RelDataTypeField dataField = field.getField();
        return new DBSPFieldExpression(node, source, dataField.getIndex()).applyCloneIfNeeded();
    }

    static CompilationError operandCountError(CalciteObject node, String name, int operandCount) {
        return new CompilationError(
                "Function " + Utilities.singleQuote(name) + " with " +
                        operandCount + " arguments is unknown", node);
    }

    /** Warn if {@code arg} is a constant pattern that the Rust regex crate rejects for sure;
     * the warning points at {@code call}, since literals carry no source position */
    void checkRegexLiteral(CalciteObject call, DBSPExpression arg) {
        if (!arg.is(DBSPStringLiteral.class))
            return;
        Utf8String value = arg.to(DBSPStringLiteral.class).value;
        if (value == null)
            return;
        String pattern = value.toJavaString();
        String construct = RustRegexChecker.unsupportedConstruct(pattern);
        if (construct != null)
            this.compiler.reportWarning(call.getPositionRange(), RustRegexChecker.WARNING,
                    RustRegexChecker.message(pattern, construct));
    }

    /** Parse the regular expression {@code arg} of {@code call} */
    @Nullable
    DBSPExpression makeRegex(CalciteObject call, DBSPExpression arg) {
        this.checkRegexLiteral(call, arg);
        DBSPType argType = arg.getType();
        if (!argType.is(DBSPTypeString.class)) {
            this.compiler.reportWarning(argumentPosition(call, arg),
                    "Suspicious argument",
                    "Regular expression argument expression should have type CHAR, but it has type " + argType.asSqlString());
            arg = arg.cast(arg.getNode(), DBSPTypeString.varchar(arg.getType().mayBeNull),
                    DBSPCastExpression.CastType.SqlUnsafe);
        }
        DBSPTypeUser user = new DBSPTypeUser(CalciteObject.EMPTY, USER, "ParsedRegex", argType.mayBeNull);
        return new DBSPApplyExpression(CalciteObject.EMPTY,
                "make_regex" + argType.nullableUnderlineSuffix(),
                user, arg);
    }

    @Nullable
    DBSPExpression makeTimezone(CalciteObject call, DBSPExpression arg) {
        DBSPType argType = arg.getType();
        if (!argType.is(DBSPTypeString.class)) {
            this.compiler.reportWarning(argumentPosition(call, arg),
                    "Suspicious argument",
                    "Timezone expression should have type CHAR, but it has type " + argType.asSqlString());
            arg = arg.cast(arg.getNode(), DBSPTypeString.varchar(arg.getType().mayBeNull),
                    DBSPCastExpression.CastType.SqlUnsafe);
        }
        DBSPTypeUser user = new DBSPTypeUser(CalciteObject.EMPTY, USER, "Zone", argType.mayBeNull);
        return new DBSPApplyExpression(CalciteObject.EMPTY,
                "parse_timezone" + argType.nullableUnderlineSuffix(),
                user, arg);
    }

    /** Check for polymorphic strict functions: if any operand is the NULL literal, replace with NULL */
    @Nullable
    DBSPExpression strictnessCheck(List<DBSPExpression> ops, DBSPType resultType) {
        for (DBSPExpression op: ops) {
            if (op.is(DBSPLiteral.class) && op.to(DBSPLiteral.class).isNull())
                return resultType.none();
        }
        return null;
    }

    private boolean validateCast(DBSPType from, DBSPType to, boolean safe) {
        if (from.is(DBSPTypeBinary.class) && to.is(IsDateType.class))
            return false;
        if (from.is(DBSPTypeNull.class))
            return true;
        if (from.is(DBSPTypeBaseType.class) && to.is(DBSPTypeBaseType.class))
            return true;
        if (from.is(DBSPTypeVariant.class) || to.is(DBSPTypeVariant.class))
            return true;
        if (from.is(DBSPTypeAny.class) || to.is(DBSPTypeAny.class))
            return true;

        if (from.is(DBSPTypeArray.class)) {
            if (!to.is(DBSPTypeArray.class))
                return false;
            return validateCast(from.to(DBSPTypeArray.class).getElementType(),
                    to.to(DBSPTypeArray.class).getElementType(), safe);
        }
        if (from.is(DBSPTypeMap.class)) {
            if (!to.is(DBSPTypeMap.class))
                return false;
            DBSPTypeMap fromMap = from.to(DBSPTypeMap.class);
            DBSPTypeMap toMap = to.to(DBSPTypeMap.class);
            return validateCast(fromMap.getValueType(), toMap.getValueType(), safe) &&
                    validateCast(fromMap.getKeyType(), toMap.getKeyType(), safe);
        }
        if (safe && to.is(DBSPTypeTuple.class)) {
            // Currently we do not support safe casts that return ROW values
            return false;
        }
        if (from.is(DBSPTypeTuple.class)) {
            if (!to.is(DBSPTypeTuple.class))
                return false;
            DBSPTypeTuple fromTuple = from.to(DBSPTypeTuple.class);
            DBSPTypeTuple toTuple = to.to(DBSPTypeTuple.class);
            if (fromTuple.size() != toTuple.size())
                return false;
            for (int i = 0; i < fromTuple.size(); i++) {
                if (!validateCast(fromTuple.getFieldType(i), toTuple.getFieldType(i), safe))
                    return false;
            }
            return true;
        }
        return false;
    }

    /** The position of an argument of a call, or the position of the whole call
     * when the argument has none, e.g., a folded constant. */
    static SourcePositionRange argumentPosition(CalciteObject call, DBSPExpression argument) {
        SourcePositionRange position = argument.getSourcePosition();
        if (position.isValid())
            return position;
        return call.getPositionRange();
    }

    @SuppressWarnings("SameParameterValue")
    void checkFormatArg(CalciteObject call, List<DBSPExpression> args, int formatPosition) {
        if (formatPosition >= args.size())
            return;
        DBSPExpression formatArg = args.get(formatPosition);
        SourcePositionRange formatArgPosition = argumentPosition(call, formatArg);
        DBSPType formatArgType = formatArg.getType();
        if (!formatArgType.is(DBSPTypeString.class)) {
            this.compiler.reportWarning(formatArgPosition,
                    "Suspicious argument",
                    "Format argument is expected to be a string, but the type is " + formatArgType.asSqlString());
            return;
        }
        if (formatArg.is(DBSPStringLiteral.class)) {
            Utf8String str = formatArg.to(DBSPStringLiteral.class).value;
            if (str == null) {
                this.compiler.reportWarning(formatArgPosition,
                        "Suspicious argument",
                        "Format argument is NULL.");
                return;
            }
            if (!str.toJavaString().contains("%")) {
                this.compiler.reportWarning(formatArgPosition,
                        "Suspicious argument",
                        "Format argument does not look like a format string.");
                return;
            }
        } else if (formatArg.is(DBSPCastExpression.class)) {
            // This may be a sign that the format string is
            DBSPCastExpression cast = formatArg.to(DBSPCastExpression.class);
            if (!cast.source.getType().is(DBSPTypeString.class)) {
                this.compiler.reportWarning(formatArgPosition,
                        "Suspicious argument",
                        "Format argument does not look like a format string.");
                return;
            }
        }
        if (args.size() == 2) {
            DBSPExpression otherArg = args.get(1 - formatPosition);
            if (otherArg.is(DBSPStringLiteral.class)) {
                Utf8String strData = otherArg.to(DBSPStringLiteral.class).value;
                if (strData != null && strData.toJavaString().contains("%")) {
                    this.compiler.reportWarning(argumentPosition(call, otherArg),
                            "Suspicious argument",
                            "Are the two arguments swapped?");
                }
            }
        }
    }

    /** For a MAP key with a nullable type, a call that returns the key and
     * logs a deprecation error the first time a key is NULL */
    public static DBSPExpression checkMapKey(CalciteObject node, DBSPExpression key) {
        if (!key.getType().mayBeNull)
            return key;
        return new DBSPApplyExpression(node, "check_map_keyN", key.getType(), key);
    }

    /** Name of the warning; silenced by {@code SET FELDERA_IGNORE_WARNING_SEARCHED_VALUE_TYPE = ON} */
    private static final String SEARCHED_VALUE_TYPE = "Searched value type";

    /** True if {@code expression} is a constant integer or DECIMAL that {@code type} can represent */
    private static boolean isNumberOfType(DBSPExpression expression, DBSPType type) {
        BigDecimal value = null;
        if (expression.is(DBSPIntLiteral.class) && !expression.to(DBSPLiteral.class).isNull())
            value = new BigDecimal(Objects.requireNonNull(expression.to(DBSPIntLiteral.class).getValue()));
        else if (expression.is(DBSPDecimalLiteral.class))
            value = expression.to(DBSPDecimalLiteral.class).value;
        if (value == null)
            return false;
        value = value.stripTrailingZeros();
        int integerDigits = value.precision() - value.scale();
        if (type.is(DBSPTypeInteger.class))
            return value.scale() <= 0 && type.to(DBSPTypeInteger.class)
                    .getLiteral(CalciteObject.EMPTY, value.toBigInteger()) != null;
        if (type.is(DBSPTypeDecimal.class)) {
            DBSPTypeDecimal decimal = type.to(DBSPTypeDecimal.class);
            return value.scale() <= decimal.scale && integerDigits <= decimal.precision - decimal.scale;
        }
        return false;
    }

    /** True if '=' converts a number of type {@code exact} to the floating point type {@code type} */
    private static boolean comparedAsFloat(DBSPType exact, DBSPType type) {
        return type.is(DBSPTypeFP.class) && (exact.is(DBSPTypeInteger.class) || exact.is(DBSPTypeDecimal.class));
    }

    /** The type in which a value of type {@code valueType} is compared with elements of type {@code elementType} */
    private static DBSPType searchType(CalciteObject node, DBSPType elementType, DBSPType valueType) {
        boolean nullable = elementType.mayBeNull || valueType.mayBeNull;
        if (comparedAsFloat(valueType, elementType))
            return elementType.withMayBeNull(nullable);
        if (comparedAsFloat(elementType, valueType))
            return valueType.withMayBeNull(nullable);
        return TypeCompiler.reduceType(node, elementType, valueType, "", true);
    }

    /** True if the compiler can compare a value of type {@code valueType} with elements of type
     * {@code elementType}.  False for VARIANT and INTEGER, or for UUID and VARCHAR. */
    private static boolean comparable(CalciteObject node, DBSPType elementType, DBSPType valueType) {
        if (!needCommonType(DBSPOpcode.EQ, DBSPTypeBool.create(true), elementType, valueType))
            return true;
        try {
            searchType(node, elementType, valueType);
            return true;
        } catch (BaseCompilerException ignored) {
            return false;
        }
    }

    /** True if {@code type} may have no value that is equal to {@code value} */
    private static boolean mayNotRepresent(DBSPExpression value, DBSPType type) {
        DBSPType valueType = value.getType();
        if (!type.is(DBSPTypeBaseType.class))
            // The parts of the value can be NULL, while the parts of 'type' cannot
            return !type.sameTypeIgnoringNullability(valueType);
        return !comparedAsFloat(valueType, type) && !DBSPCastExpression.holdsAllValues(valueType, type) &&
                !isNumberOfType(value, type);
    }

    /** Converts {@code value} to {@code elementType}, the type of the elements of the container that
     * {@code call} searches; for a MAP these are the keys.  The container is the first argument of the call.
     * The result is NULL if {@code value} is NULL or is not equal to any value of type {@code elementType}. */
    private DBSPExpression convertSearched(
            CalciteObject node, RexCall call, DBSPExpression value, DBSPType elementType) {
        DBSPType resultType = elementType.withMayBeNull(true);
        if (DBSPCastExpression.holdsAllValues(value.getType(), elementType))
            // Only a NULL inside the value can make the conversion fail
            return value.cast(node, resultType, DBSPCastExpression.CastType.SqlSafe);
        RelDataType container = call.operands.get(0).getType();
        boolean map = container.getSqlTypeName() == SqlTypeName.MAP;
        RelDataType element = map ? container.getKeyType() : container.getComponentType();
        RelDataType searched = call.operands.get(1).getType();
        boolean comparable = comparable(node, elementType, value.getType());
        if (!comparable && !SqlTypeUtil.canCastFrom(element, searched, true))
            // e.g., DATE and INTEGER
            throw new CompilationError(element + " is not comparable to " + searched, node);
        this.compiler.reportWarning(argumentPosition(node, value), SEARCHED_VALUE_TYPE,
                "The value has type " + searched + ", but the " +
                        (map ? "keys of the MAP" : "elements of the ARRAY") + " have type " + element +
                        "; a value that " + element + " cannot represent is not found");
        // For types that cannot be compared it is enough that the conversion succeeds
        return value.cast(node, resultType, comparable ?
                DBSPCastExpression.CastType.SqlExact : DBSPCastExpression.CastType.SqlSafe);
    }

    /** Implements {@code call}, which searches a value in a container that may have no element with the
     * type of the value.
     * @param type         Type of the result.
     * @param elementType  Type of the elements of the container.
     * @param absent       Result when no value of type {@code elementType} is equal to {@code value}.
     * @param search       Creates a search for its argument, which has type {@code elementType}. */
    private DBSPExpression searchConverted(
            CalciteObject node, RexCall call, DBSPType type, DBSPExpression value, DBSPType elementType,
            DBSPExpression absent, Function<DBSPExpression, DBSPExpression> search) {
        DBSPExpression converted = this.convertSearched(node, call, value, elementType);
        DBSPExpression isAbsent = converted.is_null();
        if (!elementType.mayBeNull) {
            converted = converted.neverFailsUnwrap(node);
        } else if (value.getType().mayBeNull) {
            // The conversion of NULL is NULL, which can be an element
            isAbsent = new DBSPBinaryExpression(node, isAbsent.getType(), DBSPOpcode.AND, isAbsent, value.is_null().not());
        }
        return new DBSPIfExpression(node, isAbsent,
                absent.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe),
                search.apply(converted).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe));
    }

    /** {@code value}, or NULL if any of the {@code containers} is NULL */
    private static DBSPExpression nullIfAnyNull(DBSPExpression value, DBSPExpression... containers) {
        for (DBSPExpression container : containers) {
            if (container.getType().mayBeNull) {
                value = value.someIfNeeded();
                value = new DBSPIfExpression(value.getNode(), container.is_null(), value.getType().none(), value);
            }
        }
        return value;
    }

    /** A lambda parameter name that no enclosing lambda binds */
    private String freshLambdaParameter() {
        String name = "element";
        for (int i = 0; this.lambdaParameters.get(name) != null; i++)
            name = "element" + i;
        return name;
    }

    /** Increase by {@code shift} the de Bruijn indexes of the references in
     * {@code expression} to parameters of enclosing lambdas */
    private static RexNode shiftLambdaRefs(RexNode expression, int shift) {
        return expression.accept(new RexShuttle() {
            /** Number of parameters of the lambdas in {@code expression} that enclose the current node */
            int nestedParameterCount = 0;

            @Override
            public RexNode visitLambda(RexLambda lambda) {
                int count = lambda.getParameters().size();
                this.nestedParameterCount += count;
                RexNode result = super.visitLambda(lambda);
                this.nestedParameterCount -= count;
                return result;
            }

            @Override
            public RexNode visitLambdaRef(RexLambdaRef ref) {
                if (ref.getIndex() < this.nestedParameterCount)
                    return ref;
                return new RexLambdaRef(ref.getIndex() + shift, ref.getName(), ref.getType());
            }
        });
    }

    /** Rewrite {@code x op SOME (a)} as {@code ARRAY_EXISTS(a, e -> x op e)}, and
     * {@code x op ALL (a)} as {@code NOT ARRAY_EXISTS(a, e -> NOT (x op e))};
     * ARRAY_EXISTS has the three-valued results of SOME */
    private RexNode quantifiedToArrayExists(RexCall call, SqlQuantifyOperator quantified) {
        // Sub-queries are RexSubQuery objects, removed before the expressions are compiled
        Utilities.enforce(!(call instanceof RexSubQuery), () -> "Unexpected sub-query " + call);
        Utilities.enforce(call.operands.size() == 2, () -> "Expected 2 operands in " + call);
        Utilities.enforce(quantified.kind == SqlKind.SOME || quantified.kind == SqlKind.ALL,
                () -> "Unexpected quantifier " + quantified.kind);
        SqlParserPos pos = call.getParserPosition();
        // The new lambda encloses the value, so the value's references to enclosing lambdas shift by 1
        RexNode value = shiftLambdaRefs(call.operands.get(0), 1);
        RexNode array = call.operands.get(1);
        // Calcite makes this call only for a collection; the type compiler rejects MULTISET
        Utilities.enforce(SqlTypeUtil.isCollection(array.getType()),
                () -> "Expected an ARRAY or MULTISET operand in " + call);
        boolean all = quantified.kind == SqlKind.ALL;
        // NOT (x op e) is x op' e, with op' the negated comparison
        SqlKind comparison = all ? quantified.comparisonKind.negateNullSafe() : quantified.comparisonKind;
        RelDataType elementType = Objects.requireNonNull(array.getType().getComponentType());
        RexLambdaRef element = new RexLambdaRef(0, this.freshLambdaParameter(), elementType);
        RexNode compare = this.rexBuilder.makeCall(pos, RexUtil.op(comparison), List.of(value, element));
        RexNode predicate = this.rexBuilder.makeLambdaCall(compare, List.of(element));
        RexNode exists = this.rexBuilder.makeCall(pos, call.getType(),
                CustomFunctions.ArrayExistsFunction.INSTANCE, List.of(array, predicate));
        if (!all)
            return exists;
        return this.rexBuilder.makeCall(pos, SqlStdOperatorTable.NOT, List.of(exists));
    }

    DBSPExpression compileCast(CalciteObject node, DBSPType type, DBSPExpression operand, boolean safe) {
        if (!validateCast(operand.getType(), type, safe)) {
            throw new CompilationError((safe ? "SAFE_CAST" : "CAST") + " cannot be used to convert " +
                    operand.getType().asSqlString() +
                    " to " + type.asSqlString(), node);
        }
        // Every value converts to VARIANT, so SAFE_CAST is the same as CAST
        if (type.is(DBSPTypeVariant.class))
            safe = false;
        Utilities.enforce(!safe || type.mayBeNull,
                () -> "SAFE_CAST with a result type that is not nullable " + type.asSqlString());
        operand = operand.applyCloneIfNeeded();
        if (operand.getType().is(DBSPTypeVariant.class)) {
            // A cast from VARIANT is safe: a value, or a part of a value, that cannot convert gives NULL.
            // A safe cast needs a nullable result type, so for a NOT NULL type the result is unwrapped.
            DBSPExpression cast = operand.cast(
                    node, type.withMayBeNull(true), DBSPCastExpression.CastType.SqlSafe);
            if (type.mayBeNull)
                return cast;
            return cast.unwrap(node, "VARIANT value cannot be converted to " + type.asSqlString());
        }
        return operand.cast(node, type, safe ?
                DBSPCastExpression.CastType.SqlSafe : DBSPCastExpression.CastType.SqlUnsafe);
    }

    /** The index in {@code rowType} of the field that {@code row[field]} selects.
     * {@code field} is a name, in any case, or a position starting from 1. */
    private static int rowFieldIndex(RelDataType rowType, RexLiteral field) {
        if (SqlTypeUtil.isCharacter(field.getType())) {
            String name = Objects.requireNonNull(field.getValueAs(String.class));
            return Objects.requireNonNull(rowType.getField(name, false, false)).getIndex();
        }
        return Objects.requireNonNull(field.getValueAs(Integer.class)) - 1;
    }

    @Override
    public DBSPExpression visitCall(RexCall call) {
        if (call.getOperator() instanceof SqlQuantifyOperator quantified) {
            RexNode exists = this.quantifiedToArrayExists(call, quantified);
            return exists.accept(this);
        }
        CalciteObject node = CalciteObject.create(this.context, call);
        DBSPType type = this.typeCompiler.convertType(node.getPositionRange(), call.getType(), false);
        // If type is NULL we can skip the call altogether...
        if (type.is(DBSPTypeNull.class))
            return new DBSPNullLiteral();
        Utilities.enforce(!type.is(DBSPTypeStruct.class));

        final RexCall finalCall = call;
        Logger.INSTANCE.belowLevel(this, 2)
                .appendSupplier(finalCall::toString)
                .append(" ")
                .appendSupplier(() -> finalCall.getType().toString());
        List<DBSPExpression> ops = Linq.map(call.operands, e -> e.accept(this));
        if (call.op == NonBmpLiterals.Wrapper.INSTANCE) {
            DBSPStringLiteral literal = ops.get(0).to(DBSPStringLiteral.class);
            return new DBSPStringLiteral(node, type, literal.value);
        }
        String operationName = call.op.kind.sql;
        switch (call.op.kind) {
            case CHECKED_TIMES:
            case TIMES:
                return makeBinaryExpression(node, type, DBSPOpcode.MUL, ops);
            case CHECKED_DIVIDE:
            case DIVIDE:
                return makeBinaryExpression(node, type, DBSPOpcode.DIV, ops);
            case MOD:
                return makeBinaryExpression(node, type, DBSPOpcode.MOD, ops);
            case CHECKED_PLUS:
            case PLUS:
                return makeBinaryExpressions(node, type, DBSPOpcode.ADD, ops);
            case CHECKED_MINUS:
            case MINUS:
                return makeBinaryExpression(node, type, DBSPOpcode.SUB, ops);
            case LESS_THAN:
                return makeBinaryExpression(node, type, DBSPOpcode.LT, ops);
            case GREATER_THAN:
                return makeBinaryExpression(node, type, DBSPOpcode.GT, ops);
            case LESS_THAN_OR_EQUAL:
                return makeBinaryExpression(node, type, DBSPOpcode.LTE, ops);
            case GREATER_THAN_OR_EQUAL:
                return makeBinaryExpression(node, type, DBSPOpcode.GTE, ops);
            case EQUALS:
                return makeBinaryExpression(node, type, DBSPOpcode.EQ, ops);
            case IS_DISTINCT_FROM:
                return makeBinaryExpression(node, type, DBSPOpcode.IS_DISTINCT, ops);
            case IS_NOT_DISTINCT_FROM:
                return makeBinaryExpression(node, type, DBSPOpcode.IS_DISTINCT, ops).not();
            case NOT_EQUALS:
                return makeBinaryExpression(node, type, DBSPOpcode.NEQ, ops);
            case OR:
                return makeBinaryExpressions(node, type, DBSPOpcode.OR, ops);
            case AND:
                return makeBinaryExpressions(node, type, DBSPOpcode.AND, ops);
            case NOT:
                return makeUnaryExpression(node, type, DBSPOpcode.NOT, ops);
            case IS_FALSE:
                return makeUnaryExpression(node, type, DBSPOpcode.IS_FALSE, ops);
            case IS_NOT_TRUE:
                return makeUnaryExpression(node, type, DBSPOpcode.IS_NOT_TRUE, ops);
            case IS_TRUE:
                return makeUnaryExpression(node, type, DBSPOpcode.IS_TRUE, ops);
            case IS_NOT_FALSE:
                return makeUnaryExpression(node, type, DBSPOpcode.IS_NOT_FALSE, ops);
            case PLUS_PREFIX:
                return makeUnaryExpression(node, type, DBSPOpcode.UNARY_PLUS, ops);
            case CHECKED_MINUS_PREFIX:
            case MINUS_PREFIX:
                Utilities.enforce(ops.size() == 1);
                DBSPType op0type = ops.get(0).getType();
                if (op0type.is(DBSPTypeInteger.class) && !op0type.to(DBSPTypeInteger.class).signed) {
                    throw new CompilationError("Unary minus cannot be applied to unsigned values", node);
                }
                return makeUnaryExpression(node, type, DBSPOpcode.NEG, ops);
            case BIT_AND:
                return makeBinaryExpressions(node, type, DBSPOpcode.BW_AND, ops);
            case BIT_OR:
                return makeBinaryExpressions(node, type, DBSPOpcode.BW_OR, ops);
            case BIT_XOR:
                return makeBinaryExpressions(node, type, DBSPOpcode.XOR, ops);
            case CAST:
                return this.compileCast(node, type, ops.get(0), false);
            case IS_NULL:
            case IS_NOT_NULL: {
                if (!type.sameType(new DBSPTypeBool(CalciteObject.EMPTY, false)))
                    throw new InternalCompilerError("Expected expression to produce a boolean result", node);
                DBSPExpression arg = ops.get(0);
                DBSPType argType = arg.getType();
                if (argType.mayBeNull) {
                    if (call.op.kind == SqlKind.IS_NULL)
                        return ops.get(0).is_null();
                    else
                        return new DBSPUnaryExpression(node, type, DBSPOpcode.NOT, ops.get(0).is_null());
                } else {
                    // Constant-fold
                    if (call.op.kind == SqlKind.IS_NULL)
                        return new DBSPBoolLiteral(false);
                    else
                        return new DBSPBoolLiteral(true);
                }
            }
            case CASE: {
                /*
                A switched case (CASE x WHEN x1 THEN v1 ... ELSE e END)
                has an even number of arguments and odd-numbered arguments are predicates.
                A condition case (CASE WHEN p1 THEN v1 ... ELSE e END) has an odd number of
                arguments and even-numbered arguments are predicates, except for the last argument.
                */
                DBSPExpression result = ops.get(ops.size() - 1);
                if (ops.size() % 2 == 0) {
                    DBSPExpression value = ops.get(0);
                    if (!result.getType().sameType(type))
                        result = result.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    for (int i = 1; i < ops.size() - 1; i += 2) {
                        DBSPExpression alt = ops.get(i + 1);
                        if (!alt.getType().sameType(type))
                            alt = alt.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                        DBSPExpression comp = makeBinaryExpression(
                                node, new DBSPTypeBool(CalciteObject.EMPTY, false), DBSPOpcode.EQ,
                                value, ops.get(i));
                        comp = comp.wrapBoolIfNeeded();
                        result = new DBSPIfExpression(node, comp, alt, result);
                    }
                } else {
                    // Build this backwards
                    if (!result.getType().sameType(type))
                        result = result.applyCloneIfNeeded().cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    for (int i = 0; i < ops.size() - 1; i += 2) {
                        int index = ops.size() - i - 2;
                        DBSPExpression alt = ops.get(index);
                        if (!alt.getType().sameType(type))
                            alt = alt.applyCloneIfNeeded().cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                        DBSPExpression condition = ops.get(index - 1).wrapBoolIfNeeded();
                        result = new DBSPIfExpression(node, condition, alt, result);
                    }
                }
                return result;
            }
            case CHAR_LENGTH: {
                validateArgCount(node, operationName, ops.size(), 1);
                this.ensureString(ops, 0);
                return compileFunction(call, node, type, ops, 1);
            }
            case ST_POINT: {
                // Sometimes the Calcite type for ST_POINT is nullable
                // even if all arguments are not nullable.  So we can't
                // just use compilePolymorphicFunction.
                if (ops.size() != 2)
                    throw operandCountError(node, operationName, ops.size());
                for (int i = 0; i < 2; i++)
                    this.ensureDouble(node, ops, i);
                DBSPExpression left = ops.get(0);
                DBSPExpression right = ops.get(1);
                String functionName = "make_geopoint" +
                        left.getType().nullableUnderlineSuffix() +
                        right.getType().nullableUnderlineSuffix();
                boolean resultIsNull = left.getType().mayBeNull || right.getType().mayBeNull;
                DBSPExpression expr = this.strictnessCheck(ops, type.withMayBeNull(resultIsNull));
                if (expr != null)
                    return expr;
                return new DBSPApplyExpression(node, functionName, type.withMayBeNull(resultIsNull), left, right)
                        .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
            }
            case OTHER_FUNCTION: {
                String opName = call.op.getName().toLowerCase();
                switch (opName) {
                    case "safe_cast":
                        return this.compileCast(node, type, ops.get(0), true);
                    case AssertPositiveIntervalFunction.NAME:
                        return assertPositiveInterval(node, ops.get(0));
                    case "xxhash": {
                        String opName1 = getCallName(call);
                        validateArgCount(node, opName1, ops.size(), 2);
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        DBSPExpression arg1 = ops.get(1);
                        ops.set(1, arg1.cast(arg1.getNode(),
                                DBSPTypeInteger.getType(CalciteObject.EMPTY, INT64, arg1.getType().mayBeNull),
                                DBSPCastExpression.CastType.SqlUnsafe));
                        return compilePolymorphicFunction(true, call, node, type, ops, 2);
                    }
                    case "finite_or_null": {
                        return compilePolymorphicFunction(false, call, node, type, ops, 1);
                    }
                    case "div_null": {
                        DBSPOpcode code = ops.get(0).getType().is(IsIntervalType.class) ?
                                DBSPOpcode.DIV_INTERVAL_NULL : DBSPOpcode.DIV_NULL;
                        return makeBinaryExpression(node, type, code, ops);
                    }
                    case "trunc":
                    case "truncate":
                    case "round": {
                        DBSPExpression right;

                        if (call.operands.isEmpty())
                            throw operandCountError(node, operationName, call.operandCount());
                        DBSPExpression left = ops.get(0);
                        if (call.operandCount() == 1)
                            right = new DBSPI32Literal(0);
                        else
                            right = ops.get(1);

                        DBSPType leftType = left.getType();
                        DBSPType rightType = right.getType();

                        if (rightType.is(DBSPTypeNull.class) ||
                                (right.is(DBSPLiteral.class) && right.to(DBSPLiteral.class).isNull())) {
                            return this.warnAlwaysNull(node, type);
                        }

                        if (!rightType.is(DBSPTypeInteger.class))
                            throw new UnimplementedException(Utilities.singleQuote(opName) +
                                    " with 2 arguments expects a constant integer second argument", node);

                        DBSPType roundedType = type;
                        if (leftType.is(DBSPTypeInteger.class)) {
                            IsNumericLiteral digits = right.as(IsNumericLiteral.class);
                            if (digits != null &&
                                    (digits.gt0() || rightType.to(IHasZero.class).isZero(right.to(DBSPLiteral.class)))) {
                                this.compiler.reportWarning(node.getPositionRange(),
                                        "Useless operation",
                                        Utilities.singleQuote(opName) + " applied to integer value does nothing");
                                return left;
                            }
                            // A negative number of digits changes an integer; compute the result as a DECIMAL
                            roundedType = new DBSPTypeDecimal(node, DBSPTypeDecimal.MAX_PRECISION, 0, type.mayBeNull);
                        }

                        // convert to int32
                        DBSPTypeInteger rightInt = rightType.to(DBSPTypeInteger.class);
                        if (rightInt.getWidth() != 32) {
                            right = right.cast(node,
                                    DBSPTypeInteger.getType(right.getNode(), INT32, rightType.mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                        }

                        if (roundedType.is(DBSPTypeDecimal.class)) {
                            if (opName.equals("round") && call.operandCount() == 1)
                                return compilePolymorphicFunction(true, call, node, type, ops, 1);
                            // The result of ROUND can have more digits than the argument
                            left = left.cast(node, roundedType.withMayBeNull(leftType.mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                        }
                        return compilePolymorphicFunction(true, call, node, roundedType, Linq.list(left, right), 2)
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "abs": {
                        String opName1 = getCallName(call);
                        validateArgCount(node, opName1, ops.size(), 1);
                        StringBuilder functionName = new StringBuilder(opName1);
                        DBSPExpression[] operands = ops.toArray(new DBSPExpression[0]);
                        boolean resultNullable = false;
                        for (DBSPExpression op: ops) {
                            DBSPType type1 = op.getType();
                            if (type1.is(IsIntervalType.class)) {
                                var base = type1.to(DBSPTypeBaseType.class);
                                functionName.append("_").append(base.shortName())
                                        .append(base.nullableSuffix());
                            } else {
                                functionName.append("_").append(type1.baseTypeWithSuffix());
                            }
                            if (type1.mayBeNull)
                                resultNullable = true;
                        }
                        DBSPType intermediateResultType = type;
                        if (type.mayBeNull && !resultNullable) {
                            intermediateResultType = type.withMayBeNull(false);
                        }
                        DBSPExpression result = new DBSPApplyExpression(node, functionName.toString(), intermediateResultType, operands);
                        if (type.sameType(intermediateResultType))
                            return result;
                        return result.castToNullable();
                    }
                    case "sign", "md5": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        return compilePolymorphicFunction(true, call, node, type,
                                ops, 1);
                    }
                    case "st_distance": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        return compilePolymorphicFunction(true, call, node, type,
                                ops, 2);
                    }
                    case "log10":
                    case "ln": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        // Cast to Double
                        this.ensureDouble(node, ops, 0);
                        // See: https://github.com/feldera/feldera/issues/1363
                        if (!ops.get(0).type.mayBeNull) {
                            type = type.withMayBeNull(false);
                        }
                        return compilePolymorphicFunction(true, call, node, type, ops, 1);
                    }
                    case "log": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        // Turn the arguments into Double
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureDouble(node, ops, i);
                        return compilePolymorphicFunction(true, call, node, type, ops, 1, 2);
                    }
                    case "sqrt": {
                        validateArgCount(node, operationName, ops.size(), 1);
                        this.ensureDouble(node, ops, 0);
                        return compilePolymorphicFunction(
                                true, "sqrt", node, type, ops, 1);
                    }
                    case "power": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        // convert integer to double
                        DBSPExpression firstArg = ops.get(0);
                        if (firstArg.type.is(DBSPTypeInteger.class))
                            this.ensureDouble(node, ops, 0);
                        if (ops.get(1).type.is(DBSPTypeInteger.class))
                            this.ensureInteger(node, ops, 1);
                        // Cast real or decimal to double
                        for (int i = 0; i < ops.size(); i++) {
                            if (ops.get(i).type.code == REAL || ops.get(i).type.code == DECIMAL) {
                                this.ensureDouble(node, ops, i);
                            }
                        }

                        return compilePolymorphicFunction(true, call, node, type, ops, 2);
                    }
                    case "pi": {
                        return compileFunction(call, node, type, ops, 0);
                    }
                    case "sin":
                    case "sinh":
                    case "cos":
                    case "cosh":
                    case "tan":
                    case "tanh":
                    case "atanh":
                    case "cot":
                    case "coth":
                    case "asin":
                    case "asinh":
                    case "acos":
                    case "acosh":
                    case "atan":
                    case "radians":
                    case "degrees":
                    case "cbrt":
                    case "sec":
                    case "sech":
                    case "csc":
                    case "csch":
                    case "exp": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        this.ensureDouble(node, ops, 0);
                        return compilePolymorphicFunction(true, call, node, type, ops, 1);
                    }
                    case "is_inf":
                    case "is_nan": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        // Turn the argument into Double
                        if (!ops.get(0).type.is(DBSPTypeReal.class)) {
                            this.ensureDouble(node, ops, 0);
                        }
                        return compilePolymorphicFunction(true, call, node, type, ops, 1);
                    }
                    case "atan2": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureDouble(node, ops, i);
                        return compilePolymorphicFunction(true, call, node, type, ops, 2);
                    }
                    case "haversine_km": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureDouble(node, ops, i);
                        return compilePolymorphicFunction(true, call, node, type, ops, 4);
                    }
                    case "split": {
                        // Calcite should be doing this, but it doesn't.
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureString(ops, i);
                        if (ops.size() == 2)
                            return compileFunction("split_by", node, type, ops, 2);
                        return compileFunction(call, node, type, ops, 1, 2);
                    }
                    case "split_part": {
                        this.ensureString(ops, 0);
                        this.ensureString(ops, 1);
                        this.ensureInteger(node, ops, 2);
                        return compileFunction(call, node, type, ops, 3);
                    }
                    case "lpad":
                    case "rpad": {
                        validateArgCount(node, opName, ops.size(), 2, 3);
                        if (ops.size() == 2)
                            // The default fill is a space
                            ops.add(new DBSPStringLiteral(" "));
                        this.ensureString(ops, 0);
                        this.ensureInteger(node, ops, 1);
                        this.ensureString(ops, 2);
                        return compileFunction(call, node, type, ops, 3);
                    }
                    case "overlay": {
                        validateArgCount(node, opName, ops.size(), 3, 4);
                        String module_prefix = "";
                        if (ops.get(0).type.is(DBSPTypeBinary.class)) {
                            module_prefix = "binary_";
                        }
                        if (ops.get(0).getType().code != ops.get(1).getType().code) {
                            throw new CompilationError(
                                    "First and second arguments to 'OVERLAY' must have the same type; the types are\n" +
                                    ops.get(0).getType().asSqlString() + " and " + ops.get(1).getType().asSqlString(),
                                    node);
                        }
                        this.ensureInteger(node, ops, 2);
                        if (ops.size() == 4)
                            this.ensureInteger(node, ops, 3);
                        return compileFunction(module_prefix + getCallName(call), node, type, ops, 3, 4);
                    }
                    case "chr": {
                        validateArgCount(node, opName, ops.size(), 1);
                        this.ensureInteger(node, ops, 0);
                        return compileStrictFunction(call, node, type, ops, 1);
                    }
                    case "ascii":
                    case "lower":
                    case "upper":
                    case "initcap":
                    case "initcap_spaces": {
                        validateArgCount(node, opName, ops.size(), 1);
                        this.ensureString(ops, 0);
                        return compileStrictFunction(call, node, type, ops, 1);
                    }
                    case "bin2utf8":
                        // Returns NULL for a non-NULL argument that is not valid UTF-8
                        return compileStrictFunction(false, call, node, type, ops, 1);
                    case "to_hex":
                    case "octet_length": {
                        return compileStrictFunction(call, node, type, ops, 1);
                    }
                    case "cardinality": {
                        validateArgCount(node, opName, ops.size(), 1);
                        String name = opName;
                        nullLiteralToNullArray(ops, 0);
                        DBSPExpression op0 = ops.get(0);
                        DBSPType arg0Type = op0.getType();
                        if (arg0Type.is(DBSPTypeArray.class))
                            name += "Vec";
                        else if (arg0Type.is(DBSPTypeMap.class))
                            name += "Map";
                        else
                            throw new UnimplementedException("Support for operation/function " +
                                    Utilities.singleQuote(opName) + " on type " +
                                    arg0Type.asSqlString() + " not yet implemented", node);
                        if (arg0Type.mayBeNull)
                            name += "N";
                        return new DBSPApplyExpression(node, name, type, op0);
                    }
                    case "repeat": {
                        validateArgCount(node, opName, ops.size(), 2);
                        if (ops.get(0).getType().code == BYTES) {
                            throw new UnimplementedException("'REPEAT' with a VAR/BINARY argument not yet supported", node);
                        }
                        this.ensureInteger(node, ops, 1);
                        return compileFunction(call, node, type, ops, 2);
                    }
                    case "right":
                    case "left": {
                        this.ensureInteger(node, ops, 1);
                        return compilePolymorphicFunction(true, call, node, type, ops, 2);
                    }
                    case "format_date":
                    case "format_time": {
                        this.checkFormatArg(node, ops, 0);
                        return compileFunction(call, node, type, ops, 2);
                    }
                    case "format_timestamp": {
                        this.checkFormatArg(node, ops, 0);
                        String function = ops.get(1).getType().is(DBSPTypeTimestampTz.class) ?
                                "format_timestamp_tz" : "format_timestamp";
                        return compileFunction(function, node, type, ops, 2);
                    }
                    case "bround": {
                        validateArgCount(node, opName, ops.size(), 2);
                        this.ensureInteger(node, ops, 1);
                        DBSPExpression op0 = ops.get(0);
                        // The result can have more digits than the argument
                        ops.set(0, op0.cast(node, type.withMayBeNull(op0.getType().mayBeNull),
                                DBSPCastExpression.CastType.SqlUnsafe));
                        return compilePolymorphicFunction(false, call, node, type, ops, 2);
                    }
                    case "replace": {
                        validateArgCount(node, opName, ops.size(), 3);
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureString(ops, i);
                        return compileStrictFunction(call, node, type, ops, 3);
                    }
                    case "division":
                        return makeBinaryExpression(node, type, DBSPOpcode.DIV, ops);
                    case "element": {
                        DBSPExpression arg = ops.get(0);
                        DBSPTypeArray arrayType = arg.getType().to(DBSPTypeArray.class);
                        String method = "element";
                        method += arrayType.nullableUnderlineSuffix();
                        method += arrayType.getElementType().nullableUnderlineSuffix();
                        return new DBSPApplyExpression(node, method, type, arg);
                    }
                    case "substring": {
                        validateArgCount(node, opName, ops.size(), 2, 3);
                        this.ensureInteger(node, ops, 1);
                        if (ops.size() == 3)
                            this.ensureInteger(node, ops, 2);
                        String module_prefix = "";
                        if (ops.get(0).type.is(DBSPTypeBinary.class)) {
                            module_prefix = "binary_";
                        } else {
                            this.ensureString(ops, 0);
                        }
                        return compileFunction(module_prefix + opName, node, type, ops, 2, 3);
                    }
                    case "array":
                        return this.arrayConstructor(node, type, ops);
                    case "concat": {
                        // This is the concat() function, and not the "||" operator.
                        // Currently, we only support it for VARCHAR arguments.
                        // See https://issues.apache.org/jira/browse/CALCITE-7063
                        for (DBSPExpression e: ops) {
                            if (e.getType().code != STRING) {
                                throw new UnimplementedException(
                                        "Support for CONCAT() with arguments of type " + e.getType().asSqlString(), node);
                            }
                        }
                        if (ops.size() == 1)
                            return ops.get(0).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                        return makeBinaryExpressions(node, type, DBSPOpcode.CONCAT, ops);
                    }
                    case "concat_ws": {
                        this.ensureString(ops, 0);
                        DBSPExpression sep = ops.get(0);
                        if (ops.size() == 1)
                            return sep.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                        // Same as ARRAY_TO_STRING(ARRAY[string1, ..., stringN], sep)
                        List<DBSPExpression> strings = Linq.list(ops.subList(1, ops.size()));
                        DBSPType stringType = DBSPTypeString.varchar(
                                Linq.any(strings, s -> s.getType().mayBeNull));
                        strings = Linq.map(strings,
                                s -> s.cast(node, stringType, DBSPCastExpression.CastType.SqlUnsafe));
                        DBSPExpression array = new DBSPArrayExpression(
                                node, new DBSPTypeArray(stringType, false), strings);
                        DBSPExpression result = compileFunction(
                                "array_to_string", node, type, Linq.list(array, sep), 2, 3);
                        return result.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "variantnull":
                        return compileFunction("variantnull_fv", node, type, ops, 0);
                    case "now":
                    case "connector_metadata":
                        return compileFunction(call, node, type, ops, 0);
                    case "gunzip": {
                        DBSPExpression arg = ops.get(0);
                        ops.set(0, arg.cast(node, new DBSPTypeBinary(arg.getNode(), false, arg.type.mayBeNull),
                                DBSPCastExpression.CastType.SqlUnsafe));
                        return compileStrictFunction(call, node, type, ops, 1);
                    }
                    case "typeof":
                        return compileFunction("typeof_fv", node, type, ops, 1);
                    case "to_int":
                        return compileFunction(call, node, type, ops, 1);
                    case "parse_json":
                    case "try_parse_json": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        return compilePolymorphicFunction(false, opName + "_fv", node, type, ops, 1);
                    }
                    case "to_json":
                    case "json_each_bigint":
                    case "json_each_string":
                    case "json_each_boolean":
                    case "json_each_date":
                    case "json_each_time":
                    case "json_each_timestamp":
                    case "json_keys":
                    case "json_object_keys": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        // The variant argument's V/FV suffix selects the
                        // implementation.
                        return compilePolymorphicFunction(false, call, node, type, ops, 1);
                    }
                    case "variant_merge": {
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        return compilePolymorphicFunction(false, call, node, type, ops, 2);
                    }
                    case "sequence": {
                        for (int i = 0; i < ops.size(); i++)
                            this.ensureInteger(node, ops, i);
                        return compileFunction(call, node, type, ops, 2);
                    }
                    case "blackbox": {
                        Utilities.enforce(ops.size() == 1,
                                () -> "expected one argument for blackbox function");
                        return new DBSPApplyExpression(node, "blackbox", ops.get(0).type, ops.toArray(new DBSPExpression[0]));
                    }
                    case "regexp_replace": {
                        validateArgCount(node, operationName, ops.size(), 2, 3);
                        for (int i = 0; i < ops.size(); i++) {
                            if (i != 1)
                                this.ensureString(ops, i);
                        }
                        ops.set(1, this.makeRegex(node, ops.get(1)));
                        return compileStrictFunction(call, node, type, ops, 2, 3);
                    }
                    case "parse_date":
                    case "parse_time":
                    case "parse_timestamp": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        this.checkFormatArg(node, ops, 0);
                        ensureString(ops, 0);
                        ensureString(ops, 1);
                        // Returns NULL for a non-NULL string that does not match the format
                        return compileStrictFunction(false, call, node, type, ops, 2);
                    }
                    case "timestamp_trunc":
                    case "time_trunc":
                        if (ops.get(0).getType().is(DBSPTypeNull.class))
                            return type.none();
                        // Like DATE_TRUNC
                        return compileKeywordFunction(call, node, null, type, ops, 1, 2);
                    case "array_insert": {
                        validateArgCount(node, operationName, ops.size(), 3);
                        Utilities.enforce(type.is(DBSPTypeArray.class));
                        // Element type must be always nullable in result
                        Utilities.enforce(type.to(DBSPTypeArray.class).getElementType().mayBeNull);
                        this.ensureInteger(node, ops, 1);
                        DBSPExpression inserted = ops.get(2);
                        inserted = inserted.cast(node, type.to(DBSPTypeArray.class).getElementType(),
                                DBSPCastExpression.CastType.SqlUnsafe);
                        String method = getArrayCallNameWithElemNullability(call, ops.get(0), ops.get(1), inserted);
                        return new DBSPApplyExpression(node, method, type, ops.get(0), ops.get(1), inserted)
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "arrays_overlap": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        this.checkFloatingPointEquality(node, call,
                                call.operands.get(0).getType().getComponentType());
                        DBSPExpression arg0 = ops.get(0);
                        DBSPExpression arg1 = ops.get(1);
                        if (arg0.getType().is(DBSPTypeNull.class) || arg1.getType().is(DBSPTypeNull.class))
                            return type.none();

                        DBSPTypeArray arg0Vec = arg0.getType().to(DBSPTypeArray.class);
                        DBSPType arg0ElemType = arg0Vec.getElementType();

                        DBSPTypeArray arg1Vec = arg1.getType().to(DBSPTypeArray.class);
                        DBSPType arg1ElemType = arg1Vec.getElementType();

                        if (!arg0ElemType.sameType(arg1ElemType)) {
                            // The validator accepts only elements that differ in nullability, length, or precision
                            DBSPType commonType = TypeCompiler.reduceType(node, arg0ElemType, arg1ElemType,
                                    "Cannot find common type of the arrays: ", true).withMayBeNull(true);
                            arg0 = this.ensureArrayElementsOfType(node, arg0, commonType);
                            arg1 = this.ensureArrayElementsOfType(node, arg1, commonType);
                            ops.set(0, arg0);
                            ops.set(1, arg1);
                        }

                        String method = "arrays_overlap" +
                                ops.get(0).getType().nullableUnderlineSuffix() +
                                ops.get(1).getType().nullableUnderlineSuffix();
                        return new DBSPApplyExpression(node, method, type, ops.get(0), ops.get(1));
                    }
                    case "array_remove": {
                        validateArgCount(node, operationName, call.operandCount(), 2);
                        this.checkFloatingPointEquality(node, call,
                                call.operands.get(0).getType().getComponentType());
                        DBSPExpression arg0 = ops.get(0);
                        DBSPExpression arg1 = ops.get(1);
                        DBSPTypeArray vec = arg0.getType().to(DBSPTypeArray.class);
                        DBSPType elemType = vec.getElementType();

                        // If array is null for certain, return null
                        if (arg0.type.is(DBSPTypeNull.class)) {
                            return this.warnAlwaysNull(node, type);
                        }

                        DBSPType resultType = type;
                        Function<DBSPExpression, DBSPExpression> remove = element -> {
                            String method = getCallName(call) +
                                    arg0.type.nullableUnderlineSuffix() +
                                    elemType.nullableUnderlineSuffix() +
                                    element.type.nullableUnderlineSuffix();
                            return new DBSPApplyExpression(node, method, resultType, arg0, element);
                        };
                        if (mayNotRepresent(arg1, elemType))
                            return this.searchConverted(node, call, type, arg1, elemType, arg0, remove);
                        return remove.apply(arg1.cast(node, elemType.withMayBeNull(arg1.type.mayBeNull),
                                DBSPCastExpression.CastType.SqlUnsafe));
                    }
                    case "array_exists": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        if (ops.get(0).type.is(DBSPTypeNull.class)) {
                            return this.warnAlwaysNull(node, type);
                        }
                        DBSPClosureExpression closure = ops.get(1).to(DBSPClosureExpression.class);
                        String method = opName + // array_exists
                                ops.get(0).getType().nullableUnderlineSuffix() +
                                closure.getResultType().nullableUnderlineSuffix();
                        boolean nullable = ops.get(0).getType().mayBeNull || closure.getResultType().mayBeNull;
                        return new DBSPApplyExpression(
                                node, method, type.withMayBeNull(nullable), ops.get(0), ops.get(1))
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "transform": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        if (ops.get(0).type.is(DBSPTypeNull.class)) {
                            return this.warnAlwaysNull(node, type);
                        }
                        String method = opName + ops.get(0).getType().nullableUnderlineSuffix();
                        boolean nullable = ops.get(0).getType().mayBeNull;
                        return new DBSPApplyExpression(
                                node, method, type.withMayBeNull(nullable), ops.get(0), ops.get(1))
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "array_filter": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        if (ops.get(0).type.is(DBSPTypeNull.class)) {
                            return this.warnAlwaysNull(node, type);
                        }
                        DBSPClosureExpression predicate = ops.get(1).to(DBSPClosureExpression.class);
                        String method = opName + // array_filter
                                ops.get(0).getType().nullableUnderlineSuffix() +
                                predicate.getResultType().nullableUnderlineSuffix();
                        boolean nullable = ops.get(0).getType().mayBeNull;
                        return new DBSPApplyExpression(
                                node, method, type.withMayBeNull(nullable), ops.get(0), ops.get(1))
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "array_slice": {
                        validateArgCount(node, operationName, ops.size(), 3);
                        this.ensureInteger(node, ops, 1);
                        this.ensureInteger(node, ops, 2);
                        String method = getArrayOrMapCallName(call, ops.get(0), ops.get(1), ops.get(2));
                        return new DBSPApplyExpression(
                                node, method, type, ops.get(0), ops.get(1), ops.get(2))
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "array_flatten": {
                        validateArgCount(node, operationName, ops.size(), 1);
                        DBSPExpression array = ops.get(0);
                        if (array.type.is(DBSPTypeNull.class)) {
                            return this.warnAlwaysNull(node, type);
                        }
                        DBSPType innerType = array.getType().to(DBSPTypeArray.class).getElementType();
                        String method = opName + // array_flatten
                                array.getType().nullableUnderlineSuffix() +
                                innerType.nullableUnderlineSuffix();
                        // A NULL inner array makes the result NULL
                        boolean nullable = array.getType().mayBeNull || innerType.mayBeNull;
                        return new DBSPApplyExpression(
                                node, method, type.withMayBeNull(nullable), array)
                                .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    }
                    case "variant_filter":
                    case "variant_deep_filter": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        // The result is nullable regardless of the
                        // argument: a dropped non-map variant produces NULL
                        String method = opName + "_fv" + ops.get(0).getType().nullableUnderlineSuffix();
                        return new DBSPApplyExpression(node, method, type, ops.get(0), ops.get(1));
                    }
                    case "variant_map":
                    case "variant_deep_map": {
                        validateArgCount(node, operationName, ops.size(), 2);
                        // The lambda may produce a value of any type;
                        // convert its result to a VARIANT
                        DBSPClosureExpression mapper = ops.get(1).to(DBSPClosureExpression.class);
                        DBSPType variant = DBSPTypeVariant.INSTANCE_NULLABLE;
                        DBSPExpression converted = mapper;
                        if (!mapper.getResultType().sameType(variant))
                            converted = mapper.body
                                    .cast(node, variant, DBSPCastExpression.CastType.SqlUnsafe)
                                    .closure(mapper.parameters);
                        String method = opName + "_fv" + ops.get(0).getType().nullableUnderlineSuffix();
                        return new DBSPApplyExpression(node, method, type, ops.get(0), converted);
                    }
                    case "convert_timezone": {
                        validateArgCount(node, operationName, ops.size(), 3);
                        ops.set(0, this.makeTimezone(node, ops.get(0)));
                        ops.set(1, this.makeTimezone(node, ops.get(1)));
                        DBSPExpression timestamp = ops.get(2);
                        if (timestamp.getType().is(DBSPTypeTimestampTz.class))
                            ops.set(2, timestamp.cast(node,
                                    DBSPTypeTimestamp.create(timestamp.getType().mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe));
                        // Returns NULL for a non-NULL timestamp that is out of range
                        return compileStrictFunction(false, call, node, type, ops, 3);
                    }
                    case "make_date": {
                        validateArgCount(node, operationName, ops.size(), 3);
                        this.ensureInteger(node, ops, 0);
                        this.ensureInteger(node, ops, 1);
                        this.ensureInteger(node, ops, 2);
                        // Returns NULL for out-of-range non-NULL arguments
                        return compileFunction(false, call, node, type, ops, 3);
                    }
                    case "make_time": {
                        validateArgCount(node, operationName, ops.size(), 3);
                        DBSPExpression expr = this.strictnessCheck(ops, type);
                        if (expr != null)
                            return expr;
                        this.ensureInteger(node, ops, 0);
                        this.ensureInteger(node, ops, 1);
                        DBSPType secType = ops.get(2).getType();
                        if (secType.is(DBSPTypeFP.class)) {
                            this.ensureDouble(node, ops, 2);
                        } else if (secType.is(DBSPTypeInteger.class)) {
                            this.ensureInteger(node, ops, 2);
                        } else if (!secType.is(DBSPTypeDecimal.class)) {
                            this.compiler.reportError(node.getPositionRange(),
                                    "Illegal type",
                                    "Illegal type for 'seconds' argument to MAKE_TIME: " + secType.asSqlString());
                        }
                        return compilePolymorphicFunction(false, "make_time_hms", node, type, ops, 3);
                    }
                    case "make_timestamp": {
                        validateArgCount(node, operationName, ops.size(), 6);
                        this.ensureInteger(node, ops, 0);
                        this.ensureInteger(node, ops, 1);
                        this.ensureInteger(node, ops, 2);
                        this.ensureInteger(node, ops, 3);
                        this.ensureInteger(node, ops, 4);
                        DBSPType secType = ops.get(5).getType();
                        if (secType.is(DBSPTypeNull.class)) {
                            return type.none();
                        } else if (secType.is(DBSPTypeFP.class)) {
                            this.ensureDouble(node, ops, 5);
                        } else if (secType.is(DBSPTypeInteger.class)) {
                            this.ensureInteger(node, ops, 5);
                        } else if (!secType.is(DBSPTypeDecimal.class)) {
                            this.compiler.reportError(node.getPositionRange(),
                                    "Illegal type",
                                    "Illegal type for 'seconds' argument to MAKE_TIMESTAMP: " + secType.asSqlString());
                        }
                        // These three all return NULL for out-of-range non-NULL arguments
                        var date = compileFunction(false, "make_date", node,
                                DBSPTypeDate.NULLABLE_INSTANCE, Linq.list(ops.get(0), ops.get(1), ops.get(2)), 3);
                        var time = compilePolymorphicFunction(false, "make_time_hms", node,
                                DBSPTypeTime.NULLABLE_INSTANCE, Linq.list(ops.get(3), ops.get(4), ops.get(5)), 3);
                        return compileFunction(false, "make_timestamp", node, type, Linq.list(date, time), 2);
                    }
                }
                return this.compileUdfOrConstructor(node, call, type, ops);
            }
            case OTHER: {
                String opName = call.op.getName().toLowerCase();
                return switch (opName) {
                    case "||" -> makeBinaryExpression(node, type, DBSPOpcode.CONCAT, ops);
                    case "epoch", "millennium", "century", "decade", "year", "quarter", "month", "day",
                         "hour", "minute", "second", "millisecond", "microsecond", "nanosecond", "isodow", "doy" ->
                            this.handleExtract(call, type, opName, ops);
                    case "dayofweek" -> this.handleExtract(call, type, "dow", ops);
                    case "dayofmonth" -> this.handleExtract(call, type, "day", ops);
                    default -> throw new UnimplementedException("Support for operation/function " +
                            Utilities.singleQuote(opName) + " not yet implemented", node);
                };
            }
            case EXTRACT: {
                // This is also hit for "date_part", which is an alias for "extract".
                return this.handleExtract(call, type, ops);
            }
            case DATE_TRUNC: {
                return compileKeywordFunction(call, node, "date_trunc", type, ops, 1, 2);
            }
            case RLIKE: {
                validateArgCount(node, operationName, ops.size(), 2);
                // Calcite does not enforce the type of the arguments, why?
                this.ensureString(ops, 0);
                ops.set(1, this.makeRegex(node, ops.get(1)));
                return compileFunction(call, node, type, ops, 2);
            }
            case POSITION:
            case STARTS_WITH:
            case ENDS_WITH: {
                // Also called for STARTSWITH and ENDSWITH
                validateArgCount(node, operationName, ops.size(), 2);
                String module_prefix = "";
                if (Linq.any(ops, op -> op.type.is(DBSPTypeBinary.class))) {
                    module_prefix = "binary_";
                } else {
                    this.ensureString(ops, 0);
                    this.ensureString(ops, 1);
                }
                return compileStrictFunction(true, module_prefix + getCallName(call), node, type, ops, 2);
            }
            case ARRAY_JOIN:
            case ARRAY_TO_STRING: {
                validateArgCount(node, operationName, ops.size(), 2, 3);
                DBSPExpression op0 = ops.get(0);
                DBSPType arg0Type = op0.getType();
                if (!arg0Type.is(DBSPTypeArray.class))
                    throw new UnsupportedException("First argument must be an array" +
                            Utilities.singleQuote(operationName), node);
                DBSPTypeArray vecType = arg0Type.to(DBSPTypeArray.class);
                if (!vecType.getElementType().is(DBSPTypeString.class)) {
                    op0 = this.ensureArrayElementsOfType(node, op0, DBSPTypeString.varchar(vecType.getElementType().mayBeNull));
                    ops.set(0, op0);
                }
                this.ensureString(ops, 1);
                if (ops.size() > 2)
                    this.ensureString(ops, 2);
                return compileFunction("array_to_string", node, type, ops, 2, 3);
            }
            case LIKE: {
                // ILIKE will also match LIKE in Calcite, it's just a special case for case-insensitive matching
                validateArgCount(node, operationName, ops.size(), 2, 3);
                for (int i = 0; i < ops.size(); i++)
                    // Calcite does not enforce the type of the arguments, why?
                    this.ensureString(ops, i);
                return compileStrictFunction(call, node, type, ops, 2, 3);
            }
            case FLOOR:
            case CEIL: {
                DBSPExpression expr = this.strictnessCheck(ops, type);
                if (expr != null)
                    return expr;
                if (call.operands.size() == 2) {
                    DBSPKeywordLiteral keyword = ops.get(1).to(DBSPKeywordLiteral.class);
                    if (keyword.keyword.equalsIgnoreCase("dow") ||
                        keyword.keyword.equalsIgnoreCase("doy")) {
                        throw new CompilationError("Function " + Utilities.singleQuote(operationName) +
                                " not supported with unit " + Utilities.singleQuote(keyword.keyword), node);
                    }
                    return compileKeywordFunction(call, node, null, type, ops, 1, 2);
                } else if (call.operands.size() == 1) {
                    DBSPType opType = ops.get(0).getType();
                    if (opType.is(DBSPTypeInteger.class)) {
                        this.compiler.reportWarning(node.getPositionRange(), "Noop",
                                "Function " + Utilities.singleQuote(getCallName(call))
                                        + " applied to integer arguments is useless.");
                        return ops.get(0);
                    }
                    return compilePolymorphicFunction(true, call, node, type, ops, 1);
                } else {
                    throw operandCountError(node, operationName, call.operandCount());
                }
            }
            case ARRAY_VALUE_CONSTRUCTOR:
                return this.arrayConstructor(node, type, ops);
            case MAP_VALUE_CONSTRUCTOR: {
                DBSPTypeMap map = type.to(DBSPTypeMap.class);
                List<DBSPExpression> keys = DBSPMapExpression.getKeys(ops);
                keys = Linq.map(keys, o -> o.cast(node, map.getKeyType(),
                        DBSPCastExpression.CastType.SqlUnsafe));
                List<DBSPExpression> values = DBSPMapExpression.getValues(ops);
                values = Linq.map(values, o -> o.cast(node, map.getValueType(),
                        DBSPCastExpression.CastType.SqlUnsafe));
                for (int i = 0; i < keys.size(); i++) {
                    for (int j = i + 1; j < keys.size(); j++) {
                        DBSPExpression ki = keys.get(i);
                        DBSPExpression kj = keys.get(j);
                        if (ki.equivalent(kj)) {
                            String key = "";
                            if (ki.is(DBSPLiteral.class))
                                key = ": " + ki.to(DBSPLiteral.class).toSqlString();
                            this.compiler.reportWarning(argumentPosition(node, ki), "Duplicate MAP key",
                                    "MAP constructor contains two identical keys" + key);
                        }
                    }
                }
                keys = Linq.map(keys, k -> checkMapKey(node, k));
                return new DBSPMapExpression(map, keys, values);
            }
            case ITEM: {
                if (call.operands.size() != 2)
                    throw operandCountError(node, operationName, call.operandCount());
                DBSPExpression op0 = ops.get(0);
                if (op0.is(DBSPCloneExpression.class))
                    op0 = op0.to(DBSPCloneExpression.class).expression;
                DBSPType collectionType = op0.getType();
                DBSPExpression index = ops.get(1);
                DBSPOpcode opcode = DBSPOpcode.SQL_INDEX;
                String name = call.op.getName();
                // Type of the values stored in the collection; null for a VARIANT
                DBSPType elementType = null;
                if (collectionType.is(DBSPTypeMap.class)) {
                    // index into a map
                    Utilities.enforce(name.equals("ITEM"));
                    this.checkFloatingPointEquality(node, "MAP[key]", call.operands.get(0).getType().getKeyType());
                    DBSPTypeMap map = collectionType.to(DBSPTypeMap.class);
                    index = index.applyCloneIfNeeded();
                    DBSPType keyType = map.getKeyType();
                    index = mayNotRepresent(index, keyType) ?
                            this.convertSearched(node, call, index, keyType) :
                            index.cast(node, keyType.withMayBeNull(index.getType().mayBeNull),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                    opcode = DBSPOpcode.MAP_INDEX;
                    elementType = map.getValueType();
                } else if (collectionType.is(DBSPTypeVariant.class)) {
                    Utilities.enforce(name.equals("ITEM"));
                    opcode = DBSPOpcode.VARIANT_INDEX;
                } else if (collectionType.is(DBSPTypeTuple.class)) {
                    Utilities.enforce(name.equals("ITEM"));
                    RexLiteral field = (RexLiteral) call.operands.get(1);
                    return op0.field(rowFieldIndex(call.operands.get(0).getType(), field)).applyCloneIfNeeded();
                } else {
                    switch (name) {
                        case "ITEM": break;
                        case "SAFE_OFFSET": opcode = DBSPOpcode.SAFE_RUST_INDEX; break;
                        default: throw new UnimplementedException("Not yet implemented", node);
                    }
                    Utilities.enforce(collectionType.is(DBSPTypeArray.class));
                    elementType = collectionType.to(DBSPTypeArray.class).getElementType();
                }
                if (elementType != null) {
                    // Calcite's type inference for an element type makes every ROW field nullable.
                    // Derive the type from the collection itself.
                    DBSPType indexed = elementType.withMayBeNull(true);
                    // Effectively final, for the message below
                    DBSPType calciteType = type;
                    Utilities.enforce(sameUpToFieldNullability(indexed, calciteType),
                            () -> "Indexing a " + collectionType + " yields a " + indexed +
                                    ", but Calcite expects a " + calciteType);
                    type = indexed;
                }
                return new DBSPBinaryExpression(node, type, opcode, op0, index);
            }
            case REVERSE:
                validateArgCount(node, operationName, ops.size(), 1);
                this.ensureString(ops, 0);
                return compileFunction(call, node, type, ops, 1);
            case TRIM:
                validateArgCount(node, operationName, ops.size(), 3);
                this.ensureString(ops, 1);
                this.ensureString(ops, 2);
                return compileKeywordFunction(call, node, null, type, ops, 0, 3);
            case TIMESTAMP_DIFF:
                // Also called for DATEDIFF
                this.ensureKeyword(node, ops, 0);
                DBSPKeywordLiteral lit = ops.get(0).to(DBSPKeywordLiteral.class);
                if (call.op.getName().toLowerCase(Locale.ENGLISH).equals("datediff")) {
                    switch (lit.keyword) {
                        // These units would overflow in 32 bits
                        case "minute":
                        case "second":
                        case "millisecond":
                        case "microsecond":
                        case "nanosecond":
                            throw new CompilationError("Use TIMESTAMPDIFF instead of DATEDIFF for " +
                                    lit.keyword.toUpperCase(Locale.ENGLISH) +
                                    "\n(TIMESTAMPDIFF result is BIGINT)", node);
                        default:
                            break;
                    }
                }
                return compileKeywordFunction(call, node, null, type, ops, 0, 3);
            case TUMBLE: {
                validateArgCount(node, operationName, ops.size(), 2, 3);
                DBSPExpression op = ops.get(1);
                if (op.getType().is(DBSPTypeLongInterval.class)) {
                    throw new UnsupportedException(
                            "Tumbling window intervals must be 'short' SQL intervals (days and lower)",
                            op.getNode());
                }
                DBSPExpression[] args = new DBSPExpression[ops.size()];
                args[0] = ops.get(0);
                args[1] = ops.get(1);
                String typeName = "_" + args[1].getType().to(DBSPTypeBaseType.class).shortName();
                String functionName = "tumble_" + args[0].getType().baseTypeWithSuffix() + typeName;
                if (ops.size() == 3) {
                    args[2] = ops.get(2);
                    functionName += "_" + args[2].getType().to(DBSPTypeBaseType.class).shortName();
                }
                return new DBSPApplyExpression(node, functionName, type, args);
            }
            case ARRAY_LENGTH:
            case ARRAY_SIZE: {
                if (call.operands.size() != 1)
                    throw operandCountError(node, operationName, call.operandCount());
                String name = "cardinalityVec";
                nullLiteralToNullArray(ops, 0);
                DBSPExpression op0 = ops.get(0);
                if (op0.getType().mayBeNull)
                    name += "N";
                return new DBSPApplyExpression(node, name, type, op0);
            }
            case ARRAY_EXCEPT:
            case ARRAY_UNION:
            case ARRAY_INTERSECT:
            case ARRAY_CONCAT: {
                int operands = ops.size();
                if (call.getKind() != SqlKind.ARRAY_CONCAT)
                    this.checkFloatingPointEquality(node, call, call.getType().getComponentType());
                DBSPExpression result = ops.get(0).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                for (int i = 1; i < operands; i++) {
                    // Extra check due to https://issues.apache.org/jira/browse/CALCITE-7105
                    DBSPExpression opi = ops.get(i);
                    if (opi.getType().code != ARRAY) {
                        throw new CompilationError(
                                "Arguments of '" + operationName + "' must have ARRAY types", node);
                    }
                    DBSPExpression op = opi.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                    String name = call.op.getName().toLowerCase();
                    name += result.type.nullableUnderlineSuffix();
                    name += op.type.nullableUnderlineSuffix();
                    result = new DBSPApplyExpression(node, name, type, result, op);
                }
                return result;
            }
            case ARRAY_PREPEND:
            case ARRAY_APPEND: {
                if (call.operands.size() != 2)
                    throw operandCountError(node, operationName, call.operandCount());

                DBSPTypeArray vec = type.to(DBSPTypeArray.class);
                DBSPType elemType = vec.getElementType();

                DBSPExpression arg0 = ops.get(0);
                DBSPType arg0type = arg0.type;
                DBSPExpression arg1 = ops.get(1).cast(node, elemType, DBSPCastExpression.CastType.SqlUnsafe);

                arg0 = ensureArrayElementsOfType(node, arg0, elemType);

                String method = getCallName(call);
                if (arg0type.mayBeNull)
                    method += "N";

                return new DBSPApplyExpression(node, method, type, arg0, arg1);
            }
            case SORT_ARRAY: {
                if (ops.size() == 1) {
                    ops.add(1, new DBSPBoolLiteral(true));
                }
                DBSPExpression arg0 = ops.get(0);
                DBSPExpression arg1 = ops.get(1);

                String method = getSortArrayCallName(call.op, arg0.type);
                return new DBSPApplyExpression(node, method, type, arg0, arg1);
            }
            case ARRAY_MAX:
            case ARRAY_MIN: {
                if (call.operands.size() != 1)
                    throw operandCountError(node, operationName, call.operandCount());

                DBSPExpression arg0 = ops.get(0);
                String method = getArrayCallNameWithElemNullability(call, arg0);
                return new DBSPApplyExpression(node, method, type, arg0);
            }
            case ARRAY_CONTAINS:
            case ARRAY_POSITION: {
                validateArgCount(node, operationName, call.operandCount(), 2);
                this.checkFloatingPointEquality(node, call,
                        call.operands.get(0).getType().getComponentType());
                DBSPExpression arg0 = ops.get(0);
                DBSPExpression arg1 = ops.get(1);
                DBSPTypeArray vec = arg0.getType().to(DBSPTypeArray.class);
                DBSPType elemType = vec.getElementType();

                // If array is null for certain, return null
                if (arg0.type.is(DBSPTypeNull.class)) {
                    return this.warnAlwaysNull(node, type);
                }

                // A constant array is converted only once
                if (!RexUtil.isConstant(call.operands.get(0)) && comparable(node, elemType, arg1.type) &&
                        mayNotRepresent(arg1, elemType)) {
                    DBSPExpression array = arg0;
                    DBSPType resultType = type.withMayBeNull(array.getType().mayBeNull);
                    DBSPExpression absent = call.getKind() == SqlKind.ARRAY_CONTAINS ?
                            new DBSPBoolLiteral(false) : new DBSPI64Literal(0);
                    return this.searchConverted(node, call, type, arg1, elemType, nullIfAnyNull(absent, array), element ->
                            new DBSPApplyExpression(node, getArrayOrMapCallName(call, array),
                                    resultType, array, element));
                }

                if (elemType.mayBeNull && !arg1.type.mayBeNull) {
                    arg1 = arg1.some();
                }

                if (!elemType.sameType(arg1.type)) {
                    DBSPType commonType = searchType(node, elemType, arg1.type);
                    arg1 = arg1.cast(node, commonType, DBSPCastExpression.CastType.SqlUnsafe);
                    arg0 = arg0.cast(node, new DBSPTypeArray(commonType, arg0.type.mayBeNull),
                            DBSPCastExpression.CastType.SqlUnsafe);
                }

                // Calcite's type inference returns nullable results if arg1 is nullable.
                // We need to correct for that.
                DBSPType resultType = type;
                if (!arg0.getType().mayBeNull)
                    resultType = resultType.withMayBeNull(false);

                String method = getArrayOrMapCallName(call, arg0);
                DBSPExpression exp = new DBSPApplyExpression(node, method, resultType, arg0, arg1);
                return exp.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
            }
            case MAP_CONTAINS_KEY: {
                validateArgCount(node, operationName, call.operandCount(), 2);
                this.checkFloatingPointEquality(node, call,
                        call.operands.get(0).getType().getKeyType());
                DBSPExpression arg0 = ops.get(0);
                DBSPExpression arg1 = ops.get(1);
                DBSPTypeMap map = arg0.getType().to(DBSPTypeMap.class);
                DBSPType keyType = map.getKeyType();

                // If argument is null for certain, return null
                if (arg1.type.is(DBSPTypeNull.class)) {
                    return this.warnAlwaysNull(node, type);
                }

                // A constant map is converted only once
                if (!RexUtil.isConstant(call.operands.get(0)) && comparable(node, keyType, arg1.type) &&
                        mayNotRepresent(arg1, keyType)) {
                    DBSPExpression absent = nullIfAnyNull(new DBSPBoolLiteral(false), arg0, arg1);
                    boolean nullableKeys = keyType.mayBeNull;
                    DBSPExpression container = arg0;
                    DBSPType resultType = type.withMayBeNull(container.getType().mayBeNull);
                    return this.searchConverted(node, call, type, arg1, keyType.withMayBeNull(false), absent, key ->
                            new DBSPApplyExpression(node, getArrayOrMapCallName(call, container, key),
                                    resultType, container, nullableKeys ? key.some() : key));
                }

                // The key and the map's keys can differ inside, such as an INT ARRAY against
                // INT NOT NULL ARRAY keys; both are compared in a common type
                DBSPType argKeyType = arg1.type.withMayBeNull(keyType.mayBeNull);
                if (!keyType.sameType(argKeyType)) {
                    keyType = searchType(node, keyType, argKeyType);
                    arg0 = arg0.cast(node, new DBSPTypeMap(keyType, map.getValueType(), arg0.type.mayBeNull),
                            DBSPCastExpression.CastType.SqlUnsafe);
                    arg1 = arg1.cast(node, keyType.withMayBeNull(arg1.type.mayBeNull),
                            DBSPCastExpression.CastType.SqlUnsafe);
                }

                String method = getArrayOrMapCallName(call, arg0, arg1);
                // Calcite's result is nullable if a ROW key has a nullable field,
                // but the Rust function returns NULL only for a NULL map or key
                DBSPType resultType = type.withMayBeNull(arg0.type.mayBeNull || arg1.type.mayBeNull);
                // the rust code has signature: (Vec<T>, T)
                // so if elements of the vector are nullable and T is an Option type
                // therefore we need to wrap arg1 in Some
                DBSPExpression key = arg1;
                if (keyType.mayBeNull) {
                    arg1 = new DBSPApplyExpression(arg1.getNode(), "Some", arg1.type.withMayBeNull(true), arg1);
                }
                DBSPExpression exp = new DBSPApplyExpression(node, method, resultType, arg0, arg1);
                if (keyType.mayBeNull && key.type.mayBeNull) {
                    // The function looks up Some(NULL) like any other key, but the result for a NULL key is NULL
                    exp = new DBSPIfExpression(node, key.is_null(), resultType.none(), exp);
                }
                return exp.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
            }
            case ARRAY_DISTINCT: {
                DBSPExpression arg0 = ops.get(0);
                this.checkFloatingPointEquality(node, call,
                        call.operands.get(0).getType().getComponentType());
                String method = getCallName(call);
                if (arg0.type.mayBeNull)
                    method += "N";
                return new DBSPApplyExpression(node, method, type, arg0);
            }
            case ARRAY_REVERSE: {
                if (call.operands.size() != 1)
                    throw operandCountError(node, operationName, call.operandCount());

                DBSPExpression arg0 = ops.get(0);
                String method = getArrayOrMapCallName(call, arg0);

                return new DBSPApplyExpression(node, method, type, arg0);
            }
            case ARRAY_COMPACT: {
                if (call.operands.size() != 1)
                    throw operandCountError(node, operationName, call.operandCount());

                DBSPExpression arg0 = ops.get(0);
                DBSPTypeArray vecType = arg0.getType().to(DBSPTypeArray.class);
                DBSPType elemType = vecType.getElementType();
                if (!elemType.mayBeNull) {
                    // The element type is not nullable.
                    String warningMessage =
                            node + ": no null elements in the array";
                    this.compiler.reportWarning(node.getPositionRange(), "unnecessary function call", warningMessage);
                    return arg0;
                }
                if (elemType.sameType(DBSPTypeNull.getDefault())) {
                    String warningMessage =
                            node + ": all elements are null; result is always an empty array";
                    this.compiler.reportWarning(node.getPositionRange(), "unnecessary function call", warningMessage);
                    return new DBSPArrayExpression(arg0.getNode(), arg0.getType(), Linq.list());
                }

                String method = getArrayOrMapCallName(call, arg0);
                return new DBSPApplyExpression(node, method, type, arg0);
            }
            case ARRAY_REPEAT: {
                validateArgCount(node, operationName, ops.size(), 2);
                this.ensureInteger(node, ops, 1);
                String method = getArrayOrMapCallName(call, ops.get(0), ops.get(1));
                return new DBSPApplyExpression(node, method, type, ops.get(0), ops.get(1))
                        .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
            }
            case HOP:
                throw new UnimplementedException("Please use the TABLE function HOP", node);
            case ROW: {
                // The Calcite optimizer does not always preserve the types of the operands of the constructor
                DBSPTypeTuple tuple = type.to(DBSPTypeTuple.class);
                Utilities.enforce(tuple.size() == ops.size(), () -> "Incorrect number of operands for ROW");
                List<DBSPExpression> converted = new ArrayList<>();
                for (int i = 0; i < tuple.size(); i++) {
                    converted.add(ops.get(i).cast(node, tuple.getFieldType(i), DBSPCastExpression.CastType.SqlUnsafe));
                }
                return new DBSPTupleExpression(node, tuple, converted);
            }
            // NVL and its alias IFNULL are COALESCE with two operands
            case NVL:
            case COALESCE: {
                if (ops.isEmpty()) {
                    throw new CompilationError(
                            "Function " + Utilities.singleQuote(operationName) +
                                    " with 0 arguments is unknown", node);
                }
                ops = Linq.where(ops, op -> !op.is(DBSPNullLiteral.class));
                if (ops.isEmpty()) {
                    if (!type.mayBeNull)
                        throw new InternalCompilerError(
                                "COALESCE of all-NULL values returning non-nullable result", node);
                    return type.none();
                }
                // Operands after the first non-nullable operand are never evaluated
                int last = 0;
                while (last < ops.size() - 1 && ops.get(last).getType().mayBeNull)
                    last++;
                if (last == 0)
                    return ops.get(0).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                // A chain of binary COALESCE expressions on nullable operands, nested to the right
                DBSPType nullableType = type.withMayBeNull(true);
                DBSPExpression result = ops.get(last).cast(node, nullableType, DBSPCastExpression.CastType.SqlUnsafe);
                for (int i = last - 1; i >= 0; i--) {
                    DBSPExpression op = ops.get(i).cast(node, nullableType, DBSPCastExpression.CastType.SqlUnsafe);
                    result = new DBSPBinaryExpression(node, nullableType, DBSPOpcode.COALESCE, op, result);
                }
                if (!type.mayBeNull)
                    result = result.neverFailsUnwrap(node);
                return result;
            }
            case TIMESTAMP_ADD:
                throw new UnimplementedException("Function " + Utilities.singleQuote(call.getOperator().toString())
                        + " not yet implemented" + System.lineSeparator()
                        + "Perhaps you can use DATE_ADD or addition between a date and an interval?", node);
            case NULLIF: {
                // The return type is the type of arg0, but the comparison may introduce casts
                validateArgCount(node, operationName, ops.size(), 2);
                boolean anyNull = Linq.any(ops, o -> o.getType().mayBeNull);
                DBSPExpression left = ops.get(0);
                DBSPExpression right = ops.get(1);
                DBSPTypeInteger li = left.getType().as(DBSPTypeInteger.class);
                DBSPTypeInteger ri = right.getType().as(DBSPTypeInteger.class);
                if (li != null && ri != null && li.signed != ri.signed) {
                    // Calcite inserts the same casts for the other comparisons
                    DBSPType common = li.signed ?
                            TypeCompiler.commonSignedType(li, ri) : TypeCompiler.commonSignedType(ri, li);
                    left = left.cast(node, common.withMayBeNull(li.mayBeNull), DBSPCastExpression.CastType.SqlUnsafe);
                    right = right.cast(node, common.withMayBeNull(ri.mayBeNull), DBSPCastExpression.CastType.SqlUnsafe);
                }
                var cmp = makeBinaryExpression(node, DBSPTypeBool.create(anyNull), DBSPOpcode.EQ, left, right);
                return new DBSPIfExpression(node, cmp.wrapBoolIfNeeded(), type.none(), ops.get(0)
                        .cast(node, type, DBSPCastExpression.CastType.SqlUnsafe));
            }
            case GREATEST:
            case LEAST:
            case GREATEST_PG:
            case LEAST_PG: {
                if (ops.isEmpty()) {
                    throw new CompilationError(
                            "Function " + Utilities.singleQuote(operationName) +
                                    " with 0 arguments is unknown", node);
                }
                boolean filterNulls = false;
                DBSPOpcode code = switch (call.getKind()) {
                    case GREATEST_PG -> {
                        filterNulls = true;
                        yield DBSPOpcode.MAX_IGNORE_NULLS;
                    }
                    case LEAST_PG -> {
                        filterNulls = true;
                        yield DBSPOpcode.MIN_IGNORE_NULLS;
                    }
                    case LEAST -> DBSPOpcode.MIN;
                    case GREATEST -> DBSPOpcode.MAX_NULL_WINS;
                    default -> throw new InternalCompilerError("Unexpected opcode " + call.getKind());
                };
                if (filterNulls) {
                    // NULLs are ignored for _PG variants, which correspond to _IGNORE_NULLS in SQL
                    ops = Linq.where(ops, op -> !op.is(DBSPNullLiteral.class));
                    if (ops.isEmpty()) {
                        return type.none();
                    }
                } else {
                    // If NULLs are not ignored, they immediately produce a NULL result
                    boolean anyNull = Linq.any(ops, op -> op.is(DBSPNullLiteral.class));
                    if (anyNull)
                        return type.none();
                }
                DBSPExpression next = ops.get(0).cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
                for (int i = 1; i < ops.size(); i++) {
                    DBSPExpression op = ops.get(i);
                    next = new DBSPBinaryExpression(node, type, code, next,
                            op.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe));
                }
                return next;
            }
            case MAP_KEYS:
            case MAP_VALUES: {
                validateArgCount(node, operationName, ops.size(), 1);
                DBSPExpression arg0 = ops.get(0);
                String method = getArrayOrMapCallName(call, arg0);
                return new DBSPApplyExpression(node, method, type, arg0);
            }
            case MAP_CONCAT: {
                if (ops.isEmpty()) {
                    throw new CompilationError("Function " + Utilities.singleQuote(operationName) +
                            " with 0 arguments is not supported", node);
                }
                if (ops.size() == 1) {
                    return ops.get(0);
                }
                for (int i = 0; i < ops.size(); i++) {
                    DBSPExpression argi = ops.get(i);
                    // Types may not match exactly
                    argi = argi.cast(argi.getNode(), type, DBSPCastExpression.CastType.SqlUnsafe);
                    ops.set(i, argi);
                }
                DBSPExpression current = ops.get(0);
                for (int i = 1; i < ops.size(); i++) {
                    DBSPExpression argi = ops.get(i);
                    String method = getArrayOrMapCallName(call, current, argi);
                    current = new DBSPApplyExpression(node, method, type, current, argi);
                }
                return current;
            }
            case DOT:
            default:
                throw new UnimplementedException("Function " + Utilities.singleQuote(call.getOperator().toString())
                        + " not yet implemented", node);
        }
    }

    /** Warn if {@code construct} compares floating point values for equality; {@code type} is
     * the type of the values compared, such as the element type of an array argument */
    void checkFloatingPointEquality(CalciteObject node, RexCall call, @Nullable RelDataType type) {
        // Some functions are registered with lowercase names
        this.checkFloatingPointEquality(node, call.op.getName().toUpperCase(Locale.ENGLISH), type);
    }

    void checkFloatingPointEquality(CalciteObject node, String construct, @Nullable RelDataType type) {
        WarnFloatingPointEquality.checkType(this.compiler, node.getPositionRange(), construct, type);
    }

    /** True when two types describe the same values except for nullability.
     * Calcite has no nullable ROW, so it makes a ROW nullable by making each of its
     * fields nullable, recursing into fields that are themselves ROWs.  Everything
     * else about the two types, such as the arity of a ROW or the precision of a
     * DECIMAL, must still agree. */
    static boolean sameUpToFieldNullability(DBSPType type, DBSPType other) {
        if (type.is(DBSPTypeTupleBase.class)) {
            if (!other.is(DBSPTypeTupleBase.class))
                return false;
            DBSPTypeTupleBase tuple = type.to(DBSPTypeTupleBase.class);
            DBSPTypeTupleBase otherTuple = other.to(DBSPTypeTupleBase.class);
            if (tuple.size() != otherTuple.size())
                return false;
            for (int i = 0; i < tuple.size(); i++)
                if (!sameUpToFieldNullability(tuple.getFieldType(i), otherTuple.getFieldType(i)))
                    return false;
            return true;
        }
        return type.sameTypeIgnoringNullability(other);
    }

    private DBSPExpression warnAlwaysNull(CalciteObject node, DBSPType type) {
        String warningMessage = node + ": always returns NULL";
        this.compiler.reportWarning(node.getPositionRange(), "unnecessary function call", warningMessage);
        return DBSPNullLiteral.none(type);
    }

    @Override
    public DBSPExpression visitLambdaRef(RexLambdaRef variable) {
        DBSPVariablePath var = this.lambdaParameters.get(variable.getName());
        Utilities.enforce(var != null, () -> "Unbound lambda parameter " + variable.getName());
        return var.deref().applyCloneIfNeeded();
    }

    @Override
    public DBSPExpression visitLambda(RexLambda lambda) {
        CalciteObject node = CalciteObject.create(this.context, lambda);
        var params = lambda.getParameters();
        DBSPParameter[] converted = new DBSPParameter[params.size()];
        int index = 0;
        // Fresh names: a lambda parameter may have the name of a variable of an enclosing scope
        this.lambdaParameters.newContext();
        for (var param: params) {
            DBSPType type = this.typeCompiler.convertType(node.getPositionRange(), param.getType(), false);
            DBSPVariablePath var = type.ref().var(node);
            this.lambdaParameters.substitute(param.getName(), var);
            converted[index++] = var.asParameter();
        }
        DBSPExpression body = lambda.getExpression().accept(this);
        this.lambdaParameters.popContext();
        return body.closure(converted);
    }

    DBSPExpression handleExtract(RexCall call, DBSPType type, String keyword, List<DBSPExpression> args) {
        CalciteObject node = CalciteObject.create(this.context, call);
        List<DBSPExpression> newArgs = new ArrayList<>(args.size() + 1);
        newArgs.add(new DBSPKeywordLiteral(node, keyword));
        newArgs.addAll(args);
        return this.handleExtract(call, type, newArgs);
    }

    DBSPExpression handleExtract(RexCall call, DBSPType type, List<DBSPExpression> ops) {
        CalciteObject node = CalciteObject.create(this.context, call);
        String baseName = "extract";
        validateArgCount(node, baseName, ops.size(), 2);
        if (ops.get(1).getType().is(DBSPTypeNull.class))
            return type.none();
        DBSPKeywordLiteral keyword = ops.get(0).to(DBSPKeywordLiteral.class);
        StringBuilder name = new StringBuilder();
        name.append(baseName)
                .append("_")
                .append(keyword);
        DBSPExpression[] operands = new DBSPExpression[ops.size() - 1];
        int index = 0;
        for (int i = 0; i < ops.size(); i++) {
            DBSPExpression op = ops.get(i);
            if (i == 0)
                continue;
            operands[index] = op;
            index++;
            name.append("_");
            DBSPType operandType = op.getType();
            if (operandType.is(IsIntervalType.class))
                name.append(operandType.to(DBSPTypeBaseType.class).shortName())
                        .append(operandType.nullableSuffix());
            else
                name.append(op.getType().baseTypeWithSuffix());
        }
        return makeCall(node, name.toString(), type, true, operands);
    }

    static DBSPExpression toPosition(SourcePosition pos) {
        return new DBSPConstructorExpression(
                new DBSPPath("SourcePosition", "new").toExpression(),
                DBSPTypeAny.getDefault(),
                new DBSPU32Literal(pos.line), new DBSPU32Literal(pos.column));
    }

    // We expect this will be used at some point for error handling
    @SuppressWarnings("unused")
    static DBSPExpression toPosition(SourcePositionRange range) {
        return new DBSPConstructorExpression(
                new DBSPPath("SourcePositionRange", "new").toExpression(),
                DBSPTypeAny.getDefault(),
                toPosition(range.start), toPosition(range.end));
    }

    private DBSPExpression compileUdfOrConstructor(CalciteObject node, RexCall call, DBSPType type, List<DBSPExpression> ops) {
        ProgramIdentifier function = new ProgramIdentifier(call.op.getName());  // no lowercase applied
        boolean isConstructor = this.compiler.isStructConstructor(function);
        if (isConstructor) {
            DBSPTypeStruct struct = this.compiler.getStructByName(function);
            DBSPType structTuple = Objects.requireNonNull(struct).toTupleDeep();
            DBSPType finalType = type;
            Utilities.enforce(structTuple.sameType(type),
                    () -> "Expected the same type " + structTuple + " and " + finalType);
            DBSPTypeTupleBase tuple = type.to(DBSPTypeTupleBase.class);
            for (int i = 0; i < ops.size(); i++) {
                DBSPExpression opi = ops.get(i);
                opi = opi.applyCloneIfNeeded().cast(node, tuple.getFieldType(i), DBSPCastExpression.CastType.SqlUnsafe);
                ops.set(i, opi);
            }
            return new DBSPTupleExpression(node, type.to(DBSPTypeTuple.class), ops);
        }

        ExternalFunction ef = this.compiler.getCustomFunctions().getUDF(function);
        if (ef == null) {
            if (call.op.getSyntax() == SqlSyntax.FUNCTION_ID) {
                // SQL spells these functions without parentheses, so a bare name that
                // looks like a column reference is in fact a call to one of them
                String replacement = NILADIC_REPLACEMENTS.get(function.name().toUpperCase(Locale.ENGLISH));
                String column = function.name().toLowerCase(Locale.ENGLISH);
                throw new CompilationError("Function " + function.singleQuote() + " is not supported" +
                        (replacement == null ? "." : "; use " + replacement + " instead.") +
                        "  If you meant a column with this name, qualify it with a table name or " +
                        "quote it: \"" + column + "\"", node);
            }
            throw new CompilationError("Function " + function.singleQuote() + " is unknown", node);
        }
        List<DBSPType> operandTypes = Linq.map(ef.parameterList,
                p -> this.typeCompiler.convertType(node.getPositionRange(), p.getType(), false));
        // Give warnings if we have to insert casts that cast away nullability,
        // these can cause runtime crashes.
        for (int i = 0; i < ops.size(); i++) {
            if (ops.get(i).getType().mayBeNull && !operandTypes.get(i).mayBeNull) {
                this.compiler.reportWarning(new SourcePositionRange(call.getParserPosition()),
                        "Nullable argument",
                        "Argument " + i + " is nullable, while " +
                        function.singleQuote() + " expects a not nullable value; this may cause a runtime crash");
            }
        }

        List<DBSPExpression> converted = Linq.zip(ops, operandTypes,
                (e, t) -> e.cast(node, t, DBSPCastExpression.CastType.SqlUnsafe));
        DBSPExpression[] arguments = new DBSPExpression[converted.size()];
        for (int i = 0; i < converted.size(); i++)
            arguments[i] = converted.get(i);
        // The convention is that all such functions return Result.
        // This is not true for functions that we implement internally.
        // Currently, we need to unwrap.
        boolean unwrap = !ef.generated;
        if (unwrap)
            type = new DBSPTypeResult(type);
        DBSPTypeFunction functionType = new DBSPTypeFunction(type, operandTypes.toArray(new DBSPType[0]));
        DBSPPathExpression func = new DBSPPathExpression(functionType, new DBSPPath(function.name()));
        DBSPExpression result = new DBSPApplyExpression(func, type, arguments);
        if (unwrap)
            result = result.resultUnwrap();
        return result;
    }

    public DBSPExpression compile(RexNode expression) {
        Logger.INSTANCE.belowLevel(this, 3)
                .append("Compiling ")
                .appendSupplier(expression::toString)
                .newline();
        expression = RexUtil.expandSearch(this.rexBuilder, null, expression);
        DBSPExpression result = expression.accept(this);
        if (result == null)
            throw new InternalCompilerError("Unexpected Calcite expression " + expression,
                    CalciteObject.create(this.context, expression));
        return result;
    }

    @Override
    public DBSPCompiler compiler() {
        return this.compiler;
    }
}

