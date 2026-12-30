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

package org.dbsp.sqlCompiler.compiler.frontend.aggregates;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlAbstractGroupFunction;
import org.apache.calcite.sql.fun.SqlAvgAggFunction;
import org.apache.calcite.sql.fun.SqlBasicAggFunction;
import org.apache.calcite.sql.fun.SqlBitOpAggFunction;
import org.apache.calcite.sql.fun.SqlCountAggFunction;
import org.apache.calcite.sql.fun.SqlCovarAggFunction;
import org.apache.calcite.sql.fun.SqlMinMaxAggFunction;
import org.apache.calcite.sql.fun.SqlSingleValueAggFunction;
import org.apache.calcite.sql.fun.SqlSumAggFunction;
import org.apache.calcite.sql.fun.SqlSumEmptyIsZeroAggFunction;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ICompilerComponent;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.frontend.CalciteToDBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlArrayAggFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlUserDefinedAggregationFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Simplify;
import org.dbsp.sqlCompiler.ir.aggregate.IAggregate;
import org.dbsp.sqlCompiler.ir.aggregate.LinearAggregate;
import org.dbsp.sqlCompiler.ir.aggregate.MinMaxAggregate;
import org.dbsp.sqlCompiler.ir.aggregate.NonLinearAggregate;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyMethodExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPConditionalIncrementExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI64Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.path.DBSPPath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDouble;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeFP;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeNull;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeReal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVoid;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeUser;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeVec;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeWeight;
import org.dbsp.util.ICastable;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.INT64;
import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.SEMIGROUP;
import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.USER;

/** Compiles SQL aggregate functions. */
public class AggregateCompiler implements ICompilerComponent {
    public final CalciteObject node;
    public final DBSPCompiler compiler;
    /** Type of result expected. */
    public final DBSPType resultType;
    /** Almost all aggregates may return nullable results, even if Calcite pretends it's not true. */
    public final DBSPType nullableResultType;
    // Deposit compilation result here
    @Nullable
    private IAggregate result;
    /** The type used to accumulate partial results.
     * For numeric types this is a wider type than nullableResultType, for other types
     * it is nullableResultType. */
    public final DBSPType partialResultType;

    /** Expression that stands as a reference to the whole input row in the input zset. */
    private final DBSPVariablePath v;
    private final SqlAggFunction aggFunction;
    private final int filterArgument;
    // null only for COUNT(*)
    @Nullable
    private final DBSPExpression aggArgument;
    private final RelNode aggregateNode;
    private final ImmutableBitSet groups;
    private final AggregateCall call;
    private final boolean linearAllowed;
    private final ExpressionCompiler eComp;

    public AggregateCompiler(
            RelNode node,
            DBSPCompiler compiler,
            AggregateCall call,
            List<RexLiteral> constants,
            DBSPType resultType,
            DBSPVariablePath v,
            ImmutableBitSet groups,
            boolean linearAllowed) {
        this.aggregateNode = node;
        this.node = CalciteObject.create(node, call);
        this.linearAllowed = linearAllowed;
        this.call = call;
        this.groups = groups;
        this.compiler = compiler;
        this.resultType = resultType;
        this.nullableResultType = resultType.withMayBeNull(true);
        this.result = null;
        this.v = v;
        // distinct aggregates should have been removed by preprocessing
        Utilities.enforce(!call.isDistinct());
        this.aggFunction = call.getAggregation();
        this.filterArgument = call.filterArg;
        this.partialResultType = this.computePartialResultType(this.nullableResultType);
        List<Integer> argList = call.getArgList();
        this.eComp = new ExpressionCompiler(this.aggregateNode, this.v, constants, this.compiler);
        if (argList.isEmpty()) {
            this.aggArgument = null;
        } else if (argList.size() == 1) {
            int fieldNumber = call.getArgList().get(0);
            this.aggArgument = this.eComp.inputIndex(this.node, fieldNumber).applyCloneIfNeeded();
            // SINGLE_VALUE comes from a scalar subquery, which can select NULL
            if (this.aggArgument.getType().is(DBSPTypeNull.class)
                    && !(this.aggFunction instanceof SqlSingleValueAggFunction)) {
                throw new CompilationError("Argument of aggregate has NULL type",
                        CalciteObject.create(call.getParserPosition()));
            }
        } else {
            List<DBSPExpression> fields = Linq.map(call.getArgList(),
                    a -> this.eComp.inputIndex(this.node, a).applyCloneIfNeeded());
            this.aggArgument = new DBSPTupleExpression(fields, false);
        }
    }

    /** Scale used to accumulate DECIMAL partial results.  SUM and AVG are exact with the scale of
     * the result; the other aggregates add products, which have more digits. */
    int partialResultScale(DBSPTypeDecimal type) {
        return switch (this.aggFunction.getKind()) {
            case SUM, SUM0, AVG -> type.scale;
            default -> Math.min(3 * type.scale, type.scale * DBSPTypeDecimal.MAX_PRECISION / type.precision);
        };
    }

    DBSPType computePartialResultType(DBSPType type) {
        if (type.is(DBSPTypeInteger.class)) {
            DBSPTypeCode code = DBSPTypeInteger.largerSigned(type.code);
            return DBSPTypeInteger.getType(type.getNode(), code, type.mayBeNull);
        } else if (type.is(DBSPTypeReal.class)) {
            return DBSPTypeDouble.create(type.mayBeNull);
        } else if (type.is(DBSPTypeDecimal.class)) {
            // The size of a DECIMAL value does not depend on the precision
            return new DBSPTypeDecimal(type.getNode(), DBSPTypeDecimal.MAX_PRECISION,
                    this.partialResultScale(type.to(DBSPTypeDecimal.class)), type.mayBeNull);
        }
        return type;
    }

    boolean isWindowAggregate() {
        return !(this.aggregateNode instanceof LogicalAggregate);
    }

    <T> boolean process(SqlAggFunction function, Class<T> clazz, Consumer<T> method) {
        T value = ICastable.as(function, clazz);
        if (value != null) {
            method.accept(value);
            return true;
        }
        return false;
    }

    /** Given the body of a closure, make a closure with arguments accumulator, row, weight */
    DBSPClosureExpression makeRowClosure(DBSPExpression body, DBSPVariablePath accumulator) {
        return body.closure(this.node, accumulator, this.v, this.compiler.weightVar);
    }

    @Nullable
    DBSPExpression filterArgument() {
        if (this.filterArgument < 0)
            return null;
        return this.v.deref().field(this.filterArgument);
    }

    /** BIT_AND, BIT_OR, and BIT_XOR of binary values: folds the values into {@code BinaryBits}.
     * Values of different lengths are an error only in the post-processing, because the semigroup
     * can also combine rows that no window frame contains together. */
    IAggregate doBinaryBitOp(SqlKind kind) {
        DBSPTypeUser bitsType = new DBSPTypeUser(this.node, USER, "BinaryBits", false);
        DBSPExpression zero = defaultOf(bitsType);

        // increment = |b, v, w| if filter(v) && !v.is_null() { b.and(v.field) } else { b }
        DBSPVariablePath bits = bitsType.var();
        DBSPExpression value = this.getAggregatedValue()
                .unwrapIfNullable(this.node, "Aggregated value should not be NULL")
                .applyCloneIfNeeded();
        DBSPExpression add = switch (kind) {
            case BIT_AND -> new DBSPApplyMethodExpression(this.node, "and", bitsType, bits, value);
            case BIT_OR -> new DBSPApplyMethodExpression(this.node, "or", bitsType, bits, value);
            case BIT_XOR -> new DBSPApplyMethodExpression(this.node, "xor", bitsType, bits, value, this.compiler.weightVar);
            default -> throw new UnimplementedException("Aggregation function not yet implemented", this.node);
        };
        DBSPExpression increment = new DBSPIfExpression(
                this.node, this.combinedFilter(), add, bits.applyCloneIfNeeded());

        // post = |b| b.result()
        DBSPVariablePath postVar = bitsType.var();
        DBSPClosureExpression post = new DBSPApplyMethodExpression(
                this.node, "result", this.nullableResultType, postVar).closure(postVar);
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        String semigroupName = switch (kind) {
            case BIT_AND -> "BinaryAndSemigroup";
            case BIT_OR -> "BinaryOrSemigroup";
            default -> "BinaryXorSemigroup";
        };
        DBSPTypeUser semigroup = new DBSPTypeUser(this.node, SEMIGROUP, semigroupName, false);
        return new NonLinearAggregate(
                this.node, zero, this.makeRowClosure(increment, bits), post, postZero, semigroup);
    }

    void processBitOp(SqlBitOpAggFunction function) {
        if (this.getAggregatedValueType().is(DBSPTypeBinary.class)) {
            this.setResult(this.doBinaryBitOp(function.getKind()));
            return;
        }
        DBSPExpression zero = DBSPLiteral.none(this.nullableResultType);
        DBSPExpression increment;
        DBSPExpression aggregatedValue = this.getAggregatedValue();
        DBSPVariablePath accumulator = this.nullableResultType.var();

        DBSPOpcode opcode = switch (function.getKind()) {
            case BIT_OR -> DBSPOpcode.AGG_OR;
            case BIT_AND -> DBSPOpcode.AGG_AND;
            case BIT_XOR -> DBSPOpcode.AGG_XOR;
            default -> throw new UnimplementedException("Aggregation function not yet implemented", node);
        };
        // The semigroup merges partial results with the same operation as the increment
        String semigroupName = switch (opcode) {
            case AGG_OR -> "BitOrSemigroup";
            case AGG_AND -> "BitAndSemigroup";
            default -> "BitXorSemigroup";
        };

        if (opcode == DBSPOpcode.AGG_XOR) {
            // This function returns if (w % 2 == 0) { 0 } else { aggregateValue }
            String helper = "right_xor_weigh" + aggregatedValue.getType().nullableSuffix();
            aggregatedValue = new DBSPApplyExpression(this.node, helper,
                    aggregatedValue.getType(), aggregatedValue.applyCloneIfNeeded(), this.compiler.weightVar);
        }
        increment = this.incrementOperation(this.node, opcode,
                this.nullableResultType, accumulator, aggregatedValue, this.filterArgument());
        DBSPTypeUser semigroup = new DBSPTypeUser(CalciteObject.EMPTY, SEMIGROUP, semigroupName,
                false, accumulator.getType().withMayBeNull(false));
        this.setResult(new NonLinearAggregate(
                this.node, zero, this.makeRowClosure(increment, accumulator), zero, semigroup));
    }

    void processGrouping(SqlAbstractGroupFunction function) {
        DBSPExpression zero = this.nullableResultType.to(IsNumericType.class).getZero();
        // Calcite's AggregateCall does not allow a FILTER on GROUPING
        Utilities.enforce(this.filterArgument() == null);

        long result = 0;
        long mask = 1;
        List<Integer> args = new ArrayList<>(this.call.getArgList());
        Collections.reverse(args);
        for (int field: args) {
            if (!this.groups.get(field)) {
                result = result | mask;
            }
            mask <<= 1;
        }

        DBSPExpression increment = new DBSPI64Literal(result).cast(
                this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe);
        DBSPVariablePath accumulator = this.nullableResultType.var();
        DBSPTypeUser semigroup = new DBSPTypeUser(CalciteObject.EMPTY, SEMIGROUP, "UnimplementedSemigroup",
                false, accumulator.getType());
        // Always non-linear (result can not be zero).
        // The () row of an empty input has the same mask.
        this.setResult(new NonLinearAggregate(
                this.node, zero, this.makeRowClosure(increment, accumulator), increment, semigroup));
    }

    boolean fp() {
        return this.resultType.is(DBSPTypeFP.class);
    }

    /** True if the aggregate is implemented as a linear aggregate.  Warns when only
     * the floating-point result type prevents the linear implementation. */
    boolean linear() {
        if (!this.linearAllowed)
            return false;
        if (!this.fp())
            return true;
        // $SUM0 only arises when Calcite rewrites a SUM
        String name = this.aggFunction instanceof SqlSumEmptyIsZeroAggFunction ? "SUM" : this.aggFunction.getName();
        this.compiler.reportWarning(this.node.getPositionRange(), "Inefficient aggregate",
                name + " over " + this.resultType.asSqlString() + " values is inefficient " +
                "because it uses floating-point arithmetic.  " +
                "Consider using DECIMAL values if possible.");
        return false;
    }

    void processCount(SqlCountAggFunction function) {
        DBSPExpression zero = this.resultType.to(IsNumericType.class).getZero();
        DBSPExpression one = this.resultType.to(DBSPTypeInteger.class).getOne();
        if (this.linearAllowed) {
            DBSPClosureExpression map;
            DBSPClosureExpression post;
            if (this.aggArgument == null && this.filterArgument() == null) {
                // COUNT(*), no filter
                // map = |v| -> 1
                // post = |x| -> x
                map = one.closure(this.node, this.v);
                post = DBSPClosureExpression.id(one.getType());
            } else {
                // map = |v| ( if filter(v) { indicator(v.field) } else { 0 }, 1)
                DBSPExpression indicator;
                if (this.aggArgument != null) {
                    DBSPExpression agg = this.getAggregatedValue();
                    indicator = ExpressionCompiler.makeIndicator(this.node, this.resultType, agg);
                } else {
                    indicator = one;
                }

                DBSPExpression filter = this.filterArgument();
                DBSPExpression combined = indicator;
                if (filter != null)
                    combined = new DBSPIfExpression(this.node, filter, indicator, zero);
                DBSPExpression mapBody = new DBSPTupleExpression(combined, one);
                DBSPVariablePath postVar = mapBody.getType().var();
                // post = |x| x.0
                post = postVar.field(0).closure(this.node, postVar);
                map = mapBody.closure(this.node, this.v);
            }
            this.setResult(new LinearAggregate(this.node, map, post, zero));
        } else {
            // The result of 'count' can never be null.
            DBSPExpression increment;
            DBSPExpression argument;

            if (this.aggArgument == null) {
                // COUNT(*)
                argument = one;
            } else {
                DBSPExpression agg = this.getAggregatedValue();
                argument = ExpressionCompiler.makeIndicator(this.node, this.resultType, agg);
            }

            @Nullable
            DBSPVariablePath accumulator = this.resultType.var();
            DBSPExpression weighted = new DBSPBinaryExpression(node,
                    this.resultType, DBSPOpcode.MUL_WEIGHT, argument, this.compiler.weightVar);
            increment = this.incrementOperation(
                    node, DBSPOpcode.AGG_ADD, this.resultType,
                    accumulator, weighted, this.filterArgument());
            DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, "DefaultSemigroup", false, this.resultType);
            this.setResult(new NonLinearAggregate(
                    node, zero, this.makeRowClosure(increment, accumulator),
                    zero, semigroup));
        }
    }

    void processArrayAgg(SqlArrayAggFunction function) {
        boolean ignoreNulls = this.call.ignoreNulls();
        boolean distinct = this.call.isDistinct();
        // The result type is ARRAY, but the accumulator is just Vec.
        DBSPTypeArray arrayType = this.resultType.to(DBSPTypeArray.class).to(DBSPTypeArray.class);
        DBSPType elementType = arrayType.getElementType();
        DBSPTypeTuple rowType = this.v.getType().deref().to(DBSPTypeTuple.class);

        // ORDER BY information for the ARRAY_AGG
        List<RelFieldCollation> collations = this.call.getCollation().getFieldCollations();
        // The accumulator array will only contain some fields from the source collection.
        // Rewrite the collations to be relative to these fields.
        List<RelFieldCollation> compressedCollations = new ArrayList<>();

        // We need to preserve all the fields that are being sorted on or which are in the output
        DBSPType vecElementType;
        DBSPExpression aggregatedValue;
        // Tracks the fields of the accumulator that have to be emitted in the output
        List<Integer> fieldProj = new ArrayList<>();
        if (collations.isEmpty()) {
            // No sorting: just accumulate the field that is in the result.
            vecElementType = arrayType.innerType().getElementType();
            aggregatedValue = this.getAggregatedValue();
        } else {
            Map<Integer, Integer> fieldMap = new HashMap<>();
            List<Integer> accumulatorFields = new ArrayList<>();
            List<DBSPType> fieldTypes = new ArrayList<>();
            // First add to accumulator the fields that are sorted on
            for (RelFieldCollation col: collations) {
                int index = col.getFieldIndex();
                if (fieldMap.containsKey(index))
                    // Sorting the second time on a field is a no-op
                    continue;

                int newIndex = fieldMap.size();
                RelFieldCollation newCollation = new RelFieldCollation(newIndex, col.direction, col.nullDirection);
                compressedCollations.add(newCollation);
                Utilities.putNew(fieldMap, index, newIndex);

                accumulatorFields.add(index);
                fieldTypes.add(rowType.tupFields[index]);
            }

            // Then add the fields that are in the output, if they aren't there already
            for (int index: call.getArgList()) {
                if (fieldMap.containsKey(index)) {
                    fieldProj.add(Utilities.getExists(fieldMap, index));
                    continue;
                }

                int newIndex = fieldMap.size();
                Utilities.putNew(fieldMap, index, newIndex);
                accumulatorFields.add(index);
                fieldTypes.add(rowType.tupFields[index]);
                fieldProj.add(newIndex);
            }

            vecElementType = new DBSPTypeTuple(fieldTypes);
            List<DBSPExpression> eFields = Linq.map(accumulatorFields,
                    a -> this.eComp.inputIndex(this.node, a).applyCloneIfNeeded());
            aggregatedValue = new DBSPTupleExpression(eFields, false);
        }

        DBSPTypeVec accumulatorType = new DBSPTypeVec(vecElementType, arrayType.mayBeNull);
        DBSPExpression empty = DBSPArrayExpression.emptyWithElementType(elementType, this.resultType.mayBeNull);
        DBSPExpression zero = accumulatorType.emptyVector();
        DBSPVariablePath accumulator = accumulatorType.var();
        String functionName = "array_agg" + this.resultType.nullableSuffix();
        DBSPExpression keep;
        if (ignoreNulls && elementType.mayBeNull)
            keep = this.combinedFilter();
        else
            keep = this.filterArgument >= 0 ? this.filterArgument() : new DBSPBoolLiteral(true);
        DBSPExpression increment = new DBSPApplyExpression(
                node, functionName, DBSPTypeVoid.INSTANCE,
                accumulator.borrow(true),
                ExpressionCompiler.expandTuple(this.node, aggregatedValue),
                this.compiler.weightVar,
                new DBSPBoolLiteral(distinct),
                keep);
        DBSPTypeUser semigroup = new DBSPTypeUser(
                node, SEMIGROUP, "ConcatSemigroup", false, accumulatorType);
        DBSPVariablePath p = accumulatorType.var();
        DBSPClosureExpression post;
        if (collations.isEmpty()) {
            String convertName = "to_array";
            if (arrayType.mayBeNull)
                convertName += "N";
            post = new DBSPApplyExpression(convertName, arrayType, p).closure(p);
        } else {
            String convertName = "sort_to_array";
            if (arrayType.mayBeNull)
                convertName += "N";
            DBSPExpression comparator = CalciteToDBSPCompiler.generateComparator(
                    this.node, compressedCollations, vecElementType, false);
            DBSPVariablePath var = vecElementType.var();
            DBSPClosureExpression projector;
            Utilities.enforce(!fieldProj.isEmpty());
            if (fieldProj.size() > 1) {
                List<DBSPExpression> fields = new ArrayList<>();
                for (Integer f : fieldProj) {
                    fields.add(var.field(f).applyCloneIfNeeded());
                }
                projector = new DBSPTupleExpression(fields, elementType.mayBeNull).closure(var);
            } else {
                projector = var.field(fieldProj.get(0)).applyCloneIfNeeded().closure(var);
            }
            post = new DBSPApplyExpression(convertName, arrayType, p, comparator, projector).closure(p);
        }
        this.setResult(new NonLinearAggregate(
                node, zero, this.makeRowClosure(increment, accumulator), post, empty, semigroup));
    }

    void processBasic(SqlBasicAggFunction function) {
        // ARG_MAX(value, compared) or ARG_MIN(value, compared).
        // The first argument is the output, and has type `this.returnType`
        SqlKind kind = function.getKind();
        MinMaxAggregate.Operation operation;
        DBSPOpcode opcode;
        String semigroupName;
        switch (kind) {
            case ARG_MAX:
                opcode = DBSPOpcode.AGG_MAX1;
                operation = MinMaxAggregate.Operation.ArgMax;
                semigroupName = "MaxSemigroup";
                break;
            case ARG_MIN:
                opcode = DBSPOpcode.AGG_MIN1;
                operation = MinMaxAggregate.Operation.ArgMin;
                semigroupName = "MinSemigroup";
                break;
            default:
                throw new UnimplementedException("Aggregate function not yet implemented", node);
        }

        DBSPTupleExpression tuple = this.getAggregatedValue().to(DBSPTupleExpression.class);
        Utilities.enforce(tuple.fields != null && tuple.fields.length == 2,
                () -> "Expected 2 arguments for " + kind);
        NonLinearAggregate aggregate;
        // Must compare first on second field
        DBSPTypeTuple dataType = tuple.getTypeAsTuple();
        DBSPTypeRawTuple accumulatorType = new DBSPTypeRawTuple(
                tuple.getNode(),
                Linq.list(
                        dataType.getFieldType(1).withMayBeNull(true),
                        this.resultType));
        final DBSPExpression zero = new DBSPRawTupleExpression(
                accumulatorType.tupFields[0].none(),
                accumulatorType.tupFields[1].defaultValue());
        final DBSPExpression aggregatedValue =
            new DBSPRawTupleExpression(
                    ExpressionCompiler.expandTuple(node, tuple.fields[1]),
                    ExpressionCompiler.expandTuple(node, tuple.fields[0]));
        final DBSPVariablePath accumulator = accumulatorType.var();
        final DBSPExpression increment = this.incrementOperation(
                node, opcode, accumulatorType, accumulator, aggregatedValue, this.filterArgument());
        final DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, semigroupName, false, accumulatorType);
        var acc2 = accumulatorType.var();
        DBSPExpression value = ExpressionCompiler.expandTuple(node, acc2.field(1));
        if (dataType.getFieldType(1).mayBeNull) {
            // The compared value of the result is NULL only when all the compared values are NULL
            Utilities.enforce(this.resultType.mayBeNull);
            value = new DBSPIfExpression(node, acc2.field(0).is_null(), this.resultType.none(), value);
        }
        DBSPClosureExpression postProcessing = value.closure(acc2);

        if (this.filterArgument >= 0) {
            aggregate = new NonLinearAggregate(
                    node, zero,
                    this.makeRowClosure(increment, accumulator),
                    postProcessing,
                    this.resultType.defaultValue(),
                    semigroup);
        } else {
            aggregate = new MinMaxAggregate(
                    node, zero, this.makeRowClosure(increment, accumulator),
                    this.resultType.defaultValue(), semigroup,
                    aggregatedValue.closure(this.v), postProcessing, operation);
        }

        this.setResult(aggregate);
    }

    private DBSPExpression getAggregatedValue() {
        return Objects.requireNonNull(this.aggArgument);
    }

    private DBSPType getAggregatedValueType() {
        return this.getAggregatedValue().getType();
    }

    void setResult(IAggregate result) {
        this.result = result;
        if (!this.isWindowAggregate())
            this.result.validate();
    }

    public DBSPExpression incrementOperation(
            CalciteObject node, DBSPOpcode op,
            DBSPType type, DBSPExpression left, DBSPExpression right, @Nullable DBSPExpression filter) {
        Utilities.enforce(op.isAggregate);
        DBSPType leftType = left.getType();
        DBSPType rightType = right.getType();
        DBSPType resultType = type.withMayBeNull(leftType.mayBeNull || rightType.mayBeNull);
        Utilities.enforce(type.sameType(leftType));
        // For all types the nullability of leftType and rightType may differ.
        // For recursive types the element types of leftType and rightType may be wrong from Calcite,
        // because Calcite sometimes assumes (but not always!) that field types are always nullable.
        if (!leftType.withMayBeNull(rightType.mayBeNull).sameType(rightType)) {
            if (!rightType.is(DBSPTypeBaseType.class)) {
                // These can also be different DECIMAL types
                right = right.applyCloneIfNeeded().cast(node, leftType.withMayBeNull(rightType.mayBeNull),
                        DBSPCastExpression.CastType.SqlUnsafe);
            }
        }

        return new DBSPConditionalIncrementExpression(
                node, op, resultType, left.applyCloneIfNeeded(), right.applyCloneIfNeeded(), filter);
    }

    void processMinMax(SqlMinMaxAggFunction function) {
        DBSPOpcode opcode;
        MinMaxAggregate.Operation operation;
        String semigroupName = switch (function.getKind()) {
            case MIN -> {
                operation = MinMaxAggregate.Operation.Min;
                opcode = DBSPOpcode.AGG_MIN;
                yield "MinSemigroup";
            }
            case MAX -> {
                opcode = DBSPOpcode.AGG_MAX;
                operation = MinMaxAggregate.Operation.Max;
                yield "MaxSemigroup";
            }
            default -> throw new UnimplementedException("Aggregate function not yet implemented", node);
        };
        DBSPExpression zero = DBSPLiteral.none(this.nullableResultType);
        DBSPExpression aggregatedValue = ExpressionCompiler.expandTuple(node, this.getAggregatedValue());
        DBSPVariablePath accumulator = this.nullableResultType.var();
        DBSPExpression increment = this.incrementOperation(
                node, opcode, this.nullableResultType, accumulator, aggregatedValue, this.filterArgument());
        DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, semigroupName, false, accumulator.getType());
        // If there is a filter, do not use a MinMaxAggregate
        NonLinearAggregate aggregate;
        if (this.filterArgument >= 0)
            aggregate = new NonLinearAggregate(
                    node, zero, this.makeRowClosure(increment, accumulator), zero, semigroup);
        else
            aggregate = new MinMaxAggregate(
                    node, zero, this.makeRowClosure(increment, accumulator),
                    zero, semigroup, aggregatedValue.closure(this.v), null, operation);
        this.setResult(aggregate);
    }

    void processSingle(SqlSingleValueAggFunction function) {
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);
        // (false, null)
        DBSPExpression zero = new DBSPTupleExpression(new DBSPBoolLiteral(false), postZero);
        DBSPExpression aggregatedValue = this.getAggregatedValue();
        if (this.filterArgument >= 0) {
            throw new UnimplementedException("SINGLE aggregation function with FILTER not yet implemented", node);
        }
        DBSPTypeBool bool = DBSPTypeBool.create(false);
        DBSPVariablePath accumulator = new DBSPTypeTuple(bool, this.nullableResultType).var();
        // Single is supposed to be applied to a single value, and should return a runtime
        // error otherwise.
        DBSPExpression increment = aggregatedValue.applyCloneIfNeeded();
        if (!increment.getType().mayBeNull)
            increment = increment.some();
        DBSPExpression panic = DBSPApplyExpression.panic(this.node, bool,"More than one value in subquery");
        // accumulator = Tup2::new(if (accumulator.0 || weight > 1) { panic } else { true }, aggregatedValue)
        DBSPExpression compareWeight = new DBSPBinaryExpression(
                this.node, bool, DBSPOpcode.GT, this.compiler.weightVar, DBSPTypeWeight.INSTANCE.one());
        DBSPExpression condition = new DBSPBinaryExpression(this.node, bool,
                DBSPOpcode.OR, compareWeight, accumulator.field(0));
        DBSPExpression ifExpr = new DBSPIfExpression(this.node, condition,
                panic, new DBSPBoolLiteral(true));
        increment = new DBSPTupleExpression(ifExpr, increment);
        DBSPVariablePath postVar = increment.type.var();
        DBSPClosureExpression post = postVar.field(1).applyCloneIfNeeded().closure(postVar);

        DBSPTypeUser semigroup = new DBSPTypeUser(CalciteObject.EMPTY, SEMIGROUP, "SingleSemigroup",
                false, accumulator.getType());
        var nonLinear = new NonLinearAggregate(
                node, zero, this.makeRowClosure(increment, accumulator), post, postZero, semigroup);
        this.setResult(nonLinear);
    }

    // A few helper functions for linear versions of COUNT, SUM, AVG, STDDEV
    // v is the value accumulated

    // filter(v) && !v.is_null()
    DBSPExpression combinedFilter() {
        DBSPExpression agg = this.getAggregatedValue().is_null().not();
        DBSPExpression filter = this.filterArgument();
        if (filter == null)
            return agg;
        return ExpressionCompiler.makeBinaryExpression(
                this.node, DBSPTypeBool.create(false), DBSPOpcode.AND, filter, agg);
    }

    // if filter(v) && !v.is_null() { cast(v.field, intermediate_type) } else { 0 }
    DBSPExpression ifNotFilteredId() {
        DBSPExpression typedZero = this.partialResultType
                .withMayBeNull(false).to(IsNumericType.class).getZero();
        DBSPExpression condition = this.combinedFilter();
        return new DBSPIfExpression(
                this.node, condition,
                this.getAggregatedValue().cast(this.node, typedZero.getType(), DBSPCastExpression.CastType.SqlUnsafe),
                typedZero);
    }

    // if filter(v) && !v.is_null() { 1 } else { 0 }; type is int64
    DBSPExpression ifNotFilteredOne() {
        DBSPExpression one = new DBSPI64Literal(1);
        DBSPExpression zero = new DBSPI64Literal(0);
        DBSPExpression condition = this.combinedFilter();
        return new DBSPIfExpression(node, condition, one, zero);
    }

    void processSum(SqlSumAggFunction function) {
        DBSPExpression zero = DBSPLiteral.none(this.nullableResultType);

        if (this.linear()) {
            DBSPClosureExpression map;
            DBSPClosureExpression post;
            // map = |v| {
            //     ( if filter(v) && !v.is_null() { cast(v.field, intermediate_type) } else { 0 },
            //       if filter(v) && !v.is_null() { 1 } else { 0 },
            //       1 )}
            DBSPExpression first = this.ifNotFilteredId();
            DBSPExpression second = this.ifNotFilteredOne();
            DBSPExpression one = new DBSPI64Literal(1);
            DBSPExpression mapBody = new DBSPTupleExpression(first, second, one);
            Simplify simplify = new Simplify(this.compiler);
            mapBody = simplify.apply(mapBody).to(DBSPExpression.class);
            DBSPVariablePath postVar = mapBody.getType().var();

            // post = |x| if (x.1 != 0) { cast(Some(x.0), result_type) } else { None }
            DBSPExpression i64zero = new DBSPI64Literal(0);
            DBSPExpression postBody = new DBSPIfExpression(node,
                    ExpressionCompiler.makeBinaryExpression(node,
                            DBSPTypeBool.create(false), DBSPOpcode.NEQ, postVar.field(1), i64zero),
                    postVar.field(0).cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe), zero);
            post = postBody.closure(postVar);
            map = mapBody.closure(this.v);
            this.setResult(new LinearAggregate(node, map, post, zero));
        } else {
            DBSPExpression increment;
            DBSPExpression aggregatedValue = this.getAggregatedValue();
            DBSPVariablePath accumulator = this.partialResultType.var();

            DBSPExpression weighted = new DBSPBinaryExpression(node,
                    this.partialResultType, DBSPOpcode.MUL_WEIGHT,
                    aggregatedValue.cast(this.node, this.partialResultType, DBSPCastExpression.CastType.SqlUnsafe), this.compiler.weightVar);
            increment = this.incrementOperation(
                    node, DBSPOpcode.AGG_ADD, this.partialResultType,
                    accumulator, weighted, this.filterArgument());
            DBSPTypeUser semigroup = new DBSPTypeUser(CalciteObject.EMPTY, SEMIGROUP, "DefaultOptSemigroup",
                    false, this.partialResultType.withMayBeNull(false));
            DBSPVariablePath postVar = this.partialResultType.var();
            DBSPClosureExpression postProcess = postVar.cast(
                    this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe).closure(postVar);
            this.setResult(new NonLinearAggregate(
                    node, DBSPLiteral.none(this.partialResultType), this.makeRowClosure(increment, accumulator), postProcess, zero, semigroup));
        }
    }

    void processSumZero(SqlSumEmptyIsZeroAggFunction function) {
        DBSPExpression zero = this.resultType.to(IsNumericType.class).getZero();
        DBSPExpression increment;
        DBSPExpression aggregatedValue = this.getAggregatedValue();
        if (this.linear()) {
            DBSPClosureExpression map;
            DBSPClosureExpression post;
            // map = |v| ( if filter(v) && !v.is_null() { cast(v.field, intermediate_type) } else { 0 },
            //             1 )
            DBSPExpression first = this.ifNotFilteredId();
            DBSPExpression one = new DBSPI64Literal(1);
            DBSPExpression mapBody = new DBSPTupleExpression(first, one);

            // post = |x| cast(x.0, result_type)
            DBSPVariablePath postVar = mapBody.getType().var();
            post = postVar.field(0).cast(this.node, this.resultType, DBSPCastExpression.CastType.SqlUnsafe)
                    .closure(postVar);
            map = mapBody.closure(this.v);
            this.setResult(new LinearAggregate(this.node, map, post, zero));
        } else {
            DBSPExpression typedZero = this.partialResultType
                    .withMayBeNull(false).to(IsNumericType.class).getZero();
            DBSPVariablePath accumulator = this.partialResultType.withMayBeNull(false).var();
            DBSPExpression weighted = new DBSPBinaryExpression(
                    this.node, this.partialResultType,
                    DBSPOpcode.MUL_WEIGHT, aggregatedValue.cast(
                            this.node, this.partialResultType, DBSPCastExpression.CastType.SqlUnsafe),
                    this.compiler.weightVar);
            increment = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD_NON_NULL, accumulator.getType(),
                    accumulator, weighted, this.filterArgument());
            String semigroupName = "DefaultSemigroup";
            if (accumulator.getType().mayBeNull)
                semigroupName = "DefaultOptSemigroup";
            DBSPTypeUser semigroup = new DBSPTypeUser(this.node, SEMIGROUP, semigroupName, false,
                    accumulator.getType().withMayBeNull(false));
            DBSPVariablePath postVar = accumulator.getType().var();
            // post = |x| cast(accumulator, result_type)
            DBSPClosureExpression post = postVar.cast(this.node, this.resultType, DBSPCastExpression.CastType.SqlUnsafe)
                    .closure(postVar);
            this.setResult(new NonLinearAggregate(
                    this.node, typedZero, this.makeRowClosure(increment, accumulator), post, zero, semigroup));
        }
    }

    /** Type to which AVG converts the count before it divides the sum */
    DBSPType averageDivisorType() {
        if (this.partialResultType.is(DBSPTypeDecimal.class))
            return new DBSPTypeDecimal(this.node, DBSPTypeDecimal.MAX_PRECISION, 0, true);
        return this.partialResultType;
    }

    IAggregate doAverage(SqlAvgAggFunction function) {
        Utilities.enforce(function.getKind() == SqlKind.AVG);
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        if (this.linear()) {
            DBSPClosureExpression map;
            DBSPClosureExpression post;
            // map = |v| {
            //     ( if filter(v) && !v.is_null() { cast(v.field, intermediate_type) } else { 0 },
            //       if filter(v) && !v.is_null() { 1 } else { 0 },
            //       1 )}
            DBSPExpression first = this.ifNotFilteredId();
            DBSPExpression second = this.ifNotFilteredOne();
            DBSPExpression one = new DBSPI64Literal(1);
            DBSPExpression mapBody = new DBSPTupleExpression(first, second, one);

            // post = |x| if (x.1 != 0) { cast(Some(x.0 / cast(x.1)), result_type) } else { None }
            DBSPVariablePath postVar = mapBody.getType().var();
            DBSPExpression countCast = postVar.field(1).cast(node, this.averageDivisorType(), DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression div = ExpressionCompiler.makeBinaryExpression(node,
                    this.partialResultType, DBSPOpcode.DIV, postVar.field(0), countCast);
            DBSPExpression postBody = new DBSPIfExpression(node,
                    ExpressionCompiler.makeBinaryExpression(node,
                            DBSPTypeBool.create(false), DBSPOpcode.NEQ, postVar.field(1), new DBSPI64Literal(0)),
                    div.cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe), postZero);
            post = postBody.closure(postVar);
            map = mapBody.closure(this.v);
            return new LinearAggregate(node, map, post, postZero);
        } else {
            DBSPType aggregatedValueType = this.partialResultType;
            DBSPType intermediateResultType = aggregatedValueType.withMayBeNull(true);
            DBSPType countType = DBSPTypeInteger.getType(this.node, INT64, true);
            DBSPExpression zero = new DBSPTupleExpression(
                    DBSPLiteral.none(intermediateResultType), DBSPLiteral.none(countType));
            DBSPType pairType = zero.getType();
            DBSPExpression count, sum;
            DBSPVariablePath accumulator = pairType.var();
            final int sumIndex = 0;
            final int countIndex = 1;
            DBSPExpression countAccumulator = accumulator.field(countIndex);
            DBSPExpression sumAccumulator = accumulator.field(sumIndex);
            DBSPExpression aggregatedValue = this.getAggregatedValue().cast(
                    this.node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe);
            DBSPType intermediateResultTypeNonNull = intermediateResultType.withMayBeNull(false);
            DBSPExpression plusOne = new DBSPI64Literal(1);

            if (aggregatedValueType.mayBeNull)
                plusOne = ExpressionCompiler.makeIndicator(
                        node, countType.withMayBeNull(false), aggregatedValue);
            DBSPExpression weightedCount = new DBSPBinaryExpression(
                    node, countType.withMayBeNull(plusOne.getType().mayBeNull),
                    DBSPOpcode.MUL_WEIGHT, plusOne,
                    this.compiler.weightVar);
            count = this.incrementOperation(
                    node, DBSPOpcode.AGG_ADD, countType,
                    countAccumulator, weightedCount, this.filterArgument());
            DBSPExpression weightedSum = new DBSPBinaryExpression(
                    node, intermediateResultType, DBSPOpcode.MUL_WEIGHT,
                    aggregatedValue, this.compiler.weightVar);
            sum = this.incrementOperation(
                    node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    sumAccumulator, weightedSum, this.filterArgument());
            DBSPExpression increment = new DBSPTupleExpression(sum, count);

            DBSPVariablePath a = pairType.var();
            DBSPExpression countCast = a.field(countIndex).cast(
                    this.node, this.averageDivisorType(), DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression divide = ExpressionCompiler.makeBinaryExpression(
                    node, this.resultType, DBSPOpcode.DIV, a.field(sumIndex), countCast);
            divide = divide.cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe);
            DBSPClosureExpression post = new DBSPClosureExpression(
                    node, divide, a.asParameter());
            DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, "PairSemigroup", false,
                    intermediateResultType, countType,
                    new DBSPTypeUser(node, SEMIGROUP, "DefaultOptSemigroup", false, intermediateResultTypeNonNull),
                    new DBSPTypeUser(node, SEMIGROUP, "DefaultOptSemigroup", false, countType.withMayBeNull(false)));
            return new NonLinearAggregate(
                    node, zero, this.makeRowClosure(increment, accumulator), post, postZero, semigroup);
        }
    }

    /** An expression which computes the variance given the sum of squares, sum, and count:
     * denom = if (isSamp) { n - 1 } else { n };
     * variance = (sumSq - (sum^2 / n)) / denom
     * If sqrt is true, computes the standard deviation sqrt(max(0, variance)) instead.
     * Division uses the special operator which returns NULL when the denominator is NULL.
     * The max is used because FP computations can sometimes produce a negative result,
     * and sqrt would fail. */
    DBSPExpression variance(boolean isSamp, boolean sqrt, DBSPType intermediateResultType,
                            DBSPExpression sumSquares, DBSPExpression sum, DBSPExpression count) {
        DBSPExpression sumSquared = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.MUL,
                sum, sum);
        DBSPExpression normalized = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.DIV_NULL,
                sumSquared, count);
        DBSPExpression sub = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.SUB,
                sumSquares, normalized);

        DBSPExpression denom = isSamp ? ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.SUB,
                count, intermediateResultType.to(IsNumericType.class).getOne()) :
                count;
        DBSPExpression div = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.DIV_NULL,
                sub, denom);
        if (!sqrt)
            return div.cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe);
        // We need to call sqrt, which only works for doubles.
        DBSPType sqrtType = new DBSPTypeDouble(node, intermediateResultType.mayBeNull);
        div = div.cast(this.node, sqrtType, DBSPCastExpression.CastType.SqlUnsafe);
        // Prevent sqrt from negative values if computations are unstable
        DBSPExpression max = ExpressionCompiler.makeBinaryExpression(
                this.node, sqrtType, DBSPOpcode.MAX,
                div, sqrtType.to(IsNumericType.class).getZero());
        DBSPExpression sqrtValue = ExpressionCompiler.compilePolymorphicFunction(
                false, "sqrt", this.node, sqrtType, Linq.list(max), 1);
        return sqrtValue.cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe);
    }

    /** {@code type::default()}, with the path segments {@code type} and {@code default} */
    static DBSPExpression defaultOf(DBSPTypeUser type) {
        DBSPPath path = new DBSPPath(type.name, "default");
        return new DBSPApplyExpression(new DBSPPathExpression(DBSPTypeAny.getDefault(), path), type);
    }

    /** Variance of floating-point values: folds the values into {@code Moments}
     * (count, sum, and sum of squared deviations from the mean), which keep
     * their precision when the values are large and their deviations small.
     * The fold uses the Youngs-Cramer update, and the semigroup uses the pairwise
     * merge of Chan, Golub, and LeVeque; Postgres uses the same algorithm for DOUBLE. */
    IAggregate doFpVariance(boolean isSamp, boolean sqrt) {
        DBSPTypeUser momentsType = new DBSPTypeUser(this.node, USER, "Moments", false);
        DBSPExpression zero = defaultOf(momentsType);

        // increment = |m, v, w| if filter(v) && !v.is_null() { m.add(cast(v.field, f64), w) } else { m }
        DBSPVariablePath moments = momentsType.var();
        DBSPExpression value = this.getAggregatedValue().cast(
                this.node, new DBSPTypeDouble(this.node, false), DBSPCastExpression.CastType.SqlUnsafe);
        DBSPExpression add = new DBSPApplyMethodExpression(this.node, "add", momentsType,
                moments, value, this.compiler.weightVar);
        DBSPExpression increment = new DBSPIfExpression(
                this.node, this.combinedFilter(), add, moments.applyCloneIfNeeded());

        // post = |m| cast(sqrt(m.variance(isSamp)), result_type); sqrt only for the standard deviation
        DBSPVariablePath postVar = momentsType.var();
        DBSPType resultType = new DBSPTypeDouble(this.node, true);
        DBSPExpression result = new DBSPApplyMethodExpression(this.node, "variance", resultType,
                postVar, new DBSPBoolLiteral(isSamp));
        if (sqrt)
            result = ExpressionCompiler.compilePolymorphicFunction(
                    false, "sqrt", this.node, resultType, Linq.list(result), 1);
        DBSPClosureExpression post = result
                .cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe)
                .closure(postVar);
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        DBSPTypeUser semigroup = new DBSPTypeUser(this.node, SEMIGROUP, "MomentsSemigroup", false);
        return new NonLinearAggregate(
                this.node, zero, this.makeRowClosure(increment, moments), post, postZero, semigroup);
    }

    IAggregate doVariance(SqlAvgAggFunction function) {
        final SqlKind kind = function.getKind();
        Utilities.enforce(kind == SqlKind.STDDEV_POP || kind == SqlKind.STDDEV_SAMP ||
                kind == SqlKind.VAR_POP || kind == SqlKind.VAR_SAMP);
        final boolean isSamp = kind == SqlKind.STDDEV_SAMP || kind == SqlKind.VAR_SAMP;
        // The standard deviation is the square root of the variance
        final boolean sqrt = kind == SqlKind.STDDEV_POP || kind == SqlKind.STDDEV_SAMP;
        final DBSPType aggregatedValueType = this.getAggregatedValueType();
        final DBSPType intermediateResultType = this.partialResultType.withMayBeNull(true);
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        if (this.linear()) {
            // map = |v| {
            //     ( if filter(v) && !v.is_null() { cast(v.field, intermediate_type) * cast(v.field, intermediate_type) } else { 0 },
            //       if filter(v) && !v.is_null() { cast(v.field, intermediate_type) } else { 0 },
            //       if filter(v) && !v.is_null() { 1 } else { 0 },
            //       1 )}
            DBSPExpression typedZero = this.partialResultType
                    .withMayBeNull(false).to(IsNumericType.class).getZero();

            DBSPExpression condition = this.combinedFilter();
            DBSPExpression cast = this.getAggregatedValue().cast(
                    this.node, typedZero.getType(), DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression sq = ExpressionCompiler.makeBinaryExpression(
                    this.node, typedZero.getType(), DBSPOpcode.MUL, cast, cast);
            DBSPExpression first = new DBSPIfExpression(this.node, condition, sq, typedZero);

            DBSPExpression second = this.ifNotFilteredId();
            DBSPExpression third = this.ifNotFilteredOne();
            DBSPExpression one = new DBSPI64Literal(1);
            DBSPExpression mapBody = new DBSPTupleExpression(first, second, third, one);

            DBSPVariablePath postVar = mapBody.getType().var();
            DBSPExpression postBody = this.variance(isSamp, sqrt, intermediateResultType,
                    postVar.field(0), postVar.field(1),
                    postVar.field(2).cast(node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe));

            DBSPClosureExpression post = postBody.closure(postVar);
            DBSPClosureExpression map = mapBody.closure(this.v);
            return new LinearAggregate(node, map, post, postZero);
        } else if (this.fp()) {
            return this.doFpVariance(isSamp, sqrt);
        } else {
            // Compute 3 sums: Sum(value^2), Sum(value), Count(value)
            DBSPExpression zero = new DBSPTupleExpression(
                    DBSPLiteral.none(intermediateResultType),
                    DBSPLiteral.none(intermediateResultType),
                    DBSPLiteral.none(intermediateResultType));
            DBSPType tripleType = zero.getType();
            DBSPExpression count, sum, sumSquares;
            DBSPVariablePath accumulator = tripleType.var();
            final int sumIndex = 0;
            final int countIndex = 1;
            final int sumSquaresIndex = 2;
            DBSPExpression countAccumulator = accumulator.field(countIndex);
            DBSPExpression sumAccumulator = accumulator.field(sumIndex);
            DBSPExpression sumSquaresAccumulator = accumulator.field(sumSquaresIndex);

            DBSPExpression aggregatedValue = this.getAggregatedValue().cast(
                    this.node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe);
            DBSPType intermediateResultTypeNonNull = intermediateResultType.withMayBeNull(false);
            DBSPExpression plusOne = intermediateResultTypeNonNull.to(IsNumericType.class).getOne();

            if (aggregatedValueType.mayBeNull)
                plusOne = ExpressionCompiler.makeIndicator(this.node, intermediateResultTypeNonNull, aggregatedValue);
            DBSPExpression weightedCount = new DBSPBinaryExpression(
                    this.node, intermediateResultType.withMayBeNull(plusOne.getType().mayBeNull),
                    DBSPOpcode.MUL_WEIGHT, plusOne,
                    this.compiler.weightVar);
            count = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    countAccumulator, weightedCount, this.filterArgument());

            DBSPExpression weightedElement = new DBSPBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.MUL_WEIGHT,
                    aggregatedValue, this.compiler.weightVar);
            sum = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    sumAccumulator, weightedElement, this.filterArgument());

            DBSPExpression weightedSq = ExpressionCompiler.makeBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.MUL,
                    aggregatedValue, weightedElement);
            sumSquares = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD,
                    intermediateResultType, sumSquaresAccumulator, weightedSq,
                    this.filterArgument());
            DBSPExpression increment = new DBSPTupleExpression(sum, count, sumSquares);

            DBSPVariablePath a = tripleType.var();
            DBSPExpression postBody = this.variance(
                    isSamp, sqrt, intermediateResultType, a.field(sumSquaresIndex), a.field(sumIndex), a.field(countIndex));
            DBSPClosureExpression post = new DBSPClosureExpression(node, postBody, a.asParameter());
            DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, "TripleSemigroup", false,
                    intermediateResultType, intermediateResultType, intermediateResultType,
                    new DBSPTypeUser(this.node, SEMIGROUP, "DefaultOptSemigroup",
                            false, intermediateResultTypeNonNull),
                    new DBSPTypeUser(this.node, SEMIGROUP, "DefaultOptSemigroup",
                            false, intermediateResultTypeNonNull),
                    new DBSPTypeUser(this.node, SEMIGROUP, "DefaultOptSemigroup",
                            false, intermediateResultTypeNonNull));
            return new NonLinearAggregate(
                    this.node, zero, this.makeRowClosure(increment, accumulator), post, postZero, semigroup);
        }
    }

    void processAvg(SqlAvgAggFunction function) {
        IAggregate implementation = switch (function.getKind()) {
            case AVG -> this.doAverage(function);
            case STDDEV_POP, STDDEV_SAMP, VAR_POP, VAR_SAMP -> this.doVariance(function);
            default -> throw new UnimplementedException("Statistical aggregate function not yet implemented", 172, node);
        };
        this.setResult(implementation);
    }

    /** An expression which computes a covariance-family aggregate from
     * sum(a*b), sum(a), sum(b), and the count of aggregated rows.
     * All aggregates take the arguments (y, x), where y is the dependent
     * variable and x the independent variable, and use only the rows where
     * both are non-NULL:
     * <pre>
     * numerator       = sumAB - (sumA * sumB / n)
     * COVAR_POP(y, x) = numerator / n        with a = y, b = x
     * COVAR_SAMP(y, x)= numerator / (n - 1)  with a = y, b = x
     * REGR_SXX(y, x)  = numerator            with a = b = x, the sum of squares
     *                                        of deviations of the independent
     *                                        variable, n * VAR_POP(x)
     * REGR_SYY(y, x)  = numerator            with a = b = y, the sum of squares
     *                                        of deviations of the dependent
     *                                        variable, n * VAR_POP(y)
     * </pre>
     * Division uses DIV_NULL. */
    DBSPExpression covariance(SqlKind kind, DBSPType intermediateResultType,
                              DBSPExpression sumAB, DBSPExpression sumA,
                              DBSPExpression sumB, DBSPExpression count) {
        DBSPExpression crossSum = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.MUL,
                sumA, sumB);
        DBSPExpression normalized = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.DIV_NULL,
                crossSum, count);
        DBSPExpression numerator = ExpressionCompiler.makeBinaryExpression(
                this.node, intermediateResultType, DBSPOpcode.SUB,
                sumAB, normalized);

        final DBSPExpression result;
        if (kind == SqlKind.REGR_SXX || kind == SqlKind.REGR_SYY) {
            result = numerator;
        } else {
            DBSPExpression denom = kind == SqlKind.COVAR_SAMP ?
                    ExpressionCompiler.makeBinaryExpression(
                            this.node, intermediateResultType, DBSPOpcode.SUB,
                            count, intermediateResultType.to(IsNumericType.class).getOne()) :
                    count;
            result = ExpressionCompiler.makeBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.DIV_NULL,
                    numerator, denom);
        }
        return result.cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe);
    }

    /** COVAR_POP, COVAR_SAMP, REGR_SXX, and REGR_SYY of floating-point values: folds the
     * pairs (a, b) into {@code CoMoments} (count, sum of a, sum of b, and co-moment, the sum of
     * (a - mean of a) * (b - mean of b)), with the algorithm of {@link #doFpVariance}.
     *
     * @param condition Rows that satisfy this condition are aggregated. */
    IAggregate doFpCovariance(SqlKind kind, DBSPExpression a, DBSPExpression b, DBSPExpression condition) {
        DBSPTypeUser coMomentsType = new DBSPTypeUser(this.node, USER, "CoMoments", false);
        DBSPExpression zero = defaultOf(coMomentsType);

        // increment = |m, v, w| if condition { m.add(cast(a, f64), cast(b, f64), w) } else { m }
        DBSPType doubleType = new DBSPTypeDouble(this.node, false);
        DBSPVariablePath coMoments = coMomentsType.var();
        DBSPExpression add = new DBSPApplyMethodExpression(this.node, "add", coMomentsType, coMoments,
                a.cast(this.node, doubleType, DBSPCastExpression.CastType.SqlUnsafe),
                b.cast(this.node, doubleType, DBSPCastExpression.CastType.SqlUnsafe),
                this.compiler.weightVar);
        DBSPExpression increment = new DBSPIfExpression(
                this.node, condition, add, coMoments.applyCloneIfNeeded());

        // post = |m| cast(m.covariance(kind == COVAR_SAMP), result_type) for COVAR_POP and COVAR_SAMP;
        // post = |m| cast(m.sum_of_products(), result_type) for REGR_SXX and REGR_SYY
        DBSPVariablePath postVar = coMomentsType.var();
        DBSPType resultType = doubleType.withMayBeNull(true);
        DBSPExpression result = (kind == SqlKind.COVAR_POP || kind == SqlKind.COVAR_SAMP) ?
                new DBSPApplyMethodExpression(this.node, "covariance", resultType,
                        postVar, new DBSPBoolLiteral(kind == SqlKind.COVAR_SAMP)) :
                new DBSPApplyMethodExpression(this.node, "sum_of_products", resultType, postVar);
        DBSPClosureExpression post = result
                .cast(this.node, this.nullableResultType, DBSPCastExpression.CastType.SqlUnsafe)
                .closure(postVar);
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        DBSPTypeUser semigroup = new DBSPTypeUser(this.node, SEMIGROUP, "CoMomentsSemigroup", false);
        return new NonLinearAggregate(
                this.node, zero, this.makeRowClosure(increment, coMoments), post, postZero, semigroup);
    }

    /** Implements COVAR_POP, COVAR_SAMP, REGR_SXX, and REGR_SYY.
     * All of them aggregate only rows where both arguments are non-NULL. */
    IAggregate doCovariance(SqlCovarAggFunction function) {
        final SqlKind kind = function.getKind();
        final DBSPType intermediateResultType = this.partialResultType.withMayBeNull(true);
        final DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);

        DBSPTupleExpression arguments = this.getAggregatedValue().to(DBSPTupleExpression.class);
        Utilities.enforce(arguments.fields != null && arguments.fields.length == 2,
                () -> "Expected 2 arguments for " + kind);
        // In FUNC(y, x) the summed values are: y, x for COVAR;
        // x, x for REGR_SXX; y, y for REGR_SYY.
        final DBSPExpression y = arguments.fields[0];
        final DBSPExpression x = arguments.fields[1];
        final DBSPExpression a = kind == SqlKind.REGR_SXX ? x : y;
        final DBSPExpression b = kind == SqlKind.REGR_SYY ? y : x;
        final DBSPExpression bothNonNull = ExpressionCompiler.makeBinaryExpression(
                this.node, DBSPTypeBool.create(false), DBSPOpcode.AND,
                y.is_null().not(), x.is_null().not());
        // filter(v) && both_non_null(v)
        DBSPExpression condition = bothNonNull;
        DBSPExpression filter = this.filterArgument();
        if (filter != null)
            condition = ExpressionCompiler.makeBinaryExpression(
                    this.node, DBSPTypeBool.create(false), DBSPOpcode.AND, filter, condition);

        if (this.linear()) {
            // map = |v| {
            //     ( if filter(v) && both_non_null(v) { cast(a) * cast(b) } else { 0 },
            //       if filter(v) && both_non_null(v) { cast(a) } else { 0 },
            //       if filter(v) && both_non_null(v) { cast(b) } else { 0 },
            //       if filter(v) && both_non_null(v) { 1 } else { 0 },
            //       1 )}
            DBSPExpression typedZero = this.partialResultType
                    .withMayBeNull(false).to(IsNumericType.class).getZero();

            DBSPExpression castA = a.cast(
                    this.node, typedZero.getType(), DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression castB = b.cast(
                    this.node, typedZero.getType(), DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression product = ExpressionCompiler.makeBinaryExpression(
                    this.node, typedZero.getType(), DBSPOpcode.MUL, castA, castB);
            DBSPExpression first = new DBSPIfExpression(this.node, condition, product, typedZero);
            DBSPExpression second = new DBSPIfExpression(this.node, condition, castA, typedZero);
            DBSPExpression third = new DBSPIfExpression(this.node, condition, castB, typedZero);
            DBSPExpression fourth = new DBSPIfExpression(this.node, condition,
                    new DBSPI64Literal(1), new DBSPI64Literal(0));
            DBSPExpression mapBody = new DBSPTupleExpression(
                    first, second, third, fourth, new DBSPI64Literal(1));

            DBSPVariablePath postVar = mapBody.getType().var();
            DBSPExpression postBody = this.covariance(kind, intermediateResultType,
                    postVar.field(0), postVar.field(1), postVar.field(2),
                    postVar.field(3).cast(node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe));
            DBSPClosureExpression post = postBody.closure(postVar);
            DBSPClosureExpression map = mapBody.closure(this.v);
            return new LinearAggregate(node, map, post, postZero);
        } else if (this.fp()) {
            return this.doFpCovariance(kind, a, b, condition);
        } else {
            // Compute 4 sums: Sum(a*b), Sum(a), Sum(b), Count of rows with both non-NULL
            DBSPExpression zero = new DBSPTupleExpression(
                    DBSPLiteral.none(intermediateResultType),
                    DBSPLiteral.none(intermediateResultType),
                    DBSPLiteral.none(intermediateResultType),
                    DBSPLiteral.none(intermediateResultType));
            DBSPType quadType = zero.getType();
            DBSPVariablePath accumulator = quadType.var();
            final int sumABIndex = 0;
            final int sumAIndex = 1;
            final int sumBIndex = 2;
            final int countIndex = 3;

            DBSPType intermediateResultTypeNonNull = intermediateResultType.withMayBeNull(false);
            // Values are masked with NULL when the other argument is NULL,
            // so that AGG_ADD skips such rows.
            DBSPExpression castA = a.cast(
                    this.node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression castB = b.cast(
                    this.node, intermediateResultType, DBSPCastExpression.CastType.SqlUnsafe);
            DBSPExpression maskedA = new DBSPIfExpression(this.node, bothNonNull,
                    castA, DBSPLiteral.none(intermediateResultType));
            DBSPExpression maskedB = new DBSPIfExpression(this.node, bothNonNull,
                    castB, DBSPLiteral.none(intermediateResultType));

            // The indicator of the argument tuple is 1 only when both fields are non-NULL
            DBSPExpression plusOne = ExpressionCompiler.makeIndicator(
                    this.node, intermediateResultTypeNonNull, this.getAggregatedValue());
            DBSPExpression weightedCount = new DBSPBinaryExpression(
                    this.node, intermediateResultType.withMayBeNull(plusOne.getType().mayBeNull),
                    DBSPOpcode.MUL_WEIGHT, plusOne, this.compiler.weightVar);
            DBSPExpression count = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    accumulator.field(countIndex), weightedCount, this.filterArgument());

            DBSPExpression weightedA = new DBSPBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.MUL_WEIGHT,
                    maskedA, this.compiler.weightVar);
            DBSPExpression sumA = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    accumulator.field(sumAIndex), weightedA, this.filterArgument());

            DBSPExpression weightedB = new DBSPBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.MUL_WEIGHT,
                    maskedB, this.compiler.weightVar);
            DBSPExpression sumB = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    accumulator.field(sumBIndex), weightedB, this.filterArgument());

            // a * (b * weight)
            DBSPExpression weightedAB = ExpressionCompiler.makeBinaryExpression(
                    this.node, intermediateResultType, DBSPOpcode.MUL,
                    maskedA, weightedB);
            DBSPExpression sumAB = this.incrementOperation(
                    this.node, DBSPOpcode.AGG_ADD, intermediateResultType,
                    accumulator.field(sumABIndex), weightedAB, this.filterArgument());

            DBSPExpression increment = new DBSPTupleExpression(sumAB, sumA, sumB, count);

            DBSPVariablePath q = quadType.var();
            DBSPExpression postBody = this.covariance(kind, intermediateResultType,
                    q.field(sumABIndex), q.field(sumAIndex), q.field(sumBIndex), q.field(countIndex));
            DBSPClosureExpression post = new DBSPClosureExpression(node, postBody, q.asParameter());
            DBSPTypeUser optSemigroup = new DBSPTypeUser(this.node, SEMIGROUP, "DefaultOptSemigroup",
                    false, intermediateResultTypeNonNull);
            DBSPTypeUser semigroup = new DBSPTypeUser(node, SEMIGROUP, "QuadSemigroup", false,
                    intermediateResultType, intermediateResultType,
                    intermediateResultType, intermediateResultType,
                    optSemigroup, optSemigroup, optSemigroup, optSemigroup);
            return new NonLinearAggregate(
                    this.node, zero, this.makeRowClosure(increment, accumulator), post, postZero, semigroup);
        }
    }

    void processCovar(SqlCovarAggFunction function) {
        // REGR_COUNT is a SqlCountAggFunction, handled by processCount
        IAggregate implementation = switch (function.getKind()) {
            case COVAR_POP, COVAR_SAMP, REGR_SXX, REGR_SYY -> this.doCovariance(function);
            default -> throw new UnimplementedException("Statistical aggregate function not yet implemented", 172, node);
        };
        this.setResult(implementation);
    }

    // user-defined aggregates
    void processUDA(SqlUserDefinedAggregationFunction function) {
        ProgramIdentifier name = new ProgramIdentifier(function.getName());
        var aggregate = this.compiler.getCustomFunctions().getAggregate(name);
        if (aggregate == null)
            throw new CompilationError("Aggregate " + name.singleQuote() + " is unknown", node);
        IAggregate implementation;
        DBSPExpression postZero = DBSPLiteral.none(this.nullableResultType);
        if (function.isLinear()) {
            String mapFunctionName = LinearAggregate.userDefinedMapFunctionName(function.getName());
            String postFunctionName = LinearAggregate.userDefinedPostFunctionName(function.getName());
            DBSPType innerAccumType = LinearAggregate.userAccumulatorType(this.node, function.getName());
            DBSPTypeInteger i64 = DBSPTypeInteger.getType(this.node, INT64, false);
            DBSPType accumulatorType = new DBSPTypeTuple(innerAccumType, i64, i64);

            DBSPExpression isNull = this.getAggregatedValue().is_null();
            DBSPPath path = new DBSPPath(LinearAggregate.userDefinedAccumulatorTypeName(function.getName()), "zero");
            DBSPExpression accumulatorZero = new DBSPApplyExpression(new DBSPPathExpression(DBSPTypeAny.getDefault(), path), innerAccumType);
            DBSPExpression unwrappedAggregated = this.getAggregatedValue()
                    .unwrapIfNullable(this.node, "Aggregated value should not be NULL");
            DBSPExpression callMap =
                    new DBSPTupleExpression(
                            new DBSPIfExpression(this.node, isNull, accumulatorZero,
                                new DBSPApplyExpression(this.node, mapFunctionName, innerAccumType, unwrappedAggregated)),
                            new DBSPIfExpression(this.node, isNull, i64.getZero(), i64.getOne()),
                            i64.getOne());
            DBSPVariablePath postVar = accumulatorType.var();
            DBSPExpression callPost = new DBSPApplyExpression(
                    this.node, postFunctionName, this.resultType.withMayBeNull(false), postVar.field(0).applyClone()).some();
            DBSPExpression compare = new DBSPBinaryExpression(
                    this.node, DBSPTypeBool.create(false), DBSPOpcode.EQ, postVar.field(1), i64.getZero());
            DBSPExpression condition = new DBSPIfExpression(this.node, compare, postZero, callPost);
            implementation = new LinearAggregate(this.node, callMap.closure(this.v), condition.closure(postVar), postZero);
        } else {
            // TODO
            throw new UnimplementedException();
        }

        this.setResult(implementation);
    }

    public IAggregate compile() {
        boolean success =
                this.process(this.aggFunction, SqlCountAggFunction.class, this::processCount) ||
                this.process(this.aggFunction, SqlArrayAggFunction.class, this::processArrayAgg) ||
                this.process(this.aggFunction, SqlBasicAggFunction.class, this::processBasic) || // arg_max, arg_min
                this.process(this.aggFunction, SqlMinMaxAggFunction.class, this::processMinMax) ||
                this.process(this.aggFunction, SqlSumAggFunction.class, this::processSum) ||
                this.process(this.aggFunction, SqlSumEmptyIsZeroAggFunction.class, this::processSumZero) ||
                this.process(this.aggFunction, SqlAvgAggFunction.class, this::processAvg) || // handles stddev too
                this.process(this.aggFunction, SqlCovarAggFunction.class, this::processCovar) ||
                this.process(this.aggFunction, SqlBitOpAggFunction.class, this::processBitOp) ||
                this.process(this.aggFunction, SqlSingleValueAggFunction.class, this::processSingle) ||
                this.process(this.aggFunction, SqlAbstractGroupFunction.class, this::processGrouping) ||
                this.process(this.aggFunction, SqlUserDefinedAggregationFunction.class, this::processUDA);
        if (!success || this.result == null)
            throw new UnimplementedException("Aggregate function " + this.aggFunction + " not yet implemented", 172,
                    CalciteObject.create(this.aggregateNode, this.call));
        return this.result;
    }

    @Override
    public DBSPCompiler compiler() {
        return this.compiler;
    }
}
