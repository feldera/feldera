package org.dbsp.sqlCompiler.compiler.frontend.aggregates;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rex.RexWindowBound;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.circuit.annotation.NoChain;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.CalciteToDBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.TypeCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Simplify;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.IsNumericLiteral;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregateList;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnsignedUnwrapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnsignedWrapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.DBSPWindowBoundExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPU32Literal;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.IHasZero;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;
import org.dbsp.sqlCompiler.ir.type.IsTimeRelatedType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeLongInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeShortInterval;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTime;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestamp;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUuid;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeTimestampTz;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

import static org.dbsp.sqlCompiler.ir.type.DBSPTypeCode.*;

/** Implements a window aggregate with a RANGE */
public class RangeAggregates extends WindowAggregates {
    final int orderColumnIndex;
    final RelFieldCollation collation;

    protected RangeAggregates(CalciteToDBSPCompiler compiler, Window window, Window.Group group, int windowFieldIndex) {
        super(compiler, window, group, windowFieldIndex);

        CalciteObject object = CalciteObject.create(group.aggCalls.get(0).pos);
        List<RelFieldCollation> orderKeys = this.group.orderKeys.getFieldCollations();
        if (group.isRows)
            throw new UnimplementedException("Window aggregates with ROWS", 457, object);
        if (orderKeys.isEmpty())
            throw new CompilationError("Missing ORDER BY in OVER", object);
        if (orderKeys.size() > 1)
            throw new UnimplementedException("ORDER BY in OVER requires exactly 1 column", 457, object);
        if (group.exclude != RexWindowExclusion.EXCLUDE_NO_OTHER)
            throw new UnimplementedException("EXCLUDE BY in OVER", 457, object);

        this.collation = orderKeys.get(0);
        this.orderColumnIndex = this.collation.getFieldIndex();
    }

    String intervalConversionFunction(CalciteObject node, DBSPType unsignedType, DBSPType sortType, DBSPType deltaType) {
        if (deltaType.is(DBSPTypeLongInterval.class)) {
            throw new UnsupportedException("""
                    Currently the compiler only supports constant OVER window bounds.
                    Intervals such as 'INTERVAL 1 MONTH' or 'INTERVAL 1 YEAR' are not constant.
                    Can you rephrase the query using an interval such as 'INTERVAL 30 DAYS' instead?""", node);
        }

        // we ignore nullability because window bounds are constants and cannot be null
        // BEWARE: this function name structure is hardwired in the waterline analysis
        // NOTE: This function requires the arguments to be positive
        return "to_bound_" +
                deltaType.withMayBeNull(false).to(DBSPTypeBaseType.class).shortName() + "_" +
                sortType.withMayBeNull(false).to(DBSPTypeBaseType.class).shortName() + "_" +
                unsignedType.baseTypeWithSuffix();
    }

    DBSPWindowBoundExpression compileWindowBound(
            RexWindowBound bound, DBSPType originalSortType,
            DBSPType unsignedType, @Nullable DBSPClosureExpression convertToSigned,
            ExpressionCompiler eComp) {
        CalciteObject node = CalciteObject.create(this.window);
        IsNumericType numType = unsignedType.as(IsNumericType.class);
        if (numType == null) {
            throw new UnimplementedException("Currently windows must use integer values, so "
                    + unsignedType + " is not legal", 457, node);
        }
        DBSPExpression numericBound;
        if (bound.isUnbounded())
            numericBound = numType.getMaxValue();
        else if (bound.isCurrentRow())
            numericBound = numType.getZero();
        else {
            DBSPExpression value = eComp.compile(Objects.requireNonNull(bound.getOffset()));
            Simplify simplify = new Simplify(this.compiler.compiler());
            IDBSPInnerNode simplified = simplify.apply(value);
            if (!simplified.is(DBSPLiteral.class)) {
                throw new UnsupportedException("Currently window bounds must be constant values: " +
                        simplified, node);
            }
            DBSPLiteral literal = simplified.to(DBSPLiteral.class);
            if (literal.isNull()) {
                throw new CompilationError("Window bound must not be NULL", node);
            }
            if (literal.getType().to(IHasZero.class).isZero(literal)) {
                // A zero offset is the current row
                return new DBSPWindowBoundExpression(node, false, numType.getZero());
            }
            if (!literal.to(IsNumericLiteral.class).gt0()) {
                throw new UnsupportedException("Window bounds must not be negative: " + literal.toSqlString(), node);
            }
            numericBound = value.cast(node, originalSortType, DBSPCastExpression.CastType.SqlUnsafe);
            if (literal.getType().is(IsTimeRelatedType.class)) {
                String intervalConversion = intervalConversionFunction(node, unsignedType, originalSortType, literal.getType());
                numericBound = new DBSPApplyExpression(intervalConversion, unsignedType, literal.borrow());
            } else {
                if (convertToSigned != null)
                    numericBound = convertToSigned.call(numericBound).reduce(eComp.compiler());
                numericBound = numericBound.cast(node, unsignedType, DBSPCastExpression.CastType.SqlUnsafe);
            }
        }
        return new DBSPWindowBoundExpression(node, bound.isPreceding(), numericBound);
    }

    @Override
    public DBSPSimpleOperator implement(DBSPSimpleOperator input, DBSPSimpleOperator lastOperator,
                                        @Nullable List<Integer> previousPartitionKeys, boolean isLast) {
        // The final result is accumulated using join operators, which just keep adding columns to
        // the "lastOperator".
        List<RelFieldCollation> orderKeys = this.group.orderKeys.getFieldCollations();
        if (orderKeys.isEmpty())
            throw new CompilationError("Missing ORDER BY in OVER", this.node);
        if (orderKeys.size() > 1)
            throw new UnimplementedException("ORDER BY in OVER requires exactly 1 column", 457, this.node);

        final DBSPExpression originalOrderField = this.inputRowRefVar.deref().field(orderColumnIndex);
        // Original type that sorting is performed on
        final DBSPType originalSortType = originalOrderField.getType();
        final DBSPType sortType;
        final DBSPType unsignedSortType;
        final DBSPSimpleOperator mapIndex;
        final boolean ascending = CalciteToDBSPCompiler.ascending(this.collation);
        final boolean nullsLast = CalciteToDBSPCompiler.nullsLast(this.collation);
        final DBSPType partitionType;
        final DBSPType partitionAndRowType;
        final DBSPTypeTuple lastTupleType = lastOperator.getOutputZSetElementType().to(DBSPTypeTuple.class);
        // For Decimal and floating point this function converts the value to a signed integer.
        @Nullable
        DBSPClosureExpression convertToSigned = null;

        {
            DBSPTupleExpression partitionKeys = this.partitionKeys();
            partitionType = partitionKeys.getType();
            DBSPVariablePath var = originalSortType.var();
            if (originalSortType.is(DBSPTypeDecimal.class)) {
                // Scale decimal to make it an integer by multiplying with 10^scale
                DBSPTypeDecimal dec = originalSortType.to(DBSPTypeDecimal.class);
                DBSPTypeCode code = DBSPTypeInteger.smallestInteger(dec.precision);
                if (code != null) {
                    sortType = DBSPTypeInteger.getType(this.node, code, dec.mayBeNull);
                    final DBSPType i128 = DBSPTypeInteger.getType(this.node, INT128, dec.mayBeNull);
                    // This is a function in sqllib.
                    final var toI128 = new DBSPUnaryExpression(
                            this.node, i128, DBSPOpcode.DECIMAL_TO_INTEGER, var);
                    // Not all 128 bits are used -- this cast will be lossless
                    convertToSigned = toI128.cast(
                            CalciteObject.EMPTY, sortType, DBSPCastExpression.CastType.SqlUnsafe).closure(var);
                } else {
                    sortType = null;
                }
            } else if (originalSortType.is(DBSPTypeShortInterval.class)) {
                sortType = DBSPTypeInteger.getType(node, INT64, originalSortType.mayBeNull);
                convertToSigned = new DBSPUnaryExpression(
                        this.node, sortType, DBSPOpcode.SHORT_INTERVAL_TO_INTEGER, var).closure(var);
            } else if (originalSortType.is(DBSPTypeLongInterval.class)) {
                sortType = DBSPTypeInteger.getType(node, INT32, originalSortType.mayBeNull);
                convertToSigned = new DBSPUnaryExpression(
                        this.node, sortType, DBSPOpcode.LONG_INTERVAL_TO_INTEGER, var).closure(var);
            } else if (originalSortType.is(DBSPTypeUuid.class)) {
                if (originalSortType.mayBeNull) {
                    // This is 128 bits, but we need one more to represent the NULL value.
                    throw new UnimplementedException("OVER currently cannot sort on columns with type UUID NULL. Can you convert the type to UUID NOT NULL?", 457, node);
                }
                sortType = DBSPTypeInteger.getType(node, UINT128, originalSortType.mayBeNull);
                convertToSigned = new DBSPUnaryExpression(
                        this.node, sortType, DBSPOpcode.UUID_TO_INTEGER, var.applyClone()).closure(var);
            } else if (originalSortType.is(DBSPTypeBool.class)) {
                sortType = DBSPTypeInteger.getType(node, INT8, originalSortType.mayBeNull);
                convertToSigned = new DBSPUnaryExpression(
                        this.node, sortType, DBSPOpcode.BOOL_TO_INTEGER, var.applyClone()).closure(var);
            } else if (originalSortType.is(DBSPTypeBinary.class)) {
                DBSPTypeBinary bin = originalSortType.to(DBSPTypeBinary.class);
                if (bin.fixed && bin.precision <= (16 / (bin.mayBeNull ? 2 : 1))) {
                    if (bin.mayBeNull) {
                        sortType = DBSPTypeInteger.getType(node, UINT64, originalSortType.mayBeNull);
                        convertToSigned = new DBSPUnaryExpression(
                                this.node, sortType, DBSPOpcode.BINARY_TO_U64, var.applyClone()).closure(var);
                    } else {
                        sortType = DBSPTypeInteger.getType(node, UINT128, originalSortType.mayBeNull);
                        convertToSigned = new DBSPUnaryExpression(
                                this.node, sortType, DBSPOpcode.BINARY_TO_U128, var.applyClone()).closure(var);
                    }
                } else {
                    sortType = originalSortType;
                }
            } else {
                sortType = originalSortType;
            }

            if (sortType == null ||
                    !sortType.is(DBSPTypeInteger.class) &&
                    !sortType.is(DBSPTypeTimestamp.class) &&
                    !sortType.is(DBSPTypeTimestampTz.class) &&
                    !sortType.is(DBSPTypeDate.class) &&
                    !sortType.is(DBSPTypeTime.class) &&
                    !sortType.is(DBSPTypeShortInterval.class))
                throw new UnimplementedException("OVER currently cannot sort on columns with type "
                        + Utilities.singleQuote(originalSortType.asSqlString()), 457, node);

            final DBSPExpression converted;
            if (convertToSigned != null)
                converted = convertToSigned.call(originalOrderField).reduce(this.compiler.compiler());
            else
                converted = originalOrderField;
            // The DBSP rolling aggregate requires the order field to be unsigned.
            DBSPExpression orderField = new DBSPUnsignedWrapExpression(
                    this.node, converted, ascending, nullsLast);
            unsignedSortType = orderField.getType();

            // Map each row to an expression of the form: |t| (order, Tup2(partition, (*t).clone()))
            DBSPExpression partitionAndRow = new DBSPTupleExpression(
                    partitionKeys, inputRowRefVar.deref().applyClone());
            partitionAndRowType = partitionAndRow.getType();
            DBSPExpression indexExpr = new DBSPRawTupleExpression(orderField, partitionAndRow);
            DBSPClosureExpression indexClosure = indexExpr.closure(inputRowRefVar);
            mapIndex = new DBSPMapIndexOperator(this.node, indexClosure,
                    TypeCompiler.makeIndexedZSet(orderField.getType(), partitionAndRow.getType()), input.outputPort());
            this.compiler.addOperator(mapIndex);
        }

        DBSPSimpleOperator windowAgg;
        DBSPTypeTuple aggResultType;
        DBSPExpression emptySetResult;
        {
            // Compute the window aggregate

            // This operator is always incremental, so create the non-incremental version
            // of it by adding a Differentiator and an Integrator around it.
            DBSPDifferentiateOperator diff = new DBSPDifferentiateOperator(node, mapIndex.outputPort());
            this.compiler.addOperator(diff);

            // Create window description
            DBSPWindowBoundExpression lb = this.compileWindowBound(
                    group.lowerBound, originalSortType, unsignedSortType, convertToSigned, eComp);
            DBSPWindowBoundExpression ub = this.compileWindowBound(
                    group.upperBound, originalSortType, unsignedSortType, convertToSigned, eComp);

            List<DBSPType> types = Linq.map(
                    this.aggregateCalls,
                    c -> this.compiler.convertType(this.node.getPositionRange(), c.type, false));
            DBSPTypeTuple tuple = new DBSPTypeTuple(types);
            DBSPAggregateList list = this.compiler.createAggregates(this.compiler.compiler(),
                    this.window, this.aggregateCalls, this.window.constants, tuple, this.inputRowType, 0,
                    ImmutableBitSet.of(), false);

            // This function is always the same: |Tup2(x, y)| (x, y)
            DBSPVariablePath pr = new DBSPVariablePath(partitionAndRowType.ref());
            DBSPClosureExpression partitioningFunction =
                    new DBSPRawTupleExpression(
                            pr.deref().field(0).applyCloneIfNeeded(),
                            pr.deref().field(1).applyCloneIfNeeded())
                            .closure(pr);

            aggResultType = list.getEmptySetResultType().to(DBSPTypeTuple.class);
            emptySetResult = list.getEmptySetResult();
            // Prepare a type that will make the operator following the window aggregate happy
            // (that operator is a map_index).  Currently, the compiler cannot represent
            // exactly the output type of the WindowAggregateOperator, so it lies about the actual type.
            DBSPTypeIndexedZSet windowOutputType =
                    TypeCompiler.makeIndexedZSet(partitionType,
                            new DBSPTypeTuple(
                                    unsignedSortType,
                                    aggResultType.withMayBeNull(true)));

            // Compute aggregates for the window
            windowAgg = new DBSPPartitionedRollingAggregateOperator(
                    node, partitioningFunction, null, list,
                    lb, ub, windowOutputType, diff.outputPort());
            this.compiler.addOperator(windowAgg);
        }

        DBSPMapIndexOperator index;
        {
            // Index the produced result
            // map_index(|(key_ts_agg)| (
            //         Tup2::new(key_ts_agg.0.0,
            //                   UnsignedWrappers::to_signed::<i32, i32, i64, u64>(key_ts_agg.1.0, true, true)),
            //         coalesce(key_ts_agg.1.1, Some(emptySetResult)).unwrap() ))
            DBSPVariablePath var = new DBSPVariablePath("key_ts_agg",
                    new DBSPTypeRawTuple(
                            partitionType.ref(),
                            new DBSPTypeTuple(
                                    unsignedSortType,  // not the sortType, but the wrapper type around it
                                    aggResultType.withMayBeNull(true)).ref()));
            // new DBSPTypeOption(aggResultType)).ref()));
            DBSPExpression ts = var.field(1).deref().field(0);
            DBSPExpression agg = var.field(1).deref().field(1);
            DBSPExpression unwrap = new DBSPUnsignedUnwrapExpression(
                    this.node, ts, sortType, ascending, nullsLast);
            if (originalSortType.is(DBSPTypeDecimal.class)) {
                // convert back to decimal and rescale
                DBSPType i128 = DBSPTypeInteger.getType(this.node, INT128, originalSortType.mayBeNull);
                unwrap = unwrap.cast(this.node, i128, DBSPCastExpression.CastType.SqlUnsafe);
                unwrap = new DBSPUnaryExpression(this.node, originalSortType,
                        DBSPOpcode.INTEGER_TO_DECIMAL, unwrap);
            } else if (originalSortType.is(DBSPTypeLongInterval.class)) {
                unwrap = new DBSPUnaryExpression(this.node, originalSortType,
                        DBSPOpcode.INTEGER_TO_LONG_INTERVAL, unwrap);
            } else if (originalSortType.is(DBSPTypeShortInterval.class)) {
                unwrap = new DBSPUnaryExpression(this.node, originalSortType,
                        DBSPOpcode.INTEGER_TO_SHORT_INTERVAL, unwrap);
            } else if (originalSortType.is(DBSPTypeUuid.class)) {
                unwrap = new DBSPUnaryExpression(this.node, originalSortType,
                        DBSPOpcode.INTEGER_TO_UUID, unwrap);
            } else if (originalSortType.is(DBSPTypeBool.class)) {
                unwrap = new DBSPUnaryExpression(this.node, originalSortType,
                        DBSPOpcode.INTEGER_TO_BOOL, unwrap);
            } else if (originalSortType.is(DBSPTypeBinary.class)) {
                DBSPOpcode opcode = originalSortType.mayBeNull ?
                        DBSPOpcode.U64_TO_BINARY : DBSPOpcode.U128_TO_BINARY;
                unwrap = new DBSPBinaryExpression(this.node, originalSortType, opcode, unwrap,
                        new DBSPI32Literal(originalSortType.to(DBSPTypeBinary.class).precision));
            }

            DBSPExpression ixKey = var.field(0).deref();
            List<DBSPExpression> keyFields = new ArrayList<>(Arrays.asList(
                    Objects.requireNonNull(DBSPTupleExpression.flatten(ixKey).fields)));
            keyFields.add(unwrap);
            // An empty window holds the results of the aggregates on an empty set.  COALESCE computes
            // them only for an empty window, since a postprocessing step can fail on an empty set.
            DBSPExpression value = new DBSPBinaryExpression(this.node, agg.getType(), DBSPOpcode.COALESCE,
                    agg.applyCloneIfNeeded(), emptySetResult.some())
                    .neverFailsUnwrap(this.node);
            DBSPExpression body = new DBSPRawTupleExpression(
                    new DBSPTupleExpression(keyFields, false), value);
            index = new DBSPMapIndexOperator(this.node, body.closure(var), windowAgg.outputPort())
                    .addAnnotation(new NoChain(), DBSPMapIndexOperator.class);
            this.compiler.addOperator(index);
        }

        DBSPIntegrateOperator integral = new DBSPIntegrateOperator(this.node, index.outputPort());
        this.compiler.addOperator(integral);

        // Join the previous result with the aggregate
        DBSPSimpleOperator indexInput;
        List<Integer> partitionKeyIndexes = this.partition.keyFieldIndexes();
        DBSPType lastPartAndOrderType;
        DBSPType lastCopiedFieldsType;
        {
            // Index the lastOperator
            DBSPVariablePath previousRowRefVar = lastTupleType.ref().var();
            List<DBSPExpression> expressions = Linq.map(partitionKeyIndexes,
                    f -> previousRowRefVar.deref().field(f).applyCloneIfNeeded());

            DBSPExpression orderField = previousRowRefVar.deref().field(orderColumnIndex);
            expressions.add(orderField.applyCloneIfNeeded());
            DBSPExpression partAndOrder = new DBSPTupleExpression(expressions, false);
            lastPartAndOrderType = partAndOrder.getType();
            // Copy all the fields from the previousRowRefVar except the partition fields.
            List<DBSPExpression> fields = new ArrayList<>();
            for (int i = 0; i < lastTupleType.size(); i++) {
                if (partitionKeyIndexes.contains(i))
                    continue;
                if (orderColumnIndex == i)
                    continue;
                fields.add(previousRowRefVar.deref().field(i).applyCloneIfNeeded());
            }
            DBSPExpression copiedFields = new DBSPTupleExpression(fields, false);
            lastCopiedFieldsType = copiedFields.getType();
            DBSPExpression indexedInput = new DBSPRawTupleExpression(partAndOrder, copiedFields);
            DBSPClosureExpression partAndOrderClo = indexedInput.closure(previousRowRefVar);

            indexInput = new DBSPMapIndexOperator(node, partAndOrderClo,
                    TypeCompiler.makeIndexedZSet(partAndOrder.getType(), copiedFields.getType()),
                    lastOperator.outputPort());
            this.compiler.addOperator(indexInput);
        }

        {
            // Join the results
            DBSPVariablePath key = lastPartAndOrderType.ref().var();
            DBSPVariablePath left = lastCopiedFieldsType.ref().var();
            DBSPVariablePath right = aggResultType.ref().var();
            DBSPExpression[] allFields = new DBSPExpression[
                    lastTupleType.size() + aggResultType.size()];
            int indexField = 0;
            for (int i = 0; i < lastTupleType.size(); i++) {
                if (partitionKeyIndexes.contains(i)) {
                    int keyIndex = partitionKeyIndexes.indexOf(i);
                    // If the field is in the index, use it from the index
                    allFields[i] = key
                            .deref()
                            .field(keyIndex)
                            .applyCloneIfNeeded();
                    indexField++;
                } else if (orderColumnIndex == i) {
                    // If the field is the order key, use it from the index too; it's the last one
                    allFields[i] = key
                            .deref()
                            .field(partitionKeyIndexes.size())
                            .applyCloneIfNeeded();
                    indexField++;
                } else {
                    allFields[i] = left.deref().field(i - indexField).applyCloneIfNeeded();
                }
            }
            for (int i = 0; i < aggResultType.size(); i++) {
                // Calcite is very smart and sometimes infers non-nullable result types
                // for these aggregates.  So we have to cast the results to whatever
                // Calcite says they will be.
                allFields[i + lastTupleType.size()] = right.deref().field(i).applyCloneIfNeeded().cast(
                        this.node, this.windowResultType.getFieldType(this.windowFieldIndex + i),
                        DBSPCastExpression.CastType.SqlUnsafe);
            }
            DBSPTupleExpression addExtraFieldBody = new DBSPTupleExpression(allFields);
            DBSPClosureExpression addExtraField =
                    addExtraFieldBody.closure(key, left, right);
            return new DBSPStreamJoinOperator(node.maybeFinal(isLast), TypeCompiler.makeZSet(addExtraFieldBody.getType()),
                    addExtraField, indexInput.outputPort(), integral.outputPort(), false);
        }
    }

    @Override
    public boolean isCompatible(AggregateCall call) {
        SqlKind kind = call.getAggregation().getKind();
        return kind != SqlKind.LAG &&
                kind != SqlKind.LEAD &&
                kind != SqlKind.FIRST_VALUE &&
                kind != SqlKind.LAST_VALUE;
    }
}
