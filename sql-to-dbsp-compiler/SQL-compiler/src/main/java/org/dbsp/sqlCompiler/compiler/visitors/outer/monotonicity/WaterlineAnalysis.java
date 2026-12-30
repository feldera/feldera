package org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDelayedIntegralOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPHopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLagOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPositiveOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPrimitiveAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceMultisetOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUpsertFeedbackOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.InputColumnMetadata;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Projection;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.IMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.ClosureMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineTransferFunctions;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.HasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.NoWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.TupleMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.circuit.annotation.AlwaysHasWaterline;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPMinMax;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPConditionalIncrementExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.NoExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeArray;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeUser;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.ToIndentableString;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Outer visitor for the dataflow analysis of waterlines.
 * Finds the columns of each stream that have a waterline, and the function that computes each
 * waterline from the waterlines of the inputs of the operator.
 * The waterline of a column at a step is a lower bound of the column in every row that the
 * stream inserts or deletes at a later step.
 * The analysis is computed *on the expanded operator graph*.
 * See the ExpandOperators class. */
public class WaterlineAnalysis extends CircuitVisitor {
    public static class WaterlineInformation {
        /** For each operator the list of its output columns that have a waterline. */
        final Map<OutputPort, WaterlineExpression> waterlines;
        /** List of operators in the expanded graph. */
        final Set<DBSPOperator> expandedGraph;

        WaterlineInformation() {
            this.waterlines = new HashMap<>();
            this.expandedGraph = new HashSet<>();
        }

        void markExpanded(DBSPOperator operator) {
            this.expandedGraph.add(operator);
            if (operator.is(DBSPNestedOperator.class)) {
                for (DBSPOperator op : operator.to(DBSPNestedOperator.class).getAllOperators())
                    this.markExpanded(op);
            }
        }

        void setCircuit(DBSPCircuit circuit) {
            for (DBSPOperator op : circuit.getAllOperators()) {
                this.markExpanded(op);
            }
        }

        void put(OutputPort operator, WaterlineExpression expression) {
            Utilities.enforce(this.expandedGraph.contains(operator.node()));
            Utilities.putNew(this.waterlines, operator, expression);
        }

        @Nullable
        WaterlineExpression get(OutputPort port) {
            if (!this.expandedGraph.contains(port.node()))
                throw new InternalCompilerError("Querying operator that is not in the expanded graph " + port.node());
            return this.waterlines.get(port);
        }

        @Nullable
        WaterlineExpression get(DBSPSimpleOperator operator) {
            return this.get(operator.outputPort());
        }
    }

    final WaterlineInformation info;

    @Nullable
    public WaterlineExpression getWaterlineExpression(DBSPSimpleOperator operator) {
        return this.info.get(operator.outputPort());
    }

    @Nullable
    public WaterlineExpression getWaterlineExpression(OutputPort port) {
        if (port.node().is(DBSPSimpleOperator.class))
            return this.getWaterlineExpression(port.simpleNode());
        return null;
    }

    public WaterlineAnalysis(DBSPCompiler compiler) {
        super(compiler);
        this.info = new WaterlineInformation();
    }

    void set(DBSPSimpleOperator operator, @Nullable WaterlineExpression value) {
        if (value == null || !value.mayHaveWaterline())
            return;
        DBSPType bodyType = getBodyType(value).getType();
        DBSPType rowType = operator.outputPort().getOutputRowType();
        Utilities.enforce(bodyType.sameType(rowType),
                () -> "Waterline type of " + operator + " is\n" + bodyType + " but its rows have type\n" + rowType);
        Logger.INSTANCE.belowLevel(this, 2)
                .append(operator.operation)
                .append(" ")
                .appendSupplier(operator::getIdString)
                .append(" => ")
                .appendSupplier(value::toString)
                .newline();
        this.info.put(operator.outputPort(), value);
    }

    @Nullable
    WaterlineExpression identity(DBSPSimpleOperator operator, IMaybeHasWaterline projection, boolean pairOfReferences) {
        if (!projection.mayHaveWaterline())
            return null;
        DBSPType varType = projection.getType();
        DBSPExpression body;
        DBSPVariablePath var;
        WaterlineTransferFunctions.ArgumentKind argumentType;
        if (pairOfReferences) {
            DBSPTypeTupleBase tpl = varType.to(DBSPTypeTupleBase.class);
            DBSPType finalVarType = varType;
            Utilities.enforce(tpl.size() == 2, () -> "Expected a pair, got " + finalVarType);
            varType = tpl.makeRelatedTupleType(Linq.list(tpl.tupFields[0].ref(), tpl.tupFields[1].ref()));
            var = varType.var();
            body = tpl.makeTuple(var.field(0).deref(), var.deepCopy().field(1).deref());
            argumentType = WaterlineTransferFunctions.ArgumentKind.IndexedZSet;
        } else {
            varType = varType.ref();
            var = varType.var();
            body = var.deref();
            argumentType = WaterlineTransferFunctions.ArgumentKind.ZSet;
        }
        DBSPClosureExpression closure = body.closure(var);
        // Invoke inner visitor.
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), operator, argumentType, projection);
        return Objects.requireNonNull(analyzer.applyAnalysis(closure));
    }

    @Override
    public void postorder(DBSPDelayedIntegralOperator integral) {
        // normally the output of this operator has no waterline, but it has one when applied to
        // the 'NOW' input (or an indexed version of it).
        boolean monotone = integral.hasAnnotation(a -> a.is(AlwaysHasWaterline.class));
        if (monotone) {
            this.identity(integral);
        }
    }

    @Override
    public void postorder(DBSPHopOperator node) {
        WaterlineExpression input = this.getWaterlineExpression(node.input());
        if (input == null)
            return;
        if (!input.mayHaveWaterline())
            return;
        IMaybeHasWaterline projection = getBodyType(input);
        DBSPTypeTuple varType = projection.getType().to(DBSPTypeTuple.class);

        DBSPVariablePath var = new DBSPVariablePath(varType.ref());
        DBSPExpression[] fields = new DBSPExpression[varType.size() + 2];
        DBSPTypeTupleBase outputType = node.getOutputZSetElementType().to(DBSPTypeTupleBase.class);
        DBSPType windowType = outputType.tupFields[varType.size()];
        for (int i = 0; i < varType.size(); i++) {
            fields[i] = var.deepCopy().deref().field(i);
        }
        // HOP drops the rows with a NULL timestamp
        DBSPExpression timestamp = fields[node.timestampIndex].deepCopy()
                .unwrapIfNullable(node.getNode(), "HOP of a NULL timestamp");
        fields[varType.size()] = new DBSPApplyExpression("hop_first_window_timestamp", windowType,
                timestamp, node.interval, node.size, node.start);
        fields[varType.size() + 1] = fields[varType.size()].deepCopy();
        DBSPExpression body = new DBSPTupleExpression(fields);
        DBSPClosureExpression closure = body.closure(var);
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, WaterlineTransferFunctions.ArgumentKind.ZSet, projection);
        WaterlineExpression result = analyzer.applyAnalysis(closure);
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPSourceMultisetOperator node) {
        // A source has no waterline if none of its remaining columns declares LATENESS.
        if (!Linq.any(node.metadata.getColumns(), column -> column.lateness != null))
            return;
        List<IMaybeHasWaterline> fields = new ArrayList<>();
        for (InputColumnMetadata metadata: node.metadata.getColumns()) {
            IMaybeHasWaterline columnType = NoWaterline.noWaterline(metadata.type);
            if (metadata.lateness != null)
                columnType = new HasWaterline(metadata.type);
            fields.add(columnType);
        }
        IMaybeHasWaterline projection = new TupleMaybeHasWaterline(fields, false, false);
        WaterlineExpression result = this.identity(node, projection, false);
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPSinkOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPViewOperator node) {
        DBSPTypeTuple tuple = node.getOutputZSetElementType().as(DBSPTypeTuple.class);
        if (tuple == null) {
            // This must be an ORDER BY node
            return;
        }
        if (!node.hasLateness()) {
            this.identity(node);
            return;
        }

        // A column with a LATENESS declaration has a waterline; every other column keeps
        // the waterline information of the view's input.  InsertLimiters assembles the matching
        // waterline from the declarations and from the input's waterline.
        Utilities.enforce(node.metadata.columns.size() == tuple.size());
        WaterlineExpression input = this.getWaterlineExpression(node.input());
        TupleMaybeHasWaterline inherited = (input == null) ? null :
                getBodyType(input).to(TupleMaybeHasWaterline.class);
        List<IMaybeHasWaterline> fields = new ArrayList<>();
        for (int index = 0; index < tuple.size(); index++) {
            DBSPType columnType = tuple.getFieldType(index);
            IMaybeHasWaterline fieldType;
            if (node.metadata.columns.get(index).lateness != null)
                fieldType = new HasWaterline(columnType);
            else if (inherited != null)
                fieldType = inherited.getFieldType(index);
            else
                fieldType = NoWaterline.noWaterline(columnType);
            fields.add(fieldType);
        }
        IMaybeHasWaterline projection = new TupleMaybeHasWaterline(fields, false, false);
        WaterlineExpression result = this.identity(node, projection, false);
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPSourceMapOperator node) {
        // Indexed sources are created by a pass that runs after this analysis
        throw new InternalCompilerError("Waterline analysis reached an indexed source", node);
    }

    void identity(DBSPUnaryOperator node) {
        WaterlineExpression input = this.getWaterlineExpression(node.input());
        if (input == null)
            return;
        boolean pairOfReferences = node.getType().is(DBSPTypeIndexedZSet.class);
        WaterlineExpression output = this.identity(node, getBodyType(input), pairOfReferences);
        this.set(node, output);
    }

    /** Given an expression that is expected to represent a closure,
     * get the waterline information of its body. */
    static IMaybeHasWaterline getBodyType(WaterlineExpression expression) {
        ClosureMaybeHasWaterline closure = expression.getWaterlineType().to(ClosureMaybeHasWaterline.class);
        return closure.getBodyType();
    }

    @Override
    public void postorder(DBSPMapIndexOperator node) {
        WaterlineExpression inputFunction = this.getWaterlineExpression(node.input());
        if (inputFunction == null)
            return;

        IMaybeHasWaterline sourceType = getBodyType(inputFunction);
        DBSPExpression function = node.getFunction();
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(this
                .compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.fromType(node.input().outputType()),
                sourceType);
        WaterlineExpression result = mm.applyAnalysis(function);
        if (result == null)
            return;
        this.set(node, result);
    }

    public void processJoinBase(DBSPJoinBaseOperator node) {
        WaterlineExpression left = this.getWaterlineExpression(node.left());
        WaterlineExpression right = this.getWaterlineExpression(node.right());
        if (left == null && right == null)
            return;
        TupleMaybeHasWaterline leftType;
        if (left != null) {
            leftType = getBodyType(left).to(TupleMaybeHasWaterline.class);
        } else {
            DBSPType source = node.left().getOutputIndexedZSetType().getKVType();
            leftType = NoWaterline.noWaterline(source).to(TupleMaybeHasWaterline.class);
        }
        TupleMaybeHasWaterline rightType;
        if (right != null) {
            rightType = getBodyType(right).to(TupleMaybeHasWaterline.class);
        } else {
            DBSPType source = node.right().getOutputIndexedZSetType().getKVType();
            rightType = NoWaterline.noWaterline(source).to(TupleMaybeHasWaterline.class);
        }

        IMaybeHasWaterline leftKeyType = leftType.getFieldType(0);
        IMaybeHasWaterline rightKeyType = rightType.getFieldType(0);
        IMaybeHasWaterline leftValueType = leftType.getFieldType(1);
        IMaybeHasWaterline rightValueType = rightType.getFieldType(1);

        IMaybeHasWaterline keyType = leftKeyType.union(rightKeyType);
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.Join,
                keyType, leftValueType, rightValueType);
        WaterlineExpression result = mm.applyAnalysis(node.getFunction());
        if (result == null)
            return;
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator node) {
        this.processJoinBase(node);
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator node) {
        this.processJoinBase(node);
    }

    /** The type of {@code first}, where a key field has a waterline only if it also has one in
     * {@code second}.  No value field in the result has a waterline.
     * @param first   Type of an indexed Z-set with waterline information; the result has this type.
     * @param second  Type of an indexed Z-set with the same key type, with waterline information. */
    static TupleMaybeHasWaterline commonKey(IMaybeHasWaterline first, IMaybeHasWaterline second) {
        TupleMaybeHasWaterline firstKeyValue = first.to(TupleMaybeHasWaterline.class);
        TupleMaybeHasWaterline secondKeyValue = second.to(TupleMaybeHasWaterline.class);
        IMaybeHasWaterline key = firstKeyValue.getFieldType(0)
            .intersection(secondKeyValue.getFieldType(0));
        DBSPTypeTupleBase valueType = firstKeyValue.getFieldType(1)
            .getType().to(DBSPTypeTupleBase.class);
        return new TupleMaybeHasWaterline(
                Linq.list(key, TupleMaybeHasWaterline.noWaterlineFields(valueType)), true, false);
    }

    /** A right change retracts or re-emits old left rows with the key of the right change,
     * so WL(output[key]) = min(WL(left[key]), WL(right[key])). No value field has a waterline. */
    @Override
    public void postorder(DBSPAntiJoinOperator node) {
        WaterlineExpression left = this.getWaterlineExpression(node.left());
        WaterlineExpression right = this.getWaterlineExpression(node.right());
        if (left == null || right == null)
            return;
        TupleMaybeHasWaterline outputType = commonKey(getBodyType(left), getBodyType(right));
        if (!outputType.getFieldType(0).mayHaveWaterline())
            return;
        WaterlineExpression output = this.identity(node, outputType, true);
        this.set(node, output);
    }

    @Override
    public void postorder(DBSPStreamAntiJoinOperator node) {
        // Preserve the waterlines of the left input
        WaterlineExpression input = this.getWaterlineExpression(node.left());
        if (input == null)
            return;
        WaterlineExpression output = this.identity(node, getBodyType(input), true);
        this.set(node, output);
    }

    @Override
    public void postorder(DBSPFlatMapOperator node) {
        WaterlineExpression inputFunction = this.getWaterlineExpression(node.input());
        if (inputFunction == null)
            return;
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.fromType(node.input().outputType()),
                getBodyType(inputFunction));
        WaterlineExpression result = mm.applyAnalysis(node.getFunction());
        if (result == null)
            return;
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPMapOperator node) {
        OutputPort input = node.input();
        WaterlineExpression inputFunction = this.getWaterlineExpression(input);
        if (inputFunction == null)
            return;
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.fromType(input.outputType()),
                getBodyType(inputFunction));
        WaterlineExpression result = mm.applyAnalysis(node.getFunction());
        if (result == null)
            return;
        this.set(node, result);
    }

    void sumOrDifference(DBSPSimpleOperator node) {
        List<WaterlineExpression> inputFunctions = Linq.map(node.inputs, this::getWaterlineExpression);
        // All the inputs must have waterlines for the result to have a chance of having one
        if (inputFunctions.contains(null))
            return;
        if (Linq.any(inputFunctions, f -> !f.mayHaveWaterline()))
            return;

        List<IMaybeHasWaterline> types = Linq.map(inputFunctions, WaterlineAnalysis::getBodyType);
        IMaybeHasWaterline resultType = IMaybeHasWaterline.intersection(types);
        if (!resultType.mayHaveWaterline())
            return;

        boolean pairOfReferences = node.getType().is(DBSPTypeIndexedZSet.class);
        // This function is not exactly correct, since it has a single input,
        // whereas sum has N inputs, but it will only be used for its result type.
        WaterlineExpression result = this.identity(node, resultType, pairOfReferences);
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPSumOperator node) {
        this.sumOrDifference(node);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator node) {
        this.sumOrDifference(node);
    }

    @Override
    public void postorder(DBSPSubtractOperator node) {
        this.sumOrDifference(node);
    }

    @Override
    public void postorder(DBSPDeindexOperator node) {
        WaterlineExpression inputFunction = this.getWaterlineExpression(node.input());
        if (inputFunction == null)
            return;
        TupleMaybeHasWaterline tuple = getBodyType(inputFunction).to(TupleMaybeHasWaterline.class);
        IMaybeHasWaterline value = tuple.getFieldType(1);
        if (!value.mayHaveWaterline())
            return;
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.IndexedZSet, getBodyType(inputFunction));
        WaterlineExpression result = mm.applyAnalysis(node.getFunction());
        if (result == null)
            return;
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPDistinctOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPPositiveOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPUpsertFeedbackOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPBinaryDistinctOperator node) {
        // The right input is the delta.
        WaterlineExpression input = this.getWaterlineExpression(node.right());
        if (input == null)
            return;
        boolean pairOfReferences = node.getType().is(DBSPTypeIndexedZSet.class);
        WaterlineExpression output = this.identity(node, getBodyType(input), pairOfReferences);
        this.set(node, output);
    }

    @Override
    public void postorder(DBSPNoopOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPNegateOperator node) {
        this.identity(node);
    }

    @Override
    public void postorder(DBSPWindowOperator node) {
        // The only field which could have a waterline is the key (timestamp)
        // field of the window.  None of the value fields of the window's
        // output has a waterline, even if they have a waterline as inputs.
        // The rest of this computation only looks at key fields.

        // When its bounds move, a window retracts the rows that leave it and inserts
        // the rows that enter it.
        if (node.lowerUnbounded) {
            // Unbounded windows
            // Rows enter the window only through its upper bound, or as new input rows;
            WaterlineExpression input = this.getWaterlineExpression(node.left());
            if (input == null)
                return;
            // The output key will have a waterline only if the input key does.
            // Without a lower bound, the window admits new input rows with arbitrarily
            // small keys, which are immediately emitted to the output.
            IMaybeHasWaterline inputKey = getBodyType(input).to(TupleMaybeHasWaterline.class).getFieldType(0);
            if (!inputKey.mayHaveWaterline())
                return;
        }

        // All rows the window emits have keys larger than the lower bound of
        // the previous step, so the key has a waterline.
        DBSPTypeIndexedZSet type = node.getOutputIndexedZSetType();
        TupleMaybeHasWaterline value = TupleMaybeHasWaterline.noWaterlineFields(
                type.elementType.to(DBSPTypeTupleBase.class));
        TupleMaybeHasWaterline output = new TupleMaybeHasWaterline(
                Linq.list(new HasWaterline(type.keyType), value), true, false);
        this.set(node, this.identity(node, output, true));
    }

    /** Returns the index of the value field of the LAG input whose waterline also holds
     * for the LAG output, or -1 if there is none.
     *
     * <p>Inserting or deleting a row n also changes the output of other rows:
     * the rows after n in the sort order for LAG, the rows before n for LEAD.
     * Let C be the first column of the sort order.  The values of those rows
     * in column C may be bounded by n.C; the checks below decide when they are.
     * No other value field of those rows depends on n. */
    static int lagPreservedField(DBSPLagOperator node) {
        DBSPFieldComparatorExpression firstColumnCompared = node.firstComparedField();
        if (firstColumnCompared == null)
            return -1;
        final int c = firstColumnCompared.fieldNo;
        // LAG or LEAD?
        boolean isLag = node.offset >= 0;
        // LAG changes the rows after n, whose sort column is at least n's only in ascending order
        if (isLag && !firstColumnCompared.ascending)
            return -1;
        // LEAD changes the rows before n, whose sort column is at least n's only in descending order
        if (!isLag && firstColumnCompared.ascending)
            return -1;

        DBSPTypeTupleBase valueType = node.input().getOutputIndexedZSetType()
                .elementType.to(DBSPTypeTupleBase.class);
        if (!valueType.getFieldType(firstColumnCompared.fieldNo).mayBeNull)
            // Column C is not nullable:
            return c;
        // A row n with a NULL sort column is never late.  With NULLS FIRST, LAG changes
        // the rows after n, which may have any non-NULL value
        if (isLag && firstColumnCompared.nullsFirst)
            return -1;
        // With NULLS LAST, LEAD changes the rows before n, which may have any non-NULL value
        if (!isLag && !firstColumnCompared.nullsFirst)
            return -1;
        // In the remaining cases the changed rows have C at least n.C, or a NULL C.
        // A NULL is never below a waterline: filters and retain operators keep NULL
        // values.
        return c;
    }

    @Override
    public void postorder(DBSPLagOperator node) {
        WaterlineExpression input = this.getWaterlineExpression(node.input());
        if (input == null)
            return;
        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(input);
        // The lag operator function has 2 inputs, although the operator has
        // a single input.  The first parameter is actually fed from the
        // operator's input.  The second parameter is fed from the lagged version of
        // the input.  Moreover, the parameter operates always over indexed
        // Z-sets, but the function's input is just the Z-set part.
        //
        // Let's say the function of lag is |x, y| f(x, y).
        // We build a new function transfer = |kx| (*kx.0, f(r, No)) and analyze this one,
        // where r keeps only the field of kx.1 returned by lagPreservedField.
        // The key kx.0 keeps its waterline: all rows changed by an input row are in its partition.
        DBSPClosureExpression function = node.getClosureFunction();
        Utilities.enforce(function.parameters.length == 2);

        DBSPTypeIndexedZSet inputType = node.input().getOutputIndexedZSetType();
        DBSPVariablePath kx = new DBSPTypeRawTuple(inputType.keyType.ref(), inputType.elementType.ref()).var();
        DBSPExpression noExpression = new NoExpression(function.parameters[1].type);
        DBSPTypeTupleBase valueType = inputType.elementType.to(DBSPTypeTupleBase.class);
        int preservedField = lagPreservedField(node);
        List<DBSPExpression> currentRow = new ArrayList<>();
        for (int i = 0; i < valueType.size(); i++) {
            if (i == preservedField)
                currentRow.add(kx.field(1).deref().field(i));
            else
                currentRow.add(new NoExpression(valueType.getFieldType(i)));
        }
        DBSPExpression current = new DBSPTupleExpression(currentRow, valueType.mayBeNull).borrow();
        DBSPExpression dataPart = function.call(current, noExpression);
        DBSPExpression transfer = new DBSPRawTupleExpression(
                kx.field(0).deref(), dataPart).closure(kx).reduce(this.compiler())
                .ensureTree(this.compiler());
        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
        WaterlineExpression result = mm.applyAnalysis(transfer);
        if (result == null)
            return;
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPAsofJoinOperator node) {
        // The output timestamp has a waterline only when the match condition is >= or >
        if (!node.isLeftAfterRight())
            return;
        WaterlineExpression left = this.getWaterlineExpression(node.left());
        WaterlineExpression right = this.getWaterlineExpression(node.right());
        if (left == null && right == null)
            return;
        TupleMaybeHasWaterline leftType;
        if (left != null) {
            leftType = getBodyType(left).to(TupleMaybeHasWaterline.class);
        } else {
            DBSPType source = node.left().getOutputIndexedZSetType().getKVType();
            leftType = NoWaterline.noWaterline(source).to(TupleMaybeHasWaterline.class);
        }
        TupleMaybeHasWaterline rightType;
        if (right != null) {
            rightType = getBodyType(right).to(TupleMaybeHasWaterline.class);
        } else {
            DBSPType source = node.right().getOutputIndexedZSetType().getKVType();
            rightType = NoWaterline.noWaterline(source).to(TupleMaybeHasWaterline.class);
        }

        IMaybeHasWaterline leftValueMonoType = leftType.getFieldType(1);
        IMaybeHasWaterline rightValueMonoType = rightType.getFieldType(1);
        IMaybeHasWaterline leftKeyMonoType = leftType.getFieldType(0);
        IMaybeHasWaterline rightKeyMonoType = rightType.getFieldType(0);
        IMaybeHasWaterline keyMonoType = leftKeyMonoType.union(rightKeyMonoType);

        // We expect ASOF joins to look like projections.
        Projection projection = new Projection(this.compiler(), true, false);
        DBSPClosureExpression function = node.getClosureFunction();
        projection.apply(function);
        Utilities.enforce(projection.isProjection && projection.hasIoMap());
        Projection.IOMap ioMap = projection.getIoMap();
        DBSPTypeTupleBase keyType = node.getKeyType().to(DBSPTypeTupleBase.class);

        // We don't directly analyze the ASOF JOIN function; we make up
        // a function that is similar:
        // - we treat timestamp fields specially
        // - we use the type from the input, and not from the function parameter
        //   (the parameter fields may be nullable)
        DBSPVariablePath k = keyType.ref().var();
        DBSPVariablePath l = function.parameters[1].getType().var();
        DBSPTypeTupleBase rightValueType = node.right().getOutputIndexedZSetType().elementType
                .to(DBSPTypeTupleBase.class);
        DBSPVariablePath r = rightValueType.ref().var();

        DBSPExpression leftTsField = l.deepCopy().deref().field(node.leftTimestampIndex);
        DBSPExpression rightTsField = r.deepCopy().deref().field(node.rightTimestampIndex);
        DBSPType rightTsType = rightTsField.getType();
        if (rightTsType.mayBeNull) {
            // The function takes non-nullable timestamps
            rightTsField = rightTsField.nullabilityCast(
                    rightTsType.withMayBeNull(false), DBSPCastExpression.CastType.SqlUnsafe);
        }
        // We know the right timestamp is not nullable, so the result type is from the left timestamp
        DBSPExpression min = ExpressionCompiler.makeBinaryExpression(node.getNode(), leftTsField.getType(),
                DBSPOpcode.MIN, leftTsField, rightTsField);

        List<DBSPExpression> fields = new ArrayList<>();
        for (var fai : ioMap.fields()) {
            int input = fai.inputIndex();
            int index = fai.fieldIndex();
            DBSPExpression expr;
            switch (input) {
                case 0:
                    // TODO: WL(output[key]) could be min(WL(left[key]), WL(right[key])), since a right change
                    // re-matches old left rows with the same key.
                    // Currently we under-approximate with "no waterline" because
                    // this case is never reached in code generated by the compiler.
                    expr = new NoExpression(k.field(index).getType());
                    break;
                case 1:
                    expr = l.deepCopy().deref().field(index);
                    if (index != node.leftTimestampIndex) {
                        // Since this is not a streaming join, we can't say anything about
                        // non-timestamp fields
                        expr = new NoExpression(expr.getType());
                    } else {
                        expr = min.deepCopy();
                    }
                    break;
                case 2:
                    // A new left row can match an arbitrarily old right row,
                    // so no right field has a lower bound, not even the timestamp.
                    DBSPType rightFieldType = rightValueType.getFieldType(index).withMayBeNull(true);
                    expr = new NoExpression(rightFieldType);
                    break;
                default:
                    throw new InternalCompilerError("Unexpected input index " + input);
            }
            fields.add(expr);
        }
        DBSPTupleExpression tuple = new DBSPTupleExpression(fields, false);
        DBSPClosureExpression closure = tuple.closure(k, l, r);

        WaterlineTransferFunctions mm = new WaterlineTransferFunctions(
                this.compiler(), node,
                WaterlineTransferFunctions.ArgumentKind.Join,
                keyMonoType, leftValueMonoType, rightValueMonoType);
        WaterlineExpression result = mm.applyAnalysis(closure);
        if (result == null)
            return;
        this.set(node, result);
    }

    @Override
    public void postorder(DBSPFilterOperator node) {
        WaterlineExpression input = this.getWaterlineExpression(node.input());
        if (input == null)
            return;
        boolean pairOfReferences = node.getType().is(DBSPTypeIndexedZSet.class);
        if (pairOfReferences) {
            // TODO: if this is useful we should implement it
            this.identity(node);
            return;
        }

        // Find out if the filter condition is a conjunction of comparisons.
        // Extract all the comparisons of the form column >= expression.
        ComparisonsAnalyzer comparisons = new ComparisonsAnalyzer(node.getFunction());
        if (!comparisons.isEmpty()) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(node::toString)
                    .append(" comparisons: ")
                    .appendSupplier(comparisons::toString)
                    .newline();
        }

        IMaybeHasWaterline projection = getBodyType(input);
        if (!projection.mayHaveWaterline())
            return;
        DBSPTypeTupleBase tuple = projection.getType().to(DBSPTypeTupleBase.class);
        DBSPVariablePath var = node.getClosureFunction().parameters[0].asVariable();
        DBSPExpression[] fields = new DBSPExpression[tuple.size()];
        for (int i = 0; i < tuple.size(); i++) {
            DBSPExpression field = var.deepCopy().deref().field(i);
            List<DBSPExpression> comp = comparisons.getLowerBounds(i);
            for (DBSPExpression exp: comp) {
                field = ExpressionCompiler.makeBinaryExpression(node.getNode(),
                        field.getType(), DBSPOpcode.MAX, field, exp);
            }
            fields[i] = field;
        }
        DBSPClosureExpression closure = tuple.makeTuple(fields).closure(var);
        WaterlineTransferFunctions.ArgumentKind argumentType = WaterlineTransferFunctions.ArgumentKind.ZSet;
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, argumentType, projection);
        WaterlineExpression output = Objects.requireNonNull(analyzer.applyAnalysis(closure));
        this.set(node, output);
    }

    /** Create a NoExpression with the specified type.
     * NoExpressions never have a waterline, so we can use them as placeholders for
     * expressions that we do not want to look at.
     * *DOES NOT WORK PROPERLY FOR EMPTY TUPLES. */
    static DBSPExpression makeNoExpression(DBSPType type) {
        if (type.is(DBSPTypeBaseType.class) || type.is(DBSPTypeArray.class) || type.is(DBSPTypeMap.class)) {
            return new NoExpression(type);
        } else if (type.is(DBSPTypeTupleBase.class)) {
            // Tricky if the tuple is empty, this *will* have a waterline!
            DBSPTypeTupleBase tuple = type.to(DBSPTypeTupleBase.class);
            DBSPExpression[] fields = Linq.map(tuple.tupFields, WaterlineAnalysis::makeNoExpression, DBSPExpression.class);
            return tuple.makeTuple(fields);
        } else if (type.is(DBSPTypeRef.class)) {
            return makeNoExpression(type.ref()).borrow();
        } else if (type.is(DBSPTypeUser.class)) {
            // Can happen for e.g., user-defined aggregates
            return new NoExpression(type);
        } else {
            throw new InternalCompilerError("Waterline information for type " + type,
                    type.getNode());
        }
    }

    public void aggregate(DBSPSimpleOperator node) {
        // Input type is IndexedZSet<key, tuple>
        // Output type is IndexedZSet<key, aggregateType>
        WaterlineExpression inputValue = this.getWaterlineExpression(node.inputs.get(0));
        if (inputValue == null)
            return;
        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(inputValue);
        TupleMaybeHasWaterline tuple = projection.to(TupleMaybeHasWaterline.class);
        IMaybeHasWaterline tuple0 = tuple.getFieldType(0);
        if (!tuple0.mayHaveWaterline())
            return;

        DBSPTypeIndexedZSet ix = node.getOutputIndexedZSetType();
        DBSPTypeTupleBase outputValueType = ix.getKVType();

        Utilities.enforce(tuple0.getType().sameType(outputValueType.tupFields[0]),
                () -> "Types differ " + tuple0.getType() + " and " + outputValueType.tupFields[0]);
        DBSPTypeTupleBase varType = projection.getType().to(DBSPTypeTupleBase.class);
        DBSPTypeTupleBase finalVarType = varType;
        Utilities.enforce(varType.size() == 2, () -> "Expected a pair, got " + finalVarType);
        varType = new DBSPTypeRawTuple(varType.tupFields[0].ref(), varType.tupFields[1].ref());
        DBSPVariablePath var = varType.var();
        // Drop field 1 of the value projection.
        DBSPExpression body = new DBSPRawTupleExpression(
                var.field(0).deref(),
                makeNoExpression(ix.elementType));
        DBSPClosureExpression closure = body.closure(var);
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
        WaterlineExpression result = analyzer.applyAnalysis(closure);
        this.set(node, Objects.requireNonNull(result));
    }

    @Override
    public void postorder(DBSPPrimitiveAggregateOperator node) {
        DBSPMinMax minMax = node.function == null ? null : node.function.as(DBSPMinMax.class);
        if (minMax == null || !this.minAggregate(node, minMax))
            this.aggregate(node);
    }

    /** Compute the waterlines of the output of a MIN.  Every change
     * (insertion or deletion) to a group's row carries a value at or above the input waterline,
     * so the output will have the exact same waterline.  Returns false when the aggregate is
     * not a MIN, or when nothing in the output has a waterline. */
    boolean minAggregate(DBSPPrimitiveAggregateOperator node, DBSPMinMax minMax) {
        // The output column (payload) has no waterline.
        // ARG_MIN is not a special case: over a non-nullable compared column it is converted
        // to Min(compared, payload); over a nullable one it is implemented as ArgMinSome,
        // whose output contains only payload, so it is rejected here.
        if (minMax.aggregation != DBSPMinMax.Aggregation.Min &&
                minMax.aggregation != DBSPMinMax.Aggregation.MinSome1)
            return false;
        WaterlineExpression inputValue = this.getWaterlineExpression(node.inputs.get(0));
        if (inputValue == null)
            return false;

        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(inputValue);
        DBSPTypeTupleBase pairType = projection.getType().to(DBSPTypeTupleBase.class);
        if (pairType.size() != 2)
            return false;
        DBSPTypeRawTuple varType = new DBSPTypeRawTuple(pairType.tupFields[0].ref(), pairType.tupFields[1].ref());
        DBSPVariablePath var = varType.var();

        // The minimum of the input value is known in its first field only
        DBSPExpression input = var.deepCopy().field(1).deref();
        DBSPExpression minimum = withFirstField(
            node.getNode(), input.getType(), 
            firstField(input).applyCloneIfNeeded());
        // Reducing a row cast can reuse the accumulator at several field reads.
        DBSPExpression value = minMax.postProcessing == null ? minimum :
                minMax.postProcessing.call(minimum.borrow()).reduce(this.compiler()).ensureTree(this.compiler());
        DBSPType outputType = node.getOutputIndexedZSetType().elementType;
        // An output shape the model does not describe yields no waterline
        if (!value.getType().sameType(outputType))
            return false;
        DBSPExpression body = new DBSPRawTupleExpression(var.field(0).deref(), value);
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
        // Null when neither the key nor the minimized value has a waterline
        WaterlineExpression result = analyzer.applyAnalysis(body.closure(var));
        if (result == null)
            return false;
        this.set(node, result);
        return true;
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator node) {
        this.aggregate(node);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator node) {
        if (node.annotations.first(AlwaysHasWaterline.class) != null) {
            // This is the NOW operator; treat it as if it has a LATENESS of 0
            List<IMaybeHasWaterline> fields = new ArrayList<>();
            DBSPTypeIndexedZSet ix = node.getOutputIndexedZSetType();

            IMaybeHasWaterline key = new TupleMaybeHasWaterline(Linq.list(), false, false);
            DBSPTypeTuple tuple = ix.getElementTypeTuple();
            for (DBSPType fieldType: tuple.tupFields) {
                IMaybeHasWaterline columnType = new HasWaterline(fieldType);
                fields.add(columnType);
            }
            IMaybeHasWaterline value = new TupleMaybeHasWaterline(fields, false, false);
            IMaybeHasWaterline pair = new TupleMaybeHasWaterline(Linq.list(key, value), true, false);
            WaterlineExpression result = this.identity(node, pair, true);
            this.set(node, result);
            return;
        }

        List<DBSPConditionalIncrementExpression> updates = this.minUpdates(node);
        if (updates != null) {
            this.setMinChainMonotonicity(node, updates);
            return;
        }
        // TODO: for MAX the output is always monotone, but we cannot use this information.
        // https://github.com/feldera/feldera/issues/2805
        this.aggregate(node);
    }

    /** The list of instructions which update the accumulator of a chain aggregate,
     * one per accumulator field, when every one of them computes the minimum of
     * the same expression of the input row; null otherwise. */
    @Nullable
    List<DBSPConditionalIncrementExpression> minUpdates(DBSPChainAggregateOperator node) {
        // The update function has the shape |acc, row, weight| Tup(update0, update1, ...)
        DBSPClosureExpression function = node.getClosureFunction();
        DBSPBaseTupleExpression body = function.body.as(DBSPBaseTupleExpression.class);
        if (function.parameters.length != 3 || body == null || body.fields == null)
            return null;
        DBSPParameter row = function.parameters[1];
        // The first row of a group goes through init, |row, weight| Tup(init0, init1, ...);
        // each init must compute the minimum of the same expression as its update.
        DBSPClosureExpression init = node.init;
        DBSPBaseTupleExpression initBody = init.body.as(DBSPBaseTupleExpression.class);
        if (init.parameters.length != 2 || initBody == null || initBody.fields == null ||
                initBody.fields.length != body.fields.length)
            return null;
        List<DBSPConditionalIncrementExpression> updates = new ArrayList<>();
        DBSPClosureExpression first = null;
        for (int i = 0; i < body.fields.length; i++) {
            DBSPConditionalIncrementExpression update = body.fields[i].as(DBSPConditionalIncrementExpression.class);
            if (update == null || update.condition != null)
                return null;
            DBSPExpression compared = comparedValue(update);
            if (compared == null)
                return null;
            DBSPClosureExpression closure = compared.closure(row);
            // Check that the compared depends on the row alone (parameters[1]).
            ResolveReferences resolver = new ResolveReferences(this.compiler(), true);
            resolver.apply(closure);
            if (resolver.hasFreeVariables())
                return null;
            if (first == null)
                first = closure;
            else if (!first.equivalent(closure))
                return null;
            DBSPConditionalIncrementExpression initial = initBody.fields[i].as(DBSPConditionalIncrementExpression.class);
            if (initial == null || initial.condition != null || initial.opcode != update.opcode)
                return null;
            DBSPExpression initCompared = comparedValue(initial);
            if (initCompared == null || !first.equivalent(initCompared.closure(init.parameters[0])))
                return null;
            updates.add(update);
        }
        return updates;
    }

    /** The expression whose minimum an accumulator update computes; null for updates that
     * compute no minimum. */
    @Nullable
    private static DBSPExpression comparedValue(DBSPConditionalIncrementExpression update) {
        return switch (update.opcode) {
            case AGG_MIN, AGG_MIN1 -> firstField(update.right);
            default -> null;
        };
    }

    /** The first "field" of {@code value}. */
    private static DBSPExpression firstField(DBSPExpression value) {
        if (value.getType().is(DBSPTypeTupleBase.class))
            return firstField(value.field(0));
        return value;
    }

    /** Create a tuple with the specified type and with {@code first} in the first position.
     * Fill the tuple with NoExpression. */
    private static DBSPExpression withFirstField(CalciteObject node, DBSPType tupleType, DBSPExpression first) {
        if (tupleType.is(DBSPTypeTupleBase.class)) {
            DBSPTypeTupleBase tuple = tupleType.to(DBSPTypeTupleBase.class);
            DBSPExpression[] fields = new DBSPExpression[tuple.size()];
            for (int i = 0; i < tuple.size(); i++)
                fields[i] = i == 0 
                    ? withFirstField(node, tuple.tupFields[i], first) 
                    : makeNoExpression(tuple.tupFields[i]);
            return tuple.makeTuple(fields);
        }
        return first.cast(node, tupleType, DBSPCastExpression.CastType.SqlUnsafe);
    }

    /** Output waterlines of a chain aggregate whose accumulators are all minimums of
     * the same expression.  Every change to a group's row carries a compared value at or 
     * above the input waterline.  The accumulator fields holding the compared value have 
     * the input's waterline. */
    private void setMinChainMonotonicity(DBSPChainAggregateOperator node, List<DBSPConditionalIncrementExpression> updates) {
        WaterlineExpression inputValue = this.getWaterlineExpression(node.input());
        if (inputValue == null)
            return;
        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(inputValue);
        DBSPTypeTupleBase pairType = projection.getType().to(DBSPTypeTupleBase.class);
        if (pairType.size() != 2)
            return;
        DBSPTypeRawTuple varType = new DBSPTypeRawTuple(pairType.tupFields[0].ref(), pairType.tupFields[1].ref());
        DBSPVariablePath var = varType.var();
        DBSPParameter row = node.getClosureFunction().parameters[1];
        if (!row.getType().sameType(var.field(1).getType()))
            return;

        DBSPTypeTuple accumulators = node.getOutputIndexedZSetType().getElementTypeTuple();
        if (accumulators.size() != updates.size())
            return;
        List<DBSPExpression> fields = new ArrayList<>();
        int index = 0;
        for (DBSPConditionalIncrementExpression update : updates) {
            DBSPType accumulatorType = accumulators.getFieldType(index++);
            // The compared expression applied to var.1, the row
            DBSPExpression compared = Objects.requireNonNull(comparedValue(update)).closure(row)
                    .call(var.field(1)).reduce(this.compiler()).deepCopy();
            DBSPExpression field = withFirstField(node.getNode(), accumulatorType, compared);
            if (!field.getType().sameType(accumulatorType))
                return;
            fields.add(field);
        }
        DBSPExpression body = new DBSPRawTupleExpression(
                var.field(0).deref(), new DBSPTupleExpression(fields, false));
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
        // Null when neither the key nor the compared expression has a waterline
        WaterlineExpression result = analyzer.applyAnalysis(body.closure(var));
        if (result != null)
            this.set(node, result);
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator node) {
        // Input type is IndexedZSet<timestamp, tuple>
        // Output type is IndexedZSet<partition, Tup2<timestamp, aggregateType>>
        if (node.upper.isFollowing())
            // A new row at t changes the outputs of the earlier rows whose frame reaches t
            return;
        // A new row at t changes only the outputs of the rows at t or later, so
        // WL(output[timestamp]) = WL(input[timestamp])
        WaterlineExpression inputValue = this.getWaterlineExpression(node.input());
        if (inputValue == null)
            return;
        IMaybeHasWaterline inputProjection = WaterlineAnalysis.getBodyType(inputValue);
        TupleMaybeHasWaterline tuple = inputProjection.to(TupleMaybeHasWaterline.class);
        IMaybeHasWaterline timestamp = tuple.getFieldType(0);
        if (!timestamp.mayHaveWaterline())
            return;

        DBSPType timestampType = timestamp.getType();
        DBSPTypeIndexedZSet ix = node.getOutputIndexedZSetType();
        DBSPTypeTupleBase outputValueType = ix.elementType.to(DBSPTypeTupleBase.class);

        Utilities.enforce(timestamp.getType().sameType(outputValueType.tupFields[0]),
                () -> "Types differ " + timestampType + " and " + outputValueType.tupFields[0]);
        DBSPTypeTupleBase varType = inputProjection.getType().to(DBSPTypeTupleBase.class);
        DBSPTypeTupleBase finalVarType = varType;
        Utilities.enforce(varType.size() == 2, () -> "Expected a pair, got " + finalVarType);
        varType = new DBSPTypeRawTuple(varType.tupFields[0].ref(), varType.tupFields[1].ref());
        DBSPVariablePath var = varType.var();
        DBSPExpression body =
                new DBSPRawTupleExpression(
                        makeNoExpression(ix.keyType),
                        new DBSPTupleExpression(
                                var.field(0).deref(),
                                makeNoExpression(outputValueType.tupFields[1]).someIfNeeded()));
        DBSPClosureExpression closure = body.closure(var);
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), node, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, inputProjection);
        WaterlineExpression result = analyzer.applyAnalysis(closure);
        this.set(node, Objects.requireNonNull(result));
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        this.info.setCircuit(node.to(DBSPCircuit.class));
        return super.startVisit(node);
    }

    /** Helper class for analyzing filter functions.
     * This extracts all comparisons of the form t.column CMP expression
     * from a list of conjunctions. */
    private static class ComparisonsAnalyzer {
        /** A comparison between an output column and an expression which
         * may have a waterline */
        static class Comparison implements ToIndentableString {
            /** Output column involved in comparison */
            public final int columnIndex;
            /** Expression that is compared with column; column >= expression */
            public final DBSPExpression comparedTo;
            /** Parameter that represents the row.  Only used for debugging. */
            final DBSPParameter parameter;
            /** Comparison operator */
            final DBSPOpcode opcode;

            Comparison(int columnIndex, DBSPExpression comparedTo, DBSPOpcode opcode, DBSPParameter parameter) {
                Utilities.enforce(columnIndex >= 0);
                this.opcode = opcode;
                this.columnIndex = columnIndex;
                this.comparedTo = comparedTo;
                this.parameter = parameter;
            }

            @Override
            public IIndentStream toString(IIndentStream builder) {
                return builder
                        .append(this.parameter.name)
                        .append(this.columnIndex)
                        .append(this.opcode.toString())
                        .append(this.comparedTo);
            }

            @Override
            public String toString() {
                return this.parameter.name + "." + this.columnIndex +
                        " " + this.opcode + " " + this.comparedTo;
            }
        }

        public final List<Comparison> comparisons = new ArrayList<>();

        /** Collect the comparisons among the conjuncts of a filter condition */
        public ComparisonsAnalyzer(DBSPExpression closure) {
            DBSPClosureExpression clo = closure.to(DBSPClosureExpression.class);
            Utilities.enforce(clo.parameters.length == 1);
            DBSPParameter param = clo.parameters[0];
            for (DBSPExpression conjunct : clo.body.conjuncts()) {
                DBSPBinaryExpression binary = conjunct.as(DBSPBinaryExpression.class);
                if (binary != null)
                    this.findComparison(binary, param);
            }
        }

        public boolean isEmpty() {
            return this.comparisons.isEmpty();
        }

        @Override
        public String toString() {
            return this.comparisons.toString();
        }

        /** Check if `expression` is a reference to a column (field) of a given `parameter`.
         * Return the column index if it is, or -1 otherwise. */
        public static int isColumn(DBSPExpression expression, DBSPParameter param) {
            DBSPFieldExpression field = expression.as(DBSPFieldExpression.class);
            if (field == null)
                return -1;
            DBSPDerefExpression deref = field.expression.as(DBSPDerefExpression.class);
            if (deref == null)
                return -1;
            DBSPVariablePath var = deref.expression.as(DBSPVariablePath.class);
            if (var == null)
                return -1;
            if (var.variable.equals(param.name))
                return field.fieldNo;
            return -1;
        }

        /** If `larger` is a column reference, create a new comparison and add it to the list
         *
         * @return True if the expression is a comparison that has been added. */
        boolean addIfRightIsColumn(DBSPExpression smaller, DBSPExpression larger, DBSPOpcode opcode, DBSPParameter param) {
            int index = isColumn(larger, param);
            if (index < 0)
                return false;
            Comparison comp = new Comparison(index, smaller, opcode, param);
            this.comparisons.add(comp);
            return true;
        }

        static DBSPOpcode inverse(DBSPOpcode opcode) {
            return switch (opcode) {
                case ADD -> DBSPOpcode.SUB;
                case SUB -> DBSPOpcode.ADD;
                case LT -> DBSPOpcode.GTE;
                case GTE -> DBSPOpcode.LT;
                case LTE -> DBSPOpcode.GT;
                case GT -> DBSPOpcode.LTE;
                default -> throw new InternalCompilerError(opcode.toString());
            };
        }

        /** If 'larger' is an expression that adds or subtracts a constant from a column, create a
         * new comparison and add it to the list.
         *
         * @return True if the expression is a comparison that has been added. */
        boolean addIfOffsetOfColumn(DBSPExpression smaller, DBSPExpression larger, DBSPOpcode opcode, DBSPParameter param) {
            DBSPBinaryExpression binary = larger.as(DBSPBinaryExpression.class);
            DBSPTimeAddSub ts = larger.as(DBSPTimeAddSub.class);
            DBSPOpcode binOpcode;
            DBSPExpression left;
            DBSPExpression right;
            if (binary != null) {
                binOpcode = binary.opcode;
                left = binary.left;
                right = binary.right;
            }
            else if (ts != null) {
                binOpcode = ts.opcode;
                left = ts.left;
                right = ts.right;
            }
            else {
                return false;
            }
            if (binOpcode != DBSPOpcode.ADD && binOpcode != DBSPOpcode.SUB)
                return false;
            DBSPOpcode inverse = inverse(binOpcode);
            int column = isColumn(left, param);
            if (column >= 0 && right.is(DBSPLiteral.class)) {
                // col + constant, col - constant
                DBSPExpression newSmaller =
                        ExpressionCompiler.makeBinaryExpression(larger.getNode(), larger.getType(),
                                inverse, smaller, right);
                Comparison comp = new Comparison(column, newSmaller, opcode, param);
                this.comparisons.add(comp);
                return true;
            }

            if (binOpcode == DBSPOpcode.SUB)
                return false;

            // constant + col
            column = isColumn(right, param);
            if (column >= 0 && left.is(DBSPLiteral.class)) {
                DBSPExpression newSmaller =
                        ExpressionCompiler.makeBinaryExpression(larger.getNode(), larger.getType(),
                                inverse, smaller, left);
                Comparison comp = new Comparison(column, newSmaller, opcode, param);
                this.comparisons.add(comp);
                return true;
            }

            return false;
        }

        /** If {@code binary} compares a column, or a column offset by a constant, with an
         * expression, add the comparison to the list. */
        void findComparison(DBSPBinaryExpression binary, DBSPParameter param) {
            switch (binary.opcode) {
                case LTE, LT -> {
                    DBSPOpcode inverse = inverse(binary.opcode);
                    if (!this.addIfRightIsColumn(binary.left, binary.right, inverse, param))
                        this.addIfOffsetOfColumn(binary.left, binary.right, inverse, param);
                }
                case GTE, GT -> {
                    if (!this.addIfRightIsColumn(binary.right, binary.left, binary.opcode, param))
                        this.addIfOffsetOfColumn(binary.right, binary.left, binary.opcode, param);
                }
                case EQ -> {
                    // The column may be on either side
                    if (!this.addIfRightIsColumn(binary.left, binary.right, binary.opcode, param)
                            && !this.addIfRightIsColumn(binary.right, binary.left, binary.opcode, param)
                            && !this.addIfOffsetOfColumn(binary.left, binary.right, binary.opcode, param))
                        this.addIfOffsetOfColumn(binary.right, binary.left, binary.opcode, param);
                }
                default -> { }
            }
        }

        /** Get all the expressions that are below the specified output column */
        List<DBSPExpression> getLowerBounds(int columnIndex) {
            return Linq.map(
                    Linq.where(this.comparisons, c -> c.columnIndex == columnIndex),
                    c -> c.comparedTo);
        }
    }
}
