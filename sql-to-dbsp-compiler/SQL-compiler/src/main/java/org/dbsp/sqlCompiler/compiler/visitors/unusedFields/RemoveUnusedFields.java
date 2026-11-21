package org.dbsp.sqlCompiler.compiler.visitors.unusedFields;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.compiler.backend.RustCircuitPass;
import org.dbsp.sqlCompiler.circuit.annotation.IsProjection;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.compiler.AnalyzedSet;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregateList;
import org.dbsp.sqlCompiler.ir.aggregate.IAggregate;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPEqualityComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPNoComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFlatmap;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Analyze functions in operators and discover unused fields.
 * Rewrite such operators as a composition of a map followed by a version of the original operator.
 *
 * <p>An unused field is a field of an input parameter which does not affect the output of the function.
 * An example is f = |x| x.1.  Here x.0 is an unused fields.
 * Such functions are decomposed into two functions such that f = g(h),
 * where h is a projection which removes the unused field h = |x| x.1 in this case
 * and g is a compressed version of the function f, g = |x| x.0 in this case.
 * Most of this work is done by the {@link FindUsedFields} visitor.
 */
public class RemoveUnusedFields extends CircuitCloneVisitor {
    public final FindUsedFields find;
    final AnalyzedSet<DBSPOperator> operatorsAnalyzed;
    /** Functions analyzed before which have no unused fields.  An operator whose inputs
     * changed is a new operator with the same function, which needs no new analysis. */
    final AnalyzedSet<DBSPExpression> fullyUsedFunctions;
    private Map<Long, List<List<Integer>>> nativeMapFields = Map.of();

    public RemoveUnusedFields(DBSPCompiler compiler, AnalyzedSet<DBSPOperator> operatorsAnalyzed) {
        super(compiler, false);
        this.find = new FindUsedFields(compiler);
        this.operatorsAnalyzed = operatorsAnalyzed;
        this.fullyUsedFunctions = new AnalyzedSet<>();
    }

    OutputPort getProjection(CalciteRelNode node, FieldUseMap fieldMap, OutputPort input) {
        OutputPort source = this.mapped(input);
        if (!fieldMap.hasUnusedFields())
            return source;

        DBSPType inputType = input.getOutputIndexedZSetType().getKVRefType();
        DBSPVariablePath var = inputType.var();
        DBSPExpression field1 = var.field(1).deref();
        boolean nullable = field1.getType().mayBeNull;
        List<DBSPExpression> resultFields = Linq.map(fieldMap.deref().getUsedFields(),
                f -> field1.deepCopy().unwrapIfNullable(field1.getNode(), "Field should not be NULL")
                        .field(f).applyCloneIfNeeded());
        DBSPExpression rightSide = new DBSPTupleExpression(resultFields, nullable);
        if (nullable)
            rightSide = new DBSPIfExpression(node, field1.is_null(), rightSide.getType().none(), rightSide);

        DBSPRawTupleExpression raw = new DBSPRawTupleExpression(
                DBSPTupleExpression.flatten(var.field(0).deref()),
                rightSide);
        DBSPClosureExpression projection = raw.closure(var);

        DBSPMapIndexOperator map = new DBSPMapIndexOperator(node, projection, source);
        this.addOperator(map);
        return map.outputPort();
    }

    boolean done(DBSPSimpleOperator operator) {
        return this.operatorsAnalyzed.done(operator);
    }

    /** True if the operator or its function were analyzed before */
    boolean done(DBSPSimpleOperator operator, DBSPClosureExpression function) {
        return this.done(operator) || this.fullyUsedFunctions.contains(function);
    }

    /** Record that the analysis of 'function' found no unused fields */
    void noUnusedFields(DBSPClosureExpression function) {
        this.fullyUsedFunctions.done(function);
    }

    boolean processStarJoin(DBSPStarJoinBaseOperator join) {
        DBSPClosureExpression joinFunction = join.getClosureFunction();
        if (this.done(join, joinFunction))
            return false;
        var useMap = this.find.findUsedFields(joinFunction);

        RewriteFields rw = useMap.getFieldRewriter(this.compiler, 1);
        List<FieldUseMap> useMaps = new ArrayList<>();
        boolean anyUnused = false;
        for (int i = 1; i < joinFunction.parameters.length; i++) {
            FieldUseMap map = rw.getUseMap(joinFunction.parameters[i]);
            if (map.hasUnusedFields(1))
                anyUnused = true;
            useMaps.add(map);
        }
        if (!anyUnused) {
            this.noUnusedFields(joinFunction);
            return false;
        }

        List<OutputPort> narrow = new ArrayList<>();
        for (int i = 0; i < join.inputs.size(); i++) {
            OutputPort port = getProjection(join.getRelNode(), useMaps.get(i), join.inputs.get(i));
            narrow.add(port);
        }

        // Parameter 0 does not emit fields in the body of the function, leave it unchanged
        rw.parameterFullyUsed(joinFunction.parameters[0]);
        DBSPClosureExpression newJoinFunction = rw.rewriteClosure(joinFunction);
        DBSPSimpleOperator replacement =
                join.withFunctionAndInputs(newJoinFunction, narrow);
        this.map(join, replacement);
        return true;
    }

    boolean processJoin(DBSPJoinBaseOperator join) {
        DBSPClosureExpression joinFunction = join.getClosureFunction();
        if (this.done(join, joinFunction))
            return false;
        var useMap = this.find.findUsedFields(joinFunction);

        Utilities.enforce(joinFunction.parameters.length == 3);
        DBSPParameter left = joinFunction.parameters[1];
        DBSPParameter right = joinFunction.parameters[2];

        RewriteFields rw = useMap.getFieldRewriter(this.compiler, 1);
        FieldUseMap leftRemap = rw.getUseMap(left);
        FieldUseMap rightRemap = rw.getUseMap(right);
        if (!leftRemap.hasUnusedFields(1) && !rightRemap.hasUnusedFields(1)) {
            this.noUnusedFields(joinFunction);
            return false;
        }

        OutputPort leftMap = getProjection(join.getRelNode(), leftRemap, join.left());
        OutputPort rightMap = getProjection(join.getRelNode(), rightRemap, join.right());

        // Parameter 0 does not emit fields in the body of the function, leave it unchanged
        rw.parameterFullyUsed(joinFunction.parameters[0]);
        DBSPClosureExpression newJoinFunction = rw.rewriteClosure(joinFunction);
        DBSPSimpleOperator replacement =
                join.withFunctionAndInputs(newJoinFunction, leftMap, rightMap);
        this.map(join, replacement);
        return true;
    }

    @Override
    public void postorder(DBSPAsofJoinOperator join) {
        boolean done = false;
        DBSPClosureExpression joinFunction = join.getClosureFunction();
        if (!this.done(join)) {
            // Make up a new function which always uses the timestamp fields
            Utilities.enforce(joinFunction.parameters.length == 3);
            DBSPParameter left = joinFunction.parameters[1];
            DBSPParameter right = joinFunction.parameters[2];
            DBSPTupleExpression tuple = joinFunction.body.to(DBSPTupleExpression.class);
            Utilities.enforce(tuple.fields != null);
            DBSPExpression[] extra = new DBSPExpression[tuple.size() + 2];
            System.arraycopy(tuple.fields, 0, extra, 0, tuple.size());
            extra[tuple.size()] = left.asVariable().deref().field(join.leftTimestampIndex);
            extra[tuple.size() + 1] = right.asVariable().deref().field(join.rightTimestampIndex);
            DBSPClosureExpression fakeFunction = new DBSPTupleExpression(extra).closure(joinFunction.parameters);
            var useMap = this.find.findUsedFields(fakeFunction);
            RewriteFields rw = useMap.getFieldRewriter(this.compiler, 1);
            FieldUseMap leftRemap = rw.getUseMap(left);
            FieldUseMap rightRemap = rw.getUseMap(right);
            if (leftRemap.hasUnusedFields(1) || rightRemap.hasUnusedFields(1)) {
                // Parameter 0 does not emit fields in the body of the function, leave it unchanged
                rw.parameterFullyUsed(joinFunction.parameters[0]);
                OutputPort leftMap = getProjection(join.getRelNode(), leftRemap, join.left());
                OutputPort rightMap = getProjection(join.getRelNode(), rightRemap, join.right());
                DBSPClosureExpression newJoinFunction = rw.rewriteClosure(joinFunction);
                int leftTimestampIndex = leftRemap.deref().getNewIndex(join.leftTimestampIndex);
                int rightTimestampIndex = rightRemap.deref().getNewIndex(join.rightTimestampIndex);
                DBSPSimpleOperator replacement =
                        new DBSPAsofJoinOperator(join.getRelNode(), join.getOutputZSetType(),
                                newJoinFunction, leftTimestampIndex, rightTimestampIndex,
                                join.comparator, join.isLeft, leftMap, rightMap);
                this.map(join, replacement);
                done = true;
            }
        }

        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPJoinIndexOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPStarJoinOperator join) {
        boolean done = this.processStarJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPStarJoinIndexOperator join) {
        boolean done = this.processStarJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPJoinOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPLeftJoinOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPLeftJoinIndexOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPLeftJoinFilterMapOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    @Override
    public void postorder(DBSPJoinFilterMapOperator join) {
        boolean done = this.processJoin(join);
        if (!done)
            super.postorder(join);
    }

    /** Given an operator with an IndexedZSet input, project the value part
     * to keep only the specified fields */
    DBSPMapIndexOperator projectValue(DBSPUnaryOperator operator, FieldUseMap fm) {
        OutputPort source = this.mapped(operator.input());
        DBSPClosureExpression projection = Objects.requireNonNull(fm.getProjection(1));
        // This projection is only for the values of the input indexed Z-set, we need an identity
        // projection for the keys

        DBSPVariablePath var = operator.input().getOutputIndexedZSetType().getKVRefType().var();
        projection = new DBSPRawTupleExpression(
                ExpressionCompiler.expandTuple(var.getNode(), var.field(0).deref()),
                projection.call(var.field(1)))
                .reduce(this.compiler)
                .closure(var);

        int size = operator.getType().getToplevelFieldCount();
        DBSPMapIndexOperator adjust = new DBSPMapIndexOperator(operator.getRelNode(), projection, source)
                .addAnnotation(new IsProjection(size), DBSPMapIndexOperator.class);
        this.addOperator(adjust);
        return adjust;
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        DBSPClosureExpression closure = operator.getClosureFunction();
        if (this.done(operator, closure)) {
            super.postorder(operator);
            return;
        }
        Utilities.enforce(closure.parameters.length == 1);
        var useMap = this.find.findUsedFields(closure);

        if (!useMap.hasUnusedFields(1)) {
            this.noUnusedFields(closure);
            super.postorder(operator);
            return;
        }
        // closure = compressed \circ projection
        RewriteFields rw = useMap.getFieldRewriter(this.compiler, 1);
        FieldUseMap fm = rw.getUseMap(closure.parameters[0]);
        DBSPClosureExpression compressed = rw.rewriteClosure(closure);
        if (EquivalenceContext.equiv(closure, compressed)) {
            // This optimization achieves nothing
            this.noUnusedFields(closure);
            super.postorder(operator);
            return;
        }

        DBSPMapIndexOperator adjust = this.projectValue(operator, fm);
        DBSPSimpleOperator result = new DBSPAggregateLinearPostprocessOperator(
                operator.getRelNode(), operator.getOutputIndexedZSetType(), compressed,
                operator.postProcess, adjust.outputPort());
        this.map(operator, result);
    }

    /** Mark in 'rowFields' the fields of the sorted row that the comparator reads.
     * @return false if the comparator is not a chain of field comparisons. */
    static boolean setComparedFieldsToUsed(DBSPComparatorExpression comparator, FieldUseMap rowFields) {
        while (!comparator.is(DBSPNoComparatorExpression.class)) {
            DBSPFieldComparatorExpression byField = comparator.as(DBSPFieldComparatorExpression.class);
            if (byField == null)
                return false;
            rowFields.setUsed(byField.fieldNo);
            comparator = byField.source;
        }
        return true;
    }

    /** Rebuild a chain of field comparisons over the row type with the unused fields removed. */
    static DBSPComparatorExpression remapComparedFields(
            DBSPComparatorExpression comparator, FieldUseMap rowFields, DBSPType newRowType) {
        if (comparator.is(DBSPNoComparatorExpression.class))
            return new DBSPNoComparatorExpression(comparator.getNode(), newRowType);
        DBSPFieldComparatorExpression byField = comparator.to(DBSPFieldComparatorExpression.class);
        DBSPComparatorExpression source = remapComparedFields(byField.source, rowFields, newRowType);
        int newFieldNo = rowFields.getNewIndex(byField.fieldNo);
        return new DBSPFieldComparatorExpression(
                byField.getNode(), source, newFieldNo, byField.ascending, byField.nullsFirst);
    }

    @Override
    public void postorder(DBSPIndexedTopKOperator operator) {
        // The TopK reads its input row both with 3 functions: the comparator, the equalityComparator,
        // and the outputProducer
        DBSPComparatorExpression comparator = operator.getFunction().as(DBSPComparatorExpression.class);
        DBSPComparatorExpression equality = operator.equalityComparator.comparator;
        if (comparator == null || this.done(operator)) {
            super.postorder(operator);
            return;
        }

        DBSPClosureExpression producer = operator.outputProducer
                .ensureTree(this.compiler).to(DBSPClosureExpression.class);
        Utilities.enforce(producer.parameters.length == 2);
        ParameterFieldUse useMap = this.find.findUsedFields(producer);
        // The rank (parameter 0) is a scalar; mark it used
        useMap.get(producer.parameters[0]).setUsed();
        FieldUseMap rowUse = useMap.get(producer.parameters[1]);
        FieldUseMap rowFields = rowUse.deref();
        if (!setComparedFieldsToUsed(comparator, rowFields) || // Marks used fields in rowUse
            !setComparedFieldsToUsed(equality, rowFields) || // Marks used fields in rowUse
            !rowUse.hasUnusedFields(1)) {
            super.postorder(operator);
            return;
        }

        RewriteFields rw = useMap.getFieldRewriter(this.compiler, 1);
        DBSPClosureExpression newProducer = rw.rewriteClosure(producer);
        DBSPMapIndexOperator adjust = this.projectValue(operator, rowUse);
        DBSPType newRowType = adjust.getOutputIndexedZSetType().elementType;
        DBSPComparatorExpression newComparator = remapComparedFields(comparator, rowFields, newRowType);
        DBSPEqualityComparatorExpression newEquality = new DBSPEqualityComparatorExpression(
                operator.equalityComparator.getNode(), remapComparedFields(equality, rowFields, newRowType));
        DBSPSimpleOperator result = new DBSPIndexedTopKOperator(
                operator.getRelNode(), operator.numbering, newComparator, operator.limit,
                newEquality, newProducer, adjust.outputPort())
                .copyAnnotations(operator);
        this.map(operator, result);
    }

    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        DBSPFlatmap flatmap = operator.getFunction().as(DBSPFlatmap.class);
        if (flatmap == null) {
            // At this point in the compilation process we expect all FlatMapOperators to have a Flatmap expression.
            // Later there will be FlatMapOperators introduced to
            // represent chains including Filters.
            super.postorder(operator);
            return;
        }

        // Search for unused fields in the DBSPFlatmap expression
        DBSPTypeTuple inputTuple = operator.input().getOutputZSetElementType().to(DBSPTypeTuple.class);
        FindUsedFields find = new FindUsedFields(this.compiler);
        var useMap = find.findUsedFields(flatmap.collectionExpression);
        FieldUseMap map = useMap.get(flatmap.collectionExpression.parameters[0]).deref();
        for (int index: flatmap.passthroughIndexes) {
            map.setUsed(index);
        }
        if (!map.hasUnusedFields(1)) {
            super.postorder(operator);
            return;
        }

        // Project away the unused fields before the flatmap operator
        int size = inputTuple.getToplevelFieldCount();
        DBSPClosureExpression projection = Objects.requireNonNull(map.borrow().getProjection(1));
        OutputPort source = this.mapped(operator.input());
        DBSPSimpleOperator adjust = new DBSPMapOperator(operator.getRelNode(), projection, source)
                .addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
        this.addOperator(adjust);
        RewriteFields fieldRewriter = useMap.getFieldRewriter(this.compiler, 1);
        DBSPClosureExpression collectionExpression = fieldRewriter.rewriteClosure(flatmap.collectionExpression);

        // Correct the DBSPFLatmap to account for the removed fields
        List<Integer> indexes = Linq.map(flatmap.passthroughIndexes, map::getNewIndex);
        DBSPFlatmap replacement = new DBSPFlatmap(flatmap.getNode(),
                Objects.requireNonNull(map.compressedType(1)).to(DBSPTypeTuple.class),
                collectionExpression, indexes, flatmap.postProcess, flatmap.ordinalityIndexType,
                flatmap.isOuter, flatmap.shuffle);

        DBSPSimpleOperator result = new DBSPFlatMapOperator(
                operator.getRelNode(), replacement, operator.getOutputZSetType(), adjust.outputPort());
        this.map(operator, result);
    }

    @Override
    public void postorder(DBSPStreamAggregateOperator operator) {
        if (this.done(operator)) {
            super.postorder(operator);
            return;
        }
        var list = operator.aggregateList;
        if (list == null) {
            // This can only happen for ORDER BY when --ignoreOrder is not supplied
            super.postorder(operator);
            return;
        }

        Map<IAggregate, ParameterFieldUse> useMaps = new HashMap<>();
        FieldUseMap fum = new FieldUseMap(list.rowVar.getType(), false);
        // FindUnusedFields converts closures to trees, so it allocates new aggregates
        List<IAggregate> treeified = new ArrayList<>();
        for (IAggregate aggregate: list.aggregates) {
            FindUsedFields finder = new FindUsedFields(this.compiler);
            FindUsedFields.AggregateUseMap used = finder.computeUsedFields(aggregate);
            Utilities.putNew(useMaps, used.aggregate(), used.useMap());
            treeified.add(used.aggregate());
            fum = fum.reduce(used.useMap().get(used.parameter()));
        }

        if (!fum.hasUnusedFields(1)) {
            super.postorder(operator);
            return;
        }

        List<IAggregate> results = new ArrayList<>();
        for (IAggregate aggregate: treeified) {
            ParameterFieldUse useMap = Utilities.getExists(useMaps, aggregate);
            for (DBSPParameter param: aggregate.getRowVariableReferences()) {
                useMap.updateParameterValue(param, fum);
            }
            RewriteFields fieldRewriter = useMap.getFieldRewriter(this.compiler, 1);
            IAggregate rewritten = fieldRewriter.apply(aggregate)
                    .to(IAggregate.class);
            results.add(rewritten);
        }

        DBSPVariablePath rowVar = new DBSPVariablePath(list.rowVar.variable,
                Objects.requireNonNull(fum.compressedType(1)));
        DBSPMapIndexOperator adjust = this.projectValue(operator, fum);
        DBSPAggregateList newList = new DBSPAggregateList(operator.aggregateList.getNode(), rowVar, results);
        DBSPSimpleOperator result = new DBSPStreamAggregateOperator(operator.getRelNode(), operator.getOutputIndexedZSetType(),
                null, newList, adjust.outputPort())
                .copyAnnotations(operator);
        this.map(operator, result);
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        if (operator.hasAnnotation(a -> a.is(IsProjection.class))
                || !operator.getFunction().is(DBSPClosureExpression.class)
                || this.done(operator, operator.getClosureFunction())) {
            // avoid infinite recursion
            super.postorder(operator);
            return;
        }

        DBSPClosureExpression closure = operator.getClosureFunction();
        Utilities.enforce(closure.parameters.length == 1);
        var useMap = this.mapFieldUse(closure);
        int size = closure.getType().getToplevelFieldCount();

        if (operator.input().outputType().is(DBSPTypeZSet.class)) {
            if (!useMap.hasUnusedFields(1)) {
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }
            DBSPClosureExpression projection = this.projectMapInput(closure, useMap, 1);
            DBSPClosureExpression compressed = this.rebindMapInput(closure, useMap, 1);

            if (EquivalenceContext.equiv(closure, projection) ||
                    EquivalenceContext.equiv(closure, compressed)) {
                // This optimization achieves nothing
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }
            OutputPort source = this.mapped(operator.input());
            DBSPSimpleOperator adjust = new DBSPMapOperator(operator.getRelNode(), projection, source)
                    .addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
            this.addOperator(adjust);

            DBSPSimpleOperator result = new DBSPMapOperator(
                    operator.getRelNode(), compressed, operator.getOutputZSetType(), adjust.outputPort());
            this.map(operator, result);
        } else {
            if (!useMap.hasUnusedFields(2)) {
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }
            // closure = compressed \circ projection
            DBSPClosureExpression compressed = this.rebindMapInput(closure, useMap, 2);
            if (EquivalenceContext.equiv(closure, compressed)) {
                // This optimization achieves nothing
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }

            OutputPort source = this.mapped(operator.input());
            DBSPClosureExpression projection = this.projectMapInput(closure, useMap, 2);
            DBSPSimpleOperator adjust = new DBSPMapIndexOperator(operator.getRelNode(), projection, source)
                    .addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
            this.addOperator(adjust);
            DBSPSimpleOperator result = new DBSPMapOperator(
                    operator.getRelNode(), compressed, operator.getOutputZSetType(), adjust.outputPort());
            this.map(operator, result);
        }
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        // almost identical to the Map case
        if (operator.hasAnnotation(a -> a.is(IsProjection.class))
                || this.done(operator, operator.getClosureFunction())) {
            // avoid infinite recursion
            super.postorder(operator);
            return;
        }

        DBSPClosureExpression closure = operator.getClosureFunction();
        Utilities.enforce(closure.parameters.length == 1);
        var useMap = this.mapFieldUse(closure);
        int size = closure.getType().getToplevelFieldCount();

        if (operator.input().outputType().is(DBSPTypeZSet.class)) {
            if (!useMap.hasUnusedFields(1)) {
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }
            DBSPClosureExpression compressed = this.rebindMapInput(closure, useMap, 1);
            OutputPort source = this.mapped(operator.input());
            DBSPClosureExpression projection = this.projectMapInput(closure, useMap, 1);
            if (EquivalenceContext.equiv(compressed, closure)) {
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }

            DBSPSimpleOperator adjust = new DBSPMapOperator(operator.getRelNode(), projection, source)
                    .addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
            this.addOperator(adjust);

            DBSPSimpleOperator result = new DBSPMapIndexOperator(
                    operator.getRelNode(), compressed, operator.getOutputIndexedZSetType(), adjust.outputPort());
            this.map(operator, result);
        } else {
            if (!useMap.hasUnusedFields(2)) {
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }
            // closure = compressed \circ projection
            DBSPClosureExpression projection = this.projectMapInput(closure, useMap, 2);
            if (EquivalenceContext.equiv(closure, projection) ||
                    EquivalenceContext.equiv(closure, projection)) {
                // This optimization achieves nothing
                this.noUnusedFields(closure);
                super.postorder(operator);
                return;
            }

            DBSPClosureExpression compressed = this.rebindMapInput(closure, useMap, 2);
            OutputPort source = this.mapped(operator.input());
            DBSPSimpleOperator adjust = new DBSPMapIndexOperator(operator.getRelNode(), projection, source)
                    .copyAnnotations(operator)
                    .addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
            this.addOperator(adjust);
            DBSPSimpleOperator result = new DBSPMapIndexOperator(
                    operator.getRelNode(), compressed, operator.getOutputIndexedZSetType(), adjust.outputPort());
            this.map(operator, result);
        }
    }

    private DBSPClosureExpression projectMapInput(DBSPClosureExpression closure, ParameterFieldUse use, int depth) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.narrowMapInput(this.compiler, closure, this.nativeMapFields.get(closure.id), true);
        return Objects.requireNonNull(use.get(closure.parameters[0]).getProjection(depth));
    }

    private DBSPClosureExpression rebindMapInput(DBSPClosureExpression closure, ParameterFieldUse use, int depth) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.narrowMapInput(this.compiler, closure, this.nativeMapFields.get(closure.id), false);
        return use.getFieldRewriter(this.compiler, depth).rewriteClosure(closure);
    }

    private ParameterFieldUse mapFieldUse(DBSPClosureExpression closure) {
        if (!this.compiler.options.ioOptions.rustOptimizerPasses)
            return this.find.findUsedFields(closure);
        var paths = Objects.requireNonNull(this.nativeMapFields.get(closure.id));
        return ParameterFieldUse.fromPaths(closure.parameters[0], paths);
    }

    @Override
    public Token startVisit(IDBSPOuterNode circuit) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            this.nativeMapFields = RustCircuitPass.mapFieldDependencies(this.compiler, circuit.to(DBSPCircuit.class),
                    map -> map.getFunction() instanceof DBSPClosureExpression function
                            && !map.hasAnnotation(a -> a.is(IsProjection.class))
                            && !this.operatorsAnalyzed.contains(map) && !this.fullyUsedFunctions.contains(function));
        return super.startVisit(circuit);
    }
}
