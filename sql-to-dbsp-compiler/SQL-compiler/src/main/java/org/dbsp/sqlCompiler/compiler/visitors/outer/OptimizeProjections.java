package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.apache.calcite.util.Pair;
import org.dbsp.sqlCompiler.circuit.annotation.IsProjection;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateZeroOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApplyOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDelayOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.compiler.AnalyzedSet;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.RustCircuitPass;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.DetectShuffle;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Expensive;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerRewriteVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Projection;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Substitution;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.FieldUseMap;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.FindUsedFields;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.ParameterFieldUse;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.RewriteFields;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPDeclaration;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregateList;
import org.dbsp.sqlCompiler.ir.aggregate.IAggregate;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFlatmap;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Maybe;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Optimizes projections (Map or MapIndex) following various other operators.
 * TODO: unify this with OptimizeProjectionsVisitor */
public class OptimizeProjections extends CircuitCloneWithGraphsVisitor {
    /** If true only optimize projections after joins */
    final boolean onlyProjections;
    final AnalyzedSet<DBSPOperator> operatorsAnalyzed;

    public OptimizeProjections(DBSPCompiler compiler, boolean onlyProjections,
                               CircuitGraphs graphs, AnalyzedSet<DBSPOperator> operatorsAnalyzed) {
        super(compiler, graphs);
        this.onlyProjections = onlyProjections;
        this.operatorsAnalyzed = operatorsAnalyzed;
    }

    private DBSPClosureExpression compose(DBSPClosureExpression before, DBSPClosureExpression after) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.composeProjection(this.compiler, before, after);
        return after.applyAfter(this.compiler, before, Maybe.YES);
    }

    @Nullable
    private DBSPClosureExpression tryCompose(DBSPClosureExpression before, DBSPClosureExpression after) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.tryComposeProjection(this.compiler, before, after);
        return after.shouldInlineComposition(this.compiler, before)
                ? after.applyAfter(this.compiler, before, Maybe.YES) : null;
    }

    @Nullable
    private DBSPClosureExpression composeIndexed(DBSPClosureExpression before, DBSPClosureExpression after) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.composeIndexedProjection(this.compiler, before, after, this.onlyProjections);
        boolean expensive = Expensive.isExpensive(this.compiler, before);
        Projection projection = new Projection(this.compiler);
        projection.apply(after);
        if (!expensive || (before.body.is(DBSPBaseTupleExpression.class) && projection.isProjection)) {
            var argument = new DBSPRawTupleExpression(before.body.field(0).borrow(), before.body.field(1).borrow());
            return after.call(argument).reduce(this.compiler).closure(before.parameters);
        }
        if (this.onlyProjections)
            return null;
        DBSPVariablePath pair = before.body.type.var();
        var borrowed = new DBSPRawTupleExpression(pair.field(0).borrow(), pair.field(1).borrow());
        var apply = new DBSPLetExpression(after.parameters[0].asVariable(), borrowed, after.body);
        return new DBSPLetExpression(pair, before.body, apply).closure(before.parameters);
    }

    boolean done(DBSPOperator operator) {
        return this.operatorsAnalyzed.done(operator);
    }

    boolean canMergeSource(OutputPort source, int size) {
        if (!this.onlyProjections)
            return true;
        IsProjection proj = source.node().annotations.first(IsProjection.class);
        if (proj == null)
            return true;
        return proj.outputSize > size;
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        int inputFanout = this.getGraph().getFanout(operator.input().node());
        if (inputFanout != 1 || this.done(operator)) {
            super.postorder(operator);
            return;
        }
        OutputPort source = this.mapped(operator.input());
        int size = operator.outputType().getToplevelFieldCount();
        if (source.node().is(DBSPMapOperator.class) && this.canMergeSource(source, size)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("Map -> MapIndex")
                    .newline();
            // mapIndex(map) = mapIndex
            DBSPClosureExpression sourceFunction = source.simpleNode().getClosureFunction();
            DBSPClosureExpression afterFunction = operator.getClosureFunction();
            DBSPClosureExpression newFunction = this.tryCompose(sourceFunction, afterFunction);
            if (newFunction != null) {
                CalciteRelNode node = operator.getRelNode().after(source.node().getRelNode());
                DBSPSimpleOperator result = new DBSPMapIndexOperator(
                        node, newFunction, operator.getOutputIndexedZSetType(), source.node().inputs.get(0))
                        .copyAnnotations(operator).copyAnnotations(source.simpleNode());
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPMapIndexOperator.class) && this.canMergeSource(source, size)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("MapIndex -> MapIndex")
                    .newline();
            // mapIndex(mapIndex) = mapIndex
            DBSPClosureExpression sourceFunction = source.simpleNode().getClosureFunction();
            DBSPClosureExpression thisFunction = operator.getClosureFunction();
            if (thisFunction.parameters.length != 1)
                throw new InternalCompilerError("Expected closure with 1 parameter", operator);

            var newFunction = this.composeIndexed(sourceFunction, thisFunction);
            if (newFunction == null) {
                super.postorder(operator);
                return;
            }
            CalciteRelNode node = operator.getRelNode().after(source.node().getRelNode());
            DBSPSimpleOperator result = new DBSPMapIndexOperator(
                    node, newFunction, operator.getOutputIndexedZSetType(), source.node().inputs.get(0))
                    .copyAnnotations(operator).copyAnnotations(source.simpleNode());
            this.map(operator, result);
            return;
        } else if ((source.node().is(DBSPIntegrateOperator.class)) ||
                source.node().is(DBSPDifferentiateOperator.class) ||
                source.node().is(DBSPDelayOperator.class) ||
                source.node().is(DBSPNegateOperator.class) ||
                source.node().is(DBSPNoopOperator.class)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                    .newline();
            // For all such operators we can swap them with the mapindex
            List<OutputPort> newSources = new ArrayList<>();
            for (OutputPort sourceSource: source.node().inputs) {
                DBSPSimpleOperator newProjection = operator
                        .withInputs(Linq.list(sourceSource), true)
                        .copyAnnotations(operator)
                        .to(DBSPSimpleOperator.class);
                newSources.add(newProjection.outputPort());
                this.addOperator(newProjection);
            }
            DBSPSimpleOperator result = source.simpleNode()
                    .withInputs(newSources, true)
                    .to(DBSPSimpleOperator.class);
            this.map(operator, result, operator != result);
            return;
        } else if (source.node().is(DBSPStreamAggregateOperator.class)) {
            DBSPStreamAggregateOperator aggregate = source.node().to(DBSPStreamAggregateOperator.class);
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                    .newline();
            Projection projection = new Projection(this.compiler(), true, true);
            projection.apply(operator.getFunction());
            if (!projection.isProjection || aggregate.aggregateList == null) {
                super.postorder(operator);
                return;
            }
            boolean replaced = this.processAggregate(aggregate, operator);
            if (!replaced)
                super.postorder(operator);
            return;
        } else if (source.node().is(DBSPIndexedTopKOperator.class)) {
            DBSPIndexedTopKOperator topK = source.node().to(DBSPIndexedTopKOperator.class);
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                    .newline();
            Projection projection = new Projection(this.compiler(), true, true);
            projection.apply(operator.getFunction());
            if (!projection.isProjection) {
                super.postorder(operator);
                return;
            }
            boolean replaced = this.processTopK(topK, operator);
            if (!replaced)
                super.postorder(operator);
            return;
        } else {
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (!this.onlyProjections || projection.isProjection) {
                if (source.node().is(DBSPJoinOperator.class)
                        || source.node().is(DBSPLeftJoinOperator.class)
                        || source.node().is(DBSPStreamJoinOperator.class)
                        || source.node().is(DBSPStarJoinOperator.class)) {
                    Logger.INSTANCE.belowLevel(this, 2)
                            .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                            .newline();
                    DBSPSimpleOperator result = OptimizeProjectionVisitor.mapIndexAfterJoin(
                            this.compiler(), source.simpleNode(), operator);
                    this.map(operator, result);
                    return;
                } else if (source.node().is(DBSPJoinIndexOperator.class)
                        || source.node().is(DBSPLeftJoinIndexOperator.class)
                        || source.node().is(DBSPStreamJoinIndexOperator.class)
                        || source.node().is(DBSPStarJoinIndexOperator.class)) {
                    Logger.INSTANCE.belowLevel(this, 2)
                            .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                            .newline();
                    DBSPSimpleOperator result = OptimizeProjectionVisitor.mapIndexAfterJoinIndex(
                            this.compiler(), source.simpleNode(), operator);
                    this.map(operator, result);
                    return;
                }
            }
            if (projection.isProjection &&
                    (source.node().is(DBSPAntiJoinOperator.class)
                    || source.node().is(DBSPStreamAntiJoinOperator.class))) {
                Logger.INSTANCE.belowLevel(this, 2)
                        .appendSupplier(() -> source.simpleNode().operation + " -> MapIndex")
                        .newline();
                DBSPBinaryOperator join = source.node().to(DBSPBinaryOperator.class);
                OutputPort left = join.left();
                OutputPort right = join.right();

                DBSPClosureExpression proj = operator.getClosureFunction();
                // We must preserve keys unchanged, but we can project away any values
                Pair<DBSPClosureExpression, DBSPClosureExpression> split = this.splitClosure(proj);

                OutputPort leftPort = left;
                if (!RemoveIdentityOperators.isIdentityFunction(split.left)) {
                    // Identical index operators on both sides
                    DBSPSimpleOperator leftIndex = new DBSPMapIndexOperator(operator.getRelNode(),
                            split.left, left).addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
                    this.addOperator(leftIndex);
                    leftPort = leftIndex.outputPort();
                }

                // On the right of the antijoin we can drop all value fields, but we only do this if
                // the right input of the antijoin does not have other outputs.
                OutputPort rightPort = right;
                DBSPClosureExpression closure = keysOnly(right.getOutputIndexedZSetType());
                if (!RemoveIdentityOperators.isIdentityFunction(closure)) {
                    DBSPSimpleOperator rightIndex = new DBSPMapIndexOperator(operator.getRelNode(),
                            closure, right).addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
                    this.addOperator(rightIndex);
                    rightPort = rightIndex.outputPort();
                }

                DBSPSimpleOperator newJoin = join
                        .withInputs(Linq.list(leftPort, rightPort), false)
                        .to(DBSPSimpleOperator.class);
                if (newJoin.outputType.sameType(join.outputType)) {
                    super.postorder(operator);
                    return;
                }

                // Now project the keys after the join
                if (RemoveIdentityOperators.isIdentityFunction(split.right)) {
                    this.map(operator, newJoin);
                } else {
                    if (newJoin != join)
                        this.addOperator(newJoin);
                    DBSPSimpleOperator result = new DBSPMapIndexOperator(operator.getRelNode(),
                            split.right, newJoin.outputPort());
                    this.map(operator, result);
                }
                return;
            }
        }
        super.postorder(operator);
    }

    /** Split a closure that produces elements of an IndexedZSet into two closures
     * that compose to the same result.
     * @param closure  A closure with signature (A, B) -> (C, D)
     * @return         A pair of closures.
     *                 The first one has signature (A, B) -> (A, D).  First component is identity.
     *                 The second one has signature (A, D) -> (C, D).  Second component is identity.
     *                 The assumption is that C only depends on A, but not on B.
     */
    Pair<DBSPClosureExpression, DBSPClosureExpression> splitClosure(DBSPClosureExpression closure) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.splitAntijoinProjection(this.compiler, closure);
        Utilities.enforce(closure.parameters.length == 1);
        final DBSPParameter param = closure.parameters[0];
        final DBSPTypeRawTuple paramType = param.getType().to(DBSPTypeRawTuple.class);

        final DBSPRawTupleExpression tuple = closure.body.to(DBSPRawTupleExpression.class);
        Utilities.enforce(tuple.fields != null);
        Utilities.enforce(tuple.fields.length == 2);
        DBSPVariablePath var0 = param.asVariable();
        // Check that C does not depend on B, i.e., var0.1
        InnerVisitor dependsOnB = new InnerVisitor(this.compiler) {
            @Override
            public void postorder(DBSPFieldExpression expression) {
                if (expression.fieldNo == 1) {
                    if (expression.expression.is(DBSPVariablePath.class)) {
                        DBSPVariablePath var = expression.expression.to(DBSPVariablePath.class);
                        Utilities.enforce(!var0.variable.equals(var.variable),
                                () -> "splitClosure cannot decompose closure " + closure);
                    }
                }
            }
        };
        dependsOnB.apply(tuple.fields[0]);

        final DBSPExpression v00 = var0.field(0).deref();
        final DBSPExpression flat;
        if (v00.getType().is(DBSPTypeTupleBase.class))
            flat = new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var0.field(0).deref()), false);
        else
            flat = v00.applyCloneIfNeeded();
        DBSPClosureExpression first =
                new DBSPRawTupleExpression(flat, tuple.fields[1].applyCloneIfNeeded()).closure(param);

        // Use same name as parameter
        DBSPVariablePath var1 = new DBSPVariablePath(param.name, new DBSPTypeRawTuple(
                paramType.tupFields[0],
                tuple.fields[1].getType().ref()));
        // The variable has a different type from the parameter.
        // References to the parameter are not free variables in 'tuple'.
        ReplaceFreeVariable replace = new ReplaceFreeVariable(this.compiler, var1);
        DBSPExpression replaced = replace.apply(tuple.fields[0]).to(DBSPExpression.class);
        DBSPClosureExpression second = new DBSPRawTupleExpression(
                replaced.applyCloneIfNeeded(),
                new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var1.field(1).deref()), false))
                .closure(var1);

        return new Pair<>(first, second);
    }

    DBSPClosureExpression keysOnly(DBSPTypeIndexedZSet paramType) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.antijoinProjection(this.compiler, paramType, null);
        DBSPVariablePath var = paramType.getKVRefType().var();
        return new DBSPRawTupleExpression(
                        new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.field(0).deref()), false),
                        new DBSPTupleExpression()).closure(var);
    }

    private DBSPClosureExpression projectAntijoinValue(DBSPTypeIndexedZSet input, DBSPClosureExpression projection) {
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.antijoinProjection(this.compiler, input, projection);
        DBSPVariablePath pair = input.getKVRefType().var();
        return new DBSPRawTupleExpression(
                ExpressionCompiler.expandTuple(projection.getNode(), pair.field(0).deref()),
                projection.call(pair).reduce(this.compiler)).closure(pair);
    }

    /** Replace all references to the (only) free variable with another variable */
    static class ReplaceFreeVariable extends InnerRewriteVisitor {
        final Substitution<DBSPVariablePath, DBSPVariablePath> newParam;
        final ResolveReferences resolver;
        final DBSPVariablePath replacement;

        protected ReplaceFreeVariable(DBSPCompiler compiler, DBSPVariablePath replacement) {
            super(compiler, false);
            this.newParam = new Substitution<>();
            this.replacement = replacement;
            this.resolver = new ResolveReferences(compiler, true);
        }

        @Override
        protected boolean rewritesTypes() {
            return false;
        }

        @Override
        public VisitDecision preorder(DBSPVariablePath var) {
            IDBSPDeclaration declaration = this.resolver.reference.get(var);
            if (declaration == null) {
                this.map(var, this.replacement);
                return VisitDecision.STOP;
            }
            return super.preorder(var);
        }

        @Override
        public void startVisit(IDBSPInnerNode node) {
            this.resolver.apply(node);
            super.startVisit(node);
        }
    }

    @Override
    public void postorder(DBSPDeindexOperator operator) {
        OutputPort source = this.mapped(operator.input());
        if (source.node().is(DBSPMapIndexOperator.class)) {
            DBSPMapIndexOperator index = source.node().to(DBSPMapIndexOperator.class);
            OutputPort input = index.input();
            DBSPClosureExpression function = index.getClosureFunction();
            // The function that computes only the value of the index
            DBSPClosureExpression value = function.body.field(1)
                    .reduce(this.compiler)
                    .closure(function.parameters);
            if (input.outputType().is(DBSPTypeZSet.class) &&
                    RemoveIdentityOperators.isIdentityFunction(value)) {
                // deindex(mapindex) = nothing
                this.map(operator, input.node().to(DBSPSimpleOperator.class));
                return;
            }
            // deindex(mapindex(f)) = map(value of f)
            DBSPSimpleOperator result = new DBSPMapOperator(operator.getRelNode(), value, input);
            this.map(operator, result);
            return;
        }
        super.postorder(operator);
    }

    public void postorder(DBSPApplyOperator operator) {
        OutputPort source = this.mapped(operator.input());
        int inputFanout = this.getGraph().getFanout(operator.input().node());
        if (source.node().is(DBSPApplyOperator.class) &&
                inputFanout == 1 && !this.done(operator)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("Apply -> Apply")
                    .newline();
            DBSPApplyOperator apply = source.node().to(DBSPApplyOperator.class);
            // apply(apply) = apply
            DBSPClosureExpression expression = apply.getClosureFunction();
            DBSPClosureExpression newFunction = this.compose(expression, operator.getClosureFunction());
            DBSPSimpleOperator result = new DBSPApplyOperator(
                    operator.getRelNode(), newFunction, operator.outputType,
                    apply.inputs.get(0), apply.comment);
            this.map(operator, result);
            return;
        }
        super.postorder(operator);
    }

    private ParameterFieldUse indexProjectionFields(DBSPMapIndexOperator map) {
        DBSPClosureExpression function = map.getClosureFunction();
        Utilities.enforce(function.parameters.length == 1);
        if (this.compiler.options.ioOptions.rustOptimizerPasses)
            return RustCircuitPass.indexProjectionFields(this.compiler, this.getCircuit(), map);
        return new FindUsedFields(this.compiler).findUsedFields(function);
    }

    /** Process an aggregate followed by a MapIndex operator; return 'true' if the operators
     * required changes, false if they are unchanged.  When the operator requires change,
     * it is inserted in the circuit and map is remapped to the new operator. */
    boolean processAggregate(DBSPStreamAggregateOperator aggregate, DBSPMapIndexOperator map) {
        DBSPClosureExpression function = map.getClosureFunction();
        ParameterFieldUse uses = this.indexProjectionFields(map);
        FieldUseMap useMap = uses.get(function.parameters[0]);
        FieldUseMap valueUse = useMap.field(1);
        DBSPTypeIndexedZSet ix = aggregate.getOutputIndexedZSetType();

        if (valueUse.hasUnusedFields(1)) {
            List<Integer> usedFields = valueUse.deref().getUsedFields();
            // We must determine whether we can remove any aggregates from the aggregate list.
            // An aggregate can be removed if none of the fields it is producing are needed.
            final List<IAggregate> used = new ArrayList<>();
            {
                int index = 0;
                for (IAggregate agg : Objects.requireNonNull(aggregate.aggregateList).aggregates) {
                    if (usedFields.contains(index))
                        used.add(agg);
                    index++;
                }
            }
            if (used.size() < aggregate.aggregateList.aggregates.size()) {
                // Build a new aggregate which only generates the used fields
                DBSPAggregateList list = new DBSPAggregateList(
                        aggregate.aggregateList.getNode(), aggregate.aggregateList.rowVar, used);
                DBSPType elementType = list.getType().to(DBSPTypeFunction.class).resultType;
                DBSPStreamAggregateOperator newAggregate = new DBSPStreamAggregateOperator(
                        aggregate.getRelNode(), new DBSPTypeIndexedZSet(ix.getNode(), ix.keyType, elementType),
                        null, list, aggregate.input());
                this.addOperator(newAggregate);

                // Synthesize a MapIndex after the aggregate which fills the removed spaces with the
                // "zeros" from the removed aggregates
                DBSPVariablePath var = newAggregate.getOutputIndexedZSetType().getKVRefType().var();
                int index = 0;
                int newAggregateIndex = 0;
                final List<DBSPExpression> fields = new ArrayList<>();
                for (IAggregate agg : Objects.requireNonNull(aggregate.aggregateList).aggregates) {
                    if (usedFields.contains(index)) {
                        fields.add(var.field(1).deref().field(newAggregateIndex));
                        newAggregateIndex++;
                    } else {
                        fields.add(agg.getEmptySetResult());
                    }
                    index++;
                }

                DBSPClosureExpression closure = new DBSPRawTupleExpression(
                        new DBSPTupleExpression(DBSPTypeTuple.flatten(var.field(0).deref()), false),
                        new DBSPTupleExpression(fields, false))
                        .closure(var);
                DBSPMapIndexOperator filler = new DBSPMapIndexOperator(map.getRelNode(), closure, newAggregate.outputPort());
                this.addOperator(filler);

                DBSPSimpleOperator rewritten = map.withInputs(Linq.list(filler.outputPort()), false)
                        .to(DBSPSimpleOperator.class);
                this.map(map, rewritten);
                return true;
            }
        }
        return false;
    }

    /** Process a TopK followed by a MapIndex operator; return 'true' if the operators
     * required changes, false if they are unchanged.  When the
     * operators require change, they are inserted in the circuit and map is replaced. */
    boolean processTopK(DBSPIndexedTopKOperator topK, DBSPMapIndexOperator map) {
        DBSPClosureExpression topKClosure = topK.outputProducer
                .ensureTree(this.compiler).to(DBSPClosureExpression.class);
        DBSPTupleExpression produced = topKClosure.body.as(DBSPTupleExpression.class);
        if (produced == null || produced.fields == null || produced.getType().mayBeNull)
            return false;

        DBSPClosureExpression function = map.getClosureFunction();
        ParameterFieldUse uses = this.indexProjectionFields(map);
        FieldUseMap useMap = uses.get(function.parameters[0]);
        useMap.setUsed(0);
        if (!useMap.hasUnusedFields(2))
            return false;

        List<Integer> keptOutputs = useMap.field(1).deref().getUsedFields();
        List<DBSPExpression> kept = Linq.map(keptOutputs, i -> produced.fields[i].deepCopy());
        DBSPClosureExpression newProducer = new DBSPTupleExpression(kept, false).closure(topKClosure.parameters);
        DBSPSimpleOperator newTopK = new DBSPIndexedTopKOperator(topK.getRelNode(), topK.numbering,
                topK.getFunction(), topK.limit, topK.equalityComparator, newProducer, topK.input())
                .copyAnnotations(topK).to(DBSPSimpleOperator.class);
        this.addOperator(newTopK);

        RewriteFields rewriter = uses.getFieldRewriter(this.compiler, 2);
        DBSPClosureExpression post = rewriter.rewriteClosure(function);
        DBSPSimpleOperator result = new DBSPMapIndexOperator(map.getRelNode(), post, newTopK.outputPort())
                .copyAnnotations(map).to(DBSPSimpleOperator.class);
        this.map(map, result);
        return true;
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        if (this.done(operator)) {
            super.postorder(operator);
            return;
        }
        OutputPort source = this.mapped(operator.input());
        int inputFanout = this.getGraph().getFanout(operator.input().node());

        int size = operator.outputType().getToplevelFieldCount();
        if (source.node().is(DBSPJoinFilterMapOperator.class) && inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (!this.onlyProjections || projection.isProjection) {
                // map(joinFilter) = joinFilter
                DBSPJoinFilterMapOperator jfm = source.node().to(DBSPJoinFilterMapOperator.class);
                DBSPClosureExpression newMap = operator.getClosureFunction();
                if (jfm.map != null) {
                    newMap = this.compose(jfm.map.to(DBSPClosureExpression.class), newMap);
                }
                DBSPSimpleOperator result = new DBSPJoinFilterMapOperator(
                        jfm.getRelNode(), operator.getOutputZSetType(), jfm.getFunction(),
                        jfm.filter, newMap, jfm.left(), jfm.right(), jfm.balanced)
                        .copyAnnotations(operator).copyAnnotations(source.node()).to(DBSPSimpleOperator.class);
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPStarJoinFilterMapOperator.class) && inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (!this.onlyProjections || projection.isProjection) {
                // map(joinFilter) = joinFilter
                DBSPStarJoinFilterMapOperator jfm = source.node().to(DBSPStarJoinFilterMapOperator.class);
                DBSPClosureExpression newMap = operator.getClosureFunction();
                if (jfm.map != null) {
                    newMap = this.compose(jfm.map.to(DBSPClosureExpression.class), newMap);
                }
                DBSPSimpleOperator result = new DBSPStarJoinFilterMapOperator(
                        jfm.getRelNode(), operator.getOutputZSetType(), jfm.getClosureFunction(),
                        jfm.filter, newMap, jfm.inputs)
                        .copyAnnotations(operator).copyAnnotations(source.node()).to(DBSPSimpleOperator.class);
                this.map(operator, result);
                return;
            }
        } else if ((source.node().is(DBSPStreamJoinOperator.class)
                || source.node().is(DBSPLeftJoinOperator.class)
                || source.node().is(DBSPJoinOperator.class)
                || source.node().is(DBSPStarJoinOperator.class)) &&
                inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (!this.onlyProjections || projection.isProjection) {
                DBSPSimpleOperator result = OptimizeProjectionVisitor.mapAfterJoin(
                        this.compiler(), source.simpleNode(), operator);
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPAsofJoinOperator.class) && inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (projection.isProjection) {
                // Only combine with pure projections
                DBSPSimpleOperator result = OptimizeProjectionVisitor.mapAfterJoin(
                        this.compiler(), source.simpleNode(), operator);
                this.map(operator, result);
                return;
            }
        } else if ((source.node().is(DBSPJoinIndexOperator.class)
                || source.node().is(DBSPStreamJoinIndexOperator.class)
                || source.node().is(DBSPLeftJoinIndexOperator.class)
                || source.node().is(DBSPStarJoinIndexOperator.class)) &&
                        inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (!this.onlyProjections || projection.isProjection) {
                DBSPSimpleOperator result = OptimizeProjectionVisitor.mapAfterJoinIndex(
                        this.compiler(), source.simpleNode(), operator);
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPFlatMapOperator.class)
                && operator.getFunction().is(DBSPClosureExpression.class) && inputFanout == 1) {
            DBSPFlatmap sourceFlatmap = source.simpleNode().getFunction().as(DBSPFlatmap.class);
            var shuffle = DetectShuffle.analyze(this.compiler, operator.getClosureFunction());
            if (sourceFlatmap != null && shuffle != null) {
                Logger.INSTANCE.belowLevel(this, 2)
                        .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                        .newline();
                shuffle = shuffle.after(sourceFlatmap.shuffle);
                DBSPExpression newFunction = sourceFlatmap.withShuffle(shuffle);
                DBSPSimpleOperator result = source.simpleNode()
                        .withFunction(newFunction, operator.outputType)
                        .to(DBSPSimpleOperator.class);
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPMapOperator.class) && inputFanout == 1 &&
                this.canMergeSource(source, size) &&
                source.simpleNode().getFunction().is(DBSPClosureExpression.class)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("Map -> Map")
                    .newline();
            DBSPClosureExpression sourceFunction = source.simpleNode().getClosureFunction();
            DBSPClosureExpression afterFunction = operator.getClosureFunction();
            DBSPClosureExpression newFunction = this.tryCompose(sourceFunction, afterFunction);
            if (newFunction != null) {
                DBSPSimpleOperator result = source.simpleNode()
                        .withFunction(newFunction, operator.outputType)
                        .to(DBSPSimpleOperator.class);
                this.map(operator, result);
                return;
            }
        } else if (source.node().is(DBSPDeindexOperator.class) && inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            DBSPClosureExpression expression = source.simpleNode().getClosureFunction();
            DBSPClosureExpression newFunction = this.compose(expression, operator.getClosureFunction());
            OutputPort input = source.simpleNode().inputs.get(0);
            DBSPSimpleOperator result =
                    new DBSPMapOperator(source.node().getRelNode(), newFunction, input);
            this.map(operator, result);
            return;
        } else if ((source.node().is(DBSPIntegrateOperator.class) && (inputFanout == 1)) ||
                source.node().is(DBSPDifferentiateOperator.class) ||
                source.node().is(DBSPDelayOperator.class) ||
                source.node().is(DBSPNegateOperator.class) ||
                source.node().is(DBSPSumOperator.class) ||
                source.node().is(DBSPAtomicSumOperator.class) ||
                source.node().is(DBSPSubtractOperator.class) ||
                source.node().is(DBSPNoopOperator.class)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            if (source.node().is(DBSPSumOperator.class)
                    || source.node().is(DBSPSubtractOperator.class)
                    || source.node().is(DBSPAtomicSumOperator.class)) {
                Projection projection = new Projection(this.compiler(), true, true);
                projection.apply(operator.getFunction());
                if (!projection.isProjection) {
                    // swapping arbitrary maps with sum is not sound
                    // since it may apply operations like div by 0 to tuples that may never appear
                    super.postorder(operator);
                    return;
                }
            }

            // For all such operators we can swap them with the map
            List<OutputPort> newSources = new ArrayList<>();
            for (OutputPort sourceSource: source.node().inputs) {
                DBSPSimpleOperator newProjection = operator
                        .withInputs(Linq.list(sourceSource), true)
                        .to(DBSPSimpleOperator.class);
                newSources.add(newProjection.outputPort());
                this.addOperator(newProjection);
            }
            DBSPSimpleOperator result = source.simpleNode()
                    .withInputs(newSources, true)
                    .to(DBSPSimpleOperator.class);
            this.map(operator, result, operator != result);
            return;
        } else if (source.node().is(DBSPAggregateZeroOperator.class) && inputFanout == 1) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            Projection projection = new Projection(this.compiler(), true, true);
            projection.apply(operator.getFunction());
            if (!projection.isProjection) {
                super.postorder(operator);
                return;
            }
            DBSPAggregateZeroOperator zero = source.node().to(DBSPAggregateZeroOperator.class);
            DBSPSimpleOperator newProjection = operator
                    .withInputs(Linq.list(zero.input()), true).to(DBSPSimpleOperator.class);
            this.addOperator(newProjection);
            DBSPExpression newZero = operator.getClosureFunction()
                    .call(zero.getFunction().borrow())
                    .reduce(this.compiler);
            DBSPAggregateZeroOperator result = new DBSPAggregateZeroOperator(
                    zero.getRelNode(), newZero, newProjection.outputPort());
            this.map(operator, result);
            return;
        }

        if (source.node().is(DBSPAntiJoinOperator.class) || source.node().is(DBSPStreamAntiJoinOperator.class)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(() -> source.simpleNode().operation + " -> Map")
                    .newline();
            DBSPBinaryOperator join = source.node().to(DBSPBinaryOperator.class);
            Projection projection = new Projection(this.compiler());
            projection.apply(operator.getFunction());
            if (projection.isProjection && inputFanout == 1) {
                OutputPort left = join.left();
                OutputPort right = join.right();

                DBSPClosureExpression proj = operator.getClosureFunction();
                // We must preserve keys unchanged, but we can project away any values
                var computeValue = this.projectAntijoinValue(left.getOutputIndexedZSetType(), proj);

                OutputPort leftPort = left;
                if (!RemoveIdentityOperators.isIdentityFunction(computeValue)) {
                    // Identical index operators on both sides
                    DBSPSimpleOperator leftIndex = new DBSPMapIndexOperator(operator.getRelNode(),
                            computeValue, left).addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
                    this.addOperator(leftIndex);
                    leftPort = leftIndex.outputPort();
                }

                // On the right of the antijoin we can drop all value fields, but we only do this if
                // the right input of the antijoin does not have other outputs.
                OutputPort rightPort = right;
                DBSPClosureExpression closure = keysOnly(join.right().getOutputIndexedZSetType());
                if (!RemoveIdentityOperators.isIdentityFunction(closure)) {
                    DBSPSimpleOperator rightIndex = new DBSPMapIndexOperator(operator.getRelNode(),
                            closure, right).addAnnotation(new IsProjection(size), DBSPSimpleOperator.class);
                    this.addOperator(rightIndex);
                    rightPort = rightIndex.outputPort();
                }

                DBSPSimpleOperator newJoin = join.withInputs(Linq.list(leftPort, rightPort), false)
                        .to(DBSPSimpleOperator.class);
                if (newJoin.outputType.sameType(join.outputType)) {
                    super.postorder(operator);
                    return;
                }

                // Now project the keys after the join
                if (newJoin != join)
                    this.addOperator(newJoin);
                DBSPSimpleOperator result = new DBSPDeindexOperator(
                        operator.getRelNode(), newJoin.getFunctionNode(), newJoin.outputPort());
                this.map(operator, result);
                return;
            }
        }
        super.postorder(operator);
    }
}
