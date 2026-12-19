package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.annotation.RegionAnnotation;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.IPrimitive;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAccumulatorOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAggregateKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAsofJoinKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPChainAggregateKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPConsolidateOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDistinctKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralInputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralOutputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPJoinKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPLinearAggregateKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPReorderOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPTopKKernelOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPNoComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.HashString;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Replaces each operator with a group of {@link IPrimitive} operators.
 * In a recursive circuit the primitives run on the clock of the nested circuit.
 *
 * <p>The diagrams show the group of each operator.  {@code before} and {@code after} are the
 * integral before and after the step, and a dotted line joins the two halves of an integral. */
public class LowerToPrimitives extends CircuitCloneVisitor {
    /** Maps a region tag to the number of regions created with that tag */
    final Map<String, Integer> regionCount = new HashMap<>();

    public LowerToPrimitives(DBSPCompiler compiler) {
        super(compiler, false);
    }

    RegionAnnotation newRegion(DBSPSimpleOperator operator) {
        int id = this.regionCount.merge(operator.operation, 1, Integer::sum) - 1;
        return new RegionAnnotation(operator.operation, id);
    }

    /** The persistent id of the stream {@code port}: the global hash of its operator, followed
     * by the output number when it is not 0.  Null if the operator has no hash. */
    @Nullable
    static String streamId(OutputPort port) {
        HashString hash = OperatorHash.getHash(port.node(), true);
        if (hash == null)
            return null;
        return port.port() == 0 ? hash.toString() : hash + "." + port.port();
    }

    /** {@code id} followed by {@code suffix}, or null if {@code id} is null. */
    @Nullable
    static String extend(@Nullable String id, String suffix) {
        return id == null ? null : id + suffix;
    }

    /** Give {@code child}, one of the primitives that replace {@code parent}, the region
     * annotations of {@code parent}, then {@code region}, and the persistent id {@code id}.
     * Each primitive gets the id that dbsp gives to the same node, so the persistent ids
     * are the same with or without the lowering. */
    <T extends DBSPOperator> T inheritAnnotations(
            DBSPSimpleOperator parent, RegionAnnotation region, T child, @Nullable String id) {
        for (RegionAnnotation outer : parent.annotations.get(RegionAnnotation.class))
            child.addAnnotation(outer, DBSPOperator.class);
        child.addAnnotation(region, DBSPOperator.class);
        if (id != null)
            child.addAnnotation(new OperatorHash(new HashString(id), true), DBSPOperator.class);
        return child;
    }

    /** The chain aggregate keeps the integral of its output on a back-edge:
     * the kernel reads the changes of the input and the output before the step.
     * <pre>{@code
     *                                                 input
     *                                                   |
     *                                                   v
     *                                            [ Accumulator ]
     *                                                   | 1: changes
     *                                                   v
     * .....> [ IntegralOutput ] --before--> [ ChainAggregateKernel ] --> output
     * :                                                 |
     * :                                                 v
     * :                                          [ Accumulator ]
     * :                                                 | 0: spine
     * :                                                 v
     * :........................................ [ IntegralInput ]
     * }</pre> */
    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        OutputPort input = this.mapped(operator.input());
        if (input.kind() != StreamKind.DELTA) {
            super.postorder(operator);
            return;
        }
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        // dbsp names the integral of the output after the chain aggregate
        @Nullable String aggregate = streamId(operator.outputPort());
        @Nullable String integral = extend(aggregate, ".accintegral");
        var delta = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, input),
                extend(streamId(input), ".accumulator"));
        this.addOperator(delta);
        var previous = this.inheritAnnotations(operator, region,
                new DBSPIntegralOutputOperator(node, operator.outputType), integral);
        this.addOperator(previous);
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPChainAggregateKernelOperator(node, operator.init, operator.getClosureFunction(),
                        operator.outputType, delta.getOutput(1), previous.outputPort()),
                aggregate);
        this.addOperator(kernel);
        var output = this.inheritAnnotations(operator, region,
                new DBSPAccumulatorOperator(node, kernel.outputPort()),
                extend(streamId(kernel.outputPort()), ".accumulator"));
        this.addOperator(output);
        this.addOperator(this.inheritAnnotations(operator, region,
                new DBSPIntegralInputOperator(node, output.getOutput(0), previous), integral));
        this.map(operator.outputPort(), kernel.outputPort(), false);
    }

    /** Adds the two halves of the integral of {@code spine}, with the persistent id {@code id}.
     * Returns the input half, which produces the integral after the step; its
     * {@link DBSPIntegralInputOperator#output} produces the integral before the step. */
    DBSPIntegralInputOperator addIntegral(
            DBSPSimpleOperator parent, RegionAnnotation region, OutputPort spine, @Nullable String id) {
        CalciteRelNode node = parent.getRelNode();
        var before = this.inheritAnnotations(parent, region,
                new DBSPIntegralOutputOperator(node, spine.outputType()), id);
        this.addOperator(before);
        var after = this.inheritAnnotations(parent, region,
                new DBSPIntegralInputOperator(node, spine, before), id);
        this.addOperator(after);
        return after;
    }

    /** The incremental distinct: an accumulator and the two halves of the integral of the
     * input, and a kernel that reads the changes of the input and the input before the step.
     * <pre>{@code
     *                  input
     *                    |
     *                    v
     *             [ Accumulator ]
     *     0: spine  |         | 1: changes
     *               v         |
     *       [ IntegralInput ] |
     *               :         |
     *               v         |
     *      [ IntegralOutput ] |
     *       before  |         |
     *               v         v
     *           [ DistinctKernel ] --> output
     * }</pre> */
    @Override
    public void postorder(DBSPDistinctOperator operator) {
        OutputPort input = this.mapped(operator.input());
        // The distinct is IIncremental, so its input is a stream of changes
        Utilities.enforce(input.kind() == StreamKind.DELTA,
                () -> "Distinct " + operator + " reads " + input.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        var changes = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, input),
                extend(streamId(input), ".accumulator"));
        this.addOperator(changes);
        // dbsp names the integral of the input after the input stream
        var integral = this.addIntegral(
                operator, region, changes.getOutput(0), extend(streamId(input), ".shard_accintegral"));
        // The output of the distinct keeps the id of the distinct
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPDistinctKernelOperator(node, changes.getOutput(1), integral.output.outputPort()),
                streamId(operator.outputPort()));
        this.map(operator.outputPort(), kernel.outputPort(), true);
    }

    /** The incremental aggregate: the kernel reads the changes of the input, the input after the
     * step, and the output before the step.  The integral of the output is on a back-edge.
     * <pre>{@code
     *                                             input
     *                                               |
     *                                               v
     *                                        [ Accumulator ]
     *                             1: changes  |           | 0: spine
     *                                         |           v
     *                                         |   [ IntegralInput ]
     *                                         |           | after
     *                                         v           v
     * .....> [ IntegralOutput ] --before--> [  AggregateKernel  ] --> output
     * :                                               |
     * :                                               v
     * :                                        [ Accumulator ]
     * :                                               | 0: spine
     * :                                               v
     * :...................................... [ IntegralInput ]
     * }</pre> */
    @Override
    public void postorder(DBSPAggregateOperator operator) {
        OutputPort input = this.mapped(operator.input());
        // The aggregate is IIncremental, so its input is a stream of changes
        Utilities.enforce(input.kind() == StreamKind.DELTA,
                () -> "Aggregate " + operator + " reads " + input.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String aggregate = streamId(operator.outputPort());
        // dbsp names the integral of the output after the aggregate
        @Nullable String outputIntegral = extend(aggregate, ".integral");
        var changes = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, input),
                extend(streamId(input), ".accumulator"));
        this.addOperator(changes);
        // dbsp names the integral of the input after the input stream
        var inputIntegral = this.addIntegral(
                operator, region, changes.getOutput(0), extend(streamId(input), ".shard_accintegral"));
        var previous = this.inheritAnnotations(operator, region,
                new DBSPIntegralOutputOperator(node, operator.outputType), outputIntegral);
        this.addOperator(previous);
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPAggregateKernelOperator(node, operator.getOutputIndexedZSetType(),
                        operator.getAggregator(), operator.aggregateList,
                        changes.getOutput(1), inputIntegral.outputPort(), previous.outputPort()),
                aggregate);
        this.addOperator(kernel);
        var output = this.inheritAnnotations(operator, region,
                new DBSPAccumulatorOperator(node, kernel.outputPort()),
                extend(streamId(kernel.outputPort()), ".accumulator"));
        this.addOperator(output);
        this.addOperator(this.inheritAnnotations(operator, region,
                new DBSPIntegralInputOperator(node, output.getOutput(0), previous), outputIntegral));
        this.map(operator.outputPort(), kernel.outputPort(), false);
    }

    /** The linear aggregate keeps the integral of the sums of each group on a back-edge: the
     * kernel reads the changes of the input and the sums before the step.  Output 1 of the
     * kernel is the output of the aggregate.
     * <pre>{@code
     *                                                 input
     *                                                   |
     *                                                   v
     *                                            [ Accumulator ]
     *                                                   | 1: changes
     *                                                   v
     * .....> [ IntegralOutput ] --before--> [ LinearAggregateKernel ] --1: changes--> output
     * :                                                 | 0: sums
     * :                                                 v
     * :                                          [ Accumulator ]
     * :                                                 | 0: spine
     * :                                                 v
     * :........................................ [ IntegralInput ]
     * }</pre> */
    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        OutputPort input = this.mapped(operator.input());
        // The linear aggregate is IIncremental, so its input is a stream of changes
        Utilities.enforce(input.kind() == StreamKind.DELTA,
                () -> "Linear aggregate " + operator + " reads " + input.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String aggregate = streamId(operator.outputPort());
        // dbsp names the stream of the sums after the aggregate
        @Nullable String sums = extend(aggregate, "-weighted");
        @Nullable String integral = extend(sums, ".shard_accintegral");
        DBSPClosureExpression function = operator.getClosureFunction();
        DBSPTypeIndexedZSet outputType = operator.getOutputIndexedZSetType();
        var changes = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, input),
                extend(streamId(input), ".accumulator"));
        this.addOperator(changes);
        DBSPTypeIndexedZSet sumsType = DBSPLinearAggregateKernelOperator.sumsType(outputType, function);
        var previous = this.inheritAnnotations(operator, region,
                new DBSPIntegralOutputOperator(node, sumsType), integral);
        this.addOperator(previous);
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPLinearAggregateKernelOperator(node, outputType, function, operator.postProcess,
                        changes.getOutput(1), previous.outputPort()),
                aggregate);
        this.addOperator(kernel);
        var state = this.inheritAnnotations(operator, region,
                new DBSPAccumulatorOperator(node, kernel.getOutput(0)), extend(sums, ".accumulator"));
        this.addOperator(state);
        this.addOperator(this.inheritAnnotations(operator, region,
                new DBSPIntegralInputOperator(node, state.getOutput(0), previous), integral));
        this.map(operator.outputPort(), kernel.getOutput(1), false);
    }

    /** The atomic sum: an accumulator gathers the changes of all the inputs in the step, and a
     * consolidation of these changes is the output.  A Sum adds the inputs when there are
     * several.
     * <pre>{@code
     * input 0 ... input n
     *       |     |
     *       v     v
     *      [  Sum  ]
     *          |
     *          v
     *   [ Accumulator ]
     *          | 1: changes
     *          v
     *   [ Consolidate ] --> output
     * }</pre> */
    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        List<OutputPort> inputs = Linq.map(operator.inputs, this::mapped);
        if (inputs.get(0).kind() != StreamKind.DELTA) {
            super.postorder(operator);
            return;
        }
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String sum = streamId(operator.outputPort());
        OutputPort gathered = inputs.get(0);
        if (inputs.size() > 1) {
            var all = this.inheritAnnotations(operator, region, new DBSPSumOperator(node, inputs),
                    extend(sum, ".sum"));
            this.addOperator(all);
            gathered = all.outputPort();
        }
        var changes = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, gathered),
                extend(streamId(gathered), ".accumulator"));
        this.addOperator(changes);
        // The output of the atomic sum keeps the id of the atomic sum
        var consolidated = this.inheritAnnotations(operator, region,
                new DBSPConsolidateOperator(node, changes.getOutput(1)), sum);
        this.map(operator.outputPort(), consolidated.outputPort(), true);
    }

    /** The subtraction: the atomic sum of the left input and of the right input negated, so a
     * row that both inputs have in the step never reaches a reader.
     * <pre>{@code
     * left         right
     *   |            |
     *   |            v
     *   |        [ Negate ]
     *   v            |
     * [ AtomicSum ] <'
     *   |
     *   v
     * output
     * }</pre> */
    @Override
    public void postorder(DBSPSubtractOperator operator) {
        OutputPort left = this.mapped(operator.left());
        OutputPort right = this.mapped(operator.right());
        if (left.kind() != StreamKind.DELTA) {
            super.postorder(operator);
            return;
        }
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String difference = streamId(operator.outputPort());
        var negated = this.inheritAnnotations(operator, region,
                new DBSPNegateOperator(node, right), extend(difference, ".neg"));
        this.addOperator(negated);
        // The output of the subtraction keeps the id of the subtraction
        var sum = this.inheritAnnotations(operator, region,
                new DBSPAtomicSumOperator(node, left, negated.outputPort()), difference);
        this.map(operator.outputPort(), sum.outputPort(), true);
    }

    /** The incremental join of two streams of changes: the changes of L join R are
     * dL join R + L' join dR, where R holds the changes of the step and L' does not.  Each side
     * has an accumulator, whose output 1 is a snapshot of the changes of the step, and the two
     * halves of the integral of that accumulator.  Kernel {@code dl-r} joins the changes of the
     * left side with the right side after the step; kernel {@code l-dr} joins the left side
     * before the step with the changes of the right side.
     * <pre>{@code
     * left --> [ Accumulator ] --1: changes---> [ JoinKernel dl-r ] <----after----- [ IntegralInput ]
     *                 |                                  |                                  ^
     *                 | 0: spine                         v                                  | 0: spine
     *                 v                               [ Sum ] --> output                    |
     *         [ IntegralInput ]                          ^                                  |
     *                 :                                  |                                  |
     *                 v                                  |                                  |
     *        [ IntegralOutput ] ----before----> [ JoinKernel l-dr ] <--1: changes--- [ Accumulator ] <-- right
     * }</pre>
     *
     * @param function The function of the kernels: the key, the left value, and the right value
     *                 to the output. */
    void lowerJoin(DBSPJoinBaseOperator operator, DBSPClosureExpression function) {
        OutputPort left = this.mapped(operator.left());
        OutputPort right = this.mapped(operator.right());
        // The joins are IIncremental, so both inputs are streams of changes
        Utilities.enforce(left.kind() == StreamKind.DELTA && right.kind() == StreamKind.DELTA,
                () -> "Join " + operator + " reads " + left.kind() + " and " + right.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String join = streamId(operator.outputPort());
        // dbsp names the integral of an input after the input stream
        String integral = operator.balanced ? ".balanced.integral" : ".shard_accintegral";
        var leftChanges = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, left),
                extend(streamId(left), ".accumulator"));
        this.addOperator(leftChanges);
        var leftIntegral = this.addIntegral(
                operator, region, leftChanges.getOutput(0), extend(streamId(left), integral));
        var rightChanges = this.inheritAnnotations(operator, region, new DBSPAccumulatorOperator(node, right),
                extend(streamId(right), ".accumulator"));
        this.addOperator(rightChanges);
        var rightIntegral = this.addIntegral(
                operator, region, rightChanges.getOutput(0), extend(streamId(right), integral));
        var leftDelta = this.inheritAnnotations(operator, region,
                new DBSPJoinKernelOperator(node, function, operator.outputType,
                        leftChanges.getOutput(1), rightIntegral.outputPort()), extend(join, ".dl-r"));
        this.addOperator(leftDelta);
        var rightDelta = this.inheritAnnotations(operator, region,
                new DBSPJoinKernelOperator(node, function, operator.outputType,
                        leftIntegral.output.outputPort(), rightChanges.getOutput(1)), extend(join, ".l-dr"));
        this.addOperator(rightDelta);
        // The output of the join keeps the id of the join
        var sum = this.inheritAnnotations(operator, region,
                new DBSPSumOperator(node, leftDelta.outputPort(), rightDelta.outputPort()), join);
        this.map(operator.outputPort(), sum.outputPort(), true);
    }

    @Override
    public void postorder(DBSPJoinOperator operator) {
        this.lowerJoin(operator, operator.getClosureFunction());
    }

    @Override
    public void postorder(DBSPJoinIndexOperator operator) {
        this.lowerJoin(operator, operator.getClosureFunction());
    }

    /** The kernel function returns the optional output row: the filter and the map fold into
     * the join function. */
    @Override
    public void postorder(DBSPJoinFilterMapOperator operator) {
        DBSPClosureExpression function = LowerCircuitVisitor.lowerJoinFilterMapFunctions(
                this.compiler(), operator.getClosureFunction(), operator.filter, operator.map);
        this.lowerJoin(operator, function);
    }

    /** The antijoin: the rows of the left input whose key the right input does not have.  A
     * distinct and a join compute the rows of the left input whose key the right input has, and
     * the output is the atomic sum of the left input and of these rows negated, so a left row
     * whose key the right input has never reaches a reader.
     * <pre>{@code
     * left                    right
     *   |                       |
     *   |                       v
     *   |            [ MapIndex: the keys ]
     *   |                       |
     *   |                       v
     *   +----------.      [ Distinct ]
     *   |          |            |
     *   |          v            |
     *   |    [ JoinIndex ] <----'
     *   |          |
     *   |          v
     *   |     [ Negate ]
     *   |          |
     *   v          v
     * [    AtomicSum    ]
     *   |
     *   v
     * output
     * }</pre> */
    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        OutputPort left = this.mapped(operator.left());
        OutputPort right = this.mapped(operator.right());
        // The antijoin is IIncremental, so both inputs are streams of changes
        Utilities.enforce(left.kind() == StreamKind.DELTA && right.kind() == StreamKind.DELTA,
                () -> "Antijoin " + operator + " reads " + left.kind() + " and " + right.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String antijoin = streamId(operator.outputPort());
        DBSPVariablePath pair = right.getOutputIndexedZSetType().getKVRefType().var();
        DBSPClosureExpression keyOnly = new DBSPRawTupleExpression(
                pair.field(0).deref().applyClone(), new DBSPTupleExpression()).closure(pair);
        var keys = this.inheritAnnotations(operator, region,
                new DBSPMapIndexOperator(node, keyOnly, right), extend(antijoin, ".keys"));
        this.addOperator(keys);
        var distinct = this.inheritAnnotations(operator, region,
                new DBSPDistinctOperator(node, keys.outputPort()), extend(antijoin, ".distinct"));
        this.addOperator(distinct);
        // The join produces the rows of the left input whose key the right input has
        DBSPTypeIndexedZSet leftType = left.getOutputIndexedZSetType();
        DBSPVariablePath key = leftType.keyType.ref().var();
        DBSPVariablePath row = leftType.elementType.ref().var();
        DBSPVariablePath unit = new DBSPTypeTuple().ref().var();
        DBSPClosureExpression leftRow = new DBSPRawTupleExpression(
                key.deref().applyClone(), row.deref().applyClone()).closure(key, row, unit);
        var matched = this.inheritAnnotations(operator, region,
                new DBSPJoinIndexOperator(node, leftType, leftRow, left, distinct.outputPort(), false),
                extend(antijoin, ".join"));
        this.addOperator(matched);
        var negated = this.inheritAnnotations(operator, region,
                new DBSPNegateOperator(node, matched.outputPort()), extend(antijoin, ".neg"));
        this.addOperator(negated);
        // The output of the antijoin keeps the id of the antijoin
        var difference = this.inheritAnnotations(operator, region,
                new DBSPAtomicSumOperator(node, left, negated.outputPort()), antijoin);
        this.map(operator.outputPort(), difference.outputPort(), true);
    }

    /** The changes of a Reorder in this step, and its integral before the step. */
    record Ordered(OutputPort changes, OutputPort before) {}

    /** Adds a Reorder of {@code input} by {@code comparator}, which makes the output value columns
     * in {@code nullable} nullable, with the persistent id {@code id}; then the accumulator of the
     * Reorder and the two halves of its integral.
     * <pre>{@code
     *              input
     *                |
     *                v
     *           [ Reorder ]
     *                |
     *                v
     *         [ Accumulator ]
     * 0: spine  |         | 1: changes
     *           v         |
     *   [ IntegralInput ] |
     *           :         |
     *           v         |
     *  [ IntegralOutput ] |
     *           |         |
     *           v         v
     *        before    changes
     * }</pre> */
    Ordered addOrdered(DBSPSimpleOperator parent, RegionAnnotation region, OutputPort input,
                       DBSPComparatorExpression comparator, List<Integer> nullable, @Nullable String id) {
        CalciteRelNode node = parent.getRelNode();
        var reorder = this.inheritAnnotations(parent, region,
                new DBSPReorderOperator(node, comparator, nullable, input), id);
        this.addOperator(reorder);
        @Nullable String ordered = streamId(reorder.outputPort());
        var accumulator = this.inheritAnnotations(parent, region,
                new DBSPAccumulatorOperator(node, reorder.outputPort()), extend(ordered, ".accumulator"));
        this.addOperator(accumulator);
        var integral = this.addIntegral(
                parent, region, accumulator.getOutput(0), extend(ordered, ".shard_accintegral"));
        return new Ordered(accumulator.getOutput(1), integral.output.outputPort());
    }

    /** The incremental top-k: a Reorder orders the values of each key by the comparator of the
     * top-k, and the kernel reads the changes of the ordered stream and its integral before the
     * step.  Top-ks of one stream with one comparator share the Reorder and its integral.
     * <pre>{@code
     *              input
     *                |
     *                v
     *           [ Reorder ]
     *                |
     *                v
     *         [ Accumulator ]
     * 0: spine  |         | 1: changes
     *           v         |
     *   [ IntegralInput ] |
     *           :         |
     *           v         |
     *  [ IntegralOutput ] |
     *   before  |         |
     *           v         v
     *         [ TopKKernel ] --> output
     * }</pre> */
    @Override
    public void postorder(DBSPIndexedTopKOperator operator) {
        OutputPort input = this.mapped(operator.input());
        // The top-k is IIncremental, so its input is a stream of changes
        Utilities.enforce(input.kind() == StreamKind.DELTA,
                () -> "Top-k " + operator + " reads " + input.kind());
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String topK = streamId(operator.outputPort());
        DBSPComparatorExpression comparator = operator.getFunction().to(DBSPComparatorExpression.class);
        Ordered ordered = this.addOrdered(operator, region, input, comparator, List.of(), extend(topK, ".reorder"));
        // The output of the top-k keeps the id of the top-k
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPTopKKernelOperator(node, operator.numbering, operator.getFunction(), operator.limit,
                        operator.outputProducer, operator.getOutputIndexedZSetType(),
                        ordered.changes(), ordered.before()),
                topK);
        this.map(operator.outputPort(), kernel.outputPort(), true);
    }

    /** Adds the Reorder of one input of an ASOF join and its collections: value column
     * {@code time} first, ascending with NULL first, and nullable. */
    Ordered addOrderedByTime(DBSPAsofJoinOperator join, RegionAnnotation region, OutputPort input,
                             int time, @Nullable String id) {
        DBSPTypeTupleBase value = input.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        DBSPComparatorExpression byTime = new DBSPNoComparatorExpression(join.getRelNode(), value)
                .field(time, true, true);
        // The time is output value column 0
        List<Integer> nullable = value.getFieldType(time).mayBeNull ? List.of() : List.of(0);
        return this.addOrdered(join, region, input, byTime, nullable, id);
    }

    /** The time of a row of {@code input}: value column {@code time}, of type {@code type}. */
    DBSPClosureExpression timestamp(OutputPort input, int time, DBSPType type) {
        DBSPTypeTupleBase value = input.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        DBSPVariablePath row = value.ref().var();
        DBSPExpression field = row.deref().field(time).applyCloneIfNeeded();
        if (!field.getType().sameType(type))
            field = field.some();
        return field.closure(row);
    }

    /** The incremental ASOF join: for each input a Reorder that puts the time first, and its
     * collections; the kernel reads the changes of both inputs and both integrals before the
     * step.  Each integral is the pair of halves.
     * <pre>{@code
     *          left                          right
     *            |                             |
     *            v                             v
     *       [ Reorder ]                   [ Reorder ]
     *            |                             |
     *            v                             v
     *     [ Accumulator ]               [ Accumulator ]
     *   1: changes |  | 0: spine      0: spine |  | 1: changes
     *              |  v                        v  |
     *              | [ Integral ]   [ Integral ]  |
     *              |  | before          before |  |
     *              v  v                        v  v
     *     in 0 ----+  +--- in 2        in 3 ---+  +---- in 1
     *            [            AsofJoinKernel            ] --> output
     * }</pre> */
    @Override
    public void postorder(DBSPAsofJoinOperator operator) {
        OutputPort left = this.mapped(operator.left());
        OutputPort right = this.mapped(operator.right());
        // The ASOF join is IIncremental, so its inputs are streams of changes
        Utilities.enforce(left.kind() == StreamKind.DELTA && right.kind() == StreamKind.DELTA,
                () -> "ASOF join " + operator + " reads " + left.kind() + " and " + right.kind());
        Utilities.enforce(operator.isLeft, () -> "ASOF join " + operator + " is not a left join");
        CalciteRelNode node = operator.getRelNode();
        RegionAnnotation region = this.newRegion(operator);
        @Nullable String join = streamId(operator.outputPort());
        Ordered leftOrdered = this.addOrderedByTime(
                operator, region, left, operator.leftTimestampIndex, extend(join, ".left_reorder"));
        Ordered rightOrdered = this.addOrderedByTime(
                operator, region, right, operator.rightTimestampIndex, extend(join, ".right_reorder"));
        // Both times have one type, nullable when either input's time is
        DBSPType leftTime = left.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class)
                .getFieldType(operator.leftTimestampIndex);
        DBSPType rightTime = right.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class)
                .getFieldType(operator.rightTimestampIndex);
        DBSPType time = leftTime.withMayBeNull(leftTime.mayBeNull || rightTime.mayBeNull);
        Utilities.enforce(time.sameType(rightTime.withMayBeNull(time.mayBeNull)),
                () -> "ASOF join " + operator + " compares times of types " + leftTime + " and " + rightTime);
        // The output of the ASOF join keeps the id of the ASOF join
        var kernel = this.inheritAnnotations(operator, region,
                new DBSPAsofJoinKernelOperator(node, operator.getOutputZSetType(), operator.getFunction(),
                        this.timestamp(left, operator.leftTimestampIndex, time),
                        this.timestamp(right, operator.rightTimestampIndex, time),
                        operator.comparator, operator.isLeft,
                        leftOrdered.changes(), rightOrdered.changes(), leftOrdered.before(), rightOrdered.before()),
                join);
        this.map(operator.outputPort(), kernel.outputPort(), true);
    }
}
