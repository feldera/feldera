package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessRetainKeysOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperatorBase;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateZeroOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDelayOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeltaOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPHopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIncrementalConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPInputMapWithWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLagOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNowOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPositiveOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRankOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Linq;

import java.util.HashSet;
import java.util.Set;

/** Finds the output ports whose weights are guaranteed to be all positive.
 *
 * <ul>
 *   <li>A port that carries collections is definitely positive if every element of every
 *       collection that it produces has a positive weight.</li>
 *   <li>A port that carries deltas is definitely positive if the integral of its deltas is:
 *       after every step, every element of the integral has a positive weight.  A single delta
 *       can have negative weights: deleting a row from a table produces a delta with weight -1,
 *       and the table stays positive.</li>
 * </ul>
 *
 * <p>For an incremental operator, this analysis assumes that the integral of its output is the
 * result of the corresponding non-incremental operator applied to the integral of its input.
 * Operators that discard data below a waterline do not have this property, so their outputs are
 * never definitely positive.
 *
 * <p>A port that is not in {@code definitelyPositive} is not definitely positive.  Only ports
 * that carry collections or deltas can be in {@code definitelyPositive}. */
public class PositiveAnalysis extends CircuitVisitor {
    /** The ports that are definitely positive, as the class documentation defines it */
    private final Set<OutputPort> definitelyPositive = new HashSet<>();

    public PositiveAnalysis(DBSPCompiler compiler) {
        super(compiler);
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        this.definitelyPositive.clear();
        return super.startVisit(node);
    }

    /** True if {@code port} is definitely positive, as the class documentation defines it;
     * false if it is assumed to be able to have negative weights */
    public boolean isDefinitelyPositive(OutputPort port) {
        return this.definitelyPositive.contains(port);
    }

    private void setPositive(OutputPort port) {
        StreamKind kind = port.kind();
        if (kind == StreamKind.COLLECTION || kind == StreamKind.DELTA)
            this.definitelyPositive.add(port);
    }

    /** The output of the single-output {@code operator} is definitely positive */
    private void setPositive(DBSPSimpleOperator operator) {
        this.setPositive(operator.outputPort());
    }

    /** The output of {@code operator} is positive if all its inputs are */
    private void positiveIfAllInputsPositive(DBSPSimpleOperator operator) {
        if (Linq.all(operator.inputs, this::isDefinitelyPositive))
            this.setPositive(operator);
    }

    // Operators whose output is positive

    @Override
    public void postorder(DBSPSourceBaseOperator operator) {
        // A table, or the previous value of a recursive view, which ends with an implicit DISTINCT
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPInputMapWithWaterlineOperator operator) {
        // A table with LATENESS, and its errors
        for (int i = 0; i < operator.outputCount(); i++)
            this.setPositive(operator.getOutput(i));
    }

    /** True if the constant {@code value} has only positive weights */
    private static boolean hasPositiveWeights(DBSPExpression value) {
        if (value.is(DBSPIndexedZSetExpression.class))
            // Indexed Z-set constants are always empty
            return value.to(DBSPIndexedZSetExpression.class).isEmpty();
        DBSPZSetExpression zset = value.as(DBSPZSetExpression.class);
        return zset != null && Linq.all(zset.data.values(), weight -> weight > 0);
    }

    @Override
    public void postorder(DBSPConstantOperator operator) {
        if (hasPositiveWeights(operator.getFunction()))
            this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPIncrementalConstantOperator operator) {
        // The integral of the output is the constant
        if (hasPositiveWeights(operator.getFunction()))
            this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPNowOperator operator) {
        // One row
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPStreamDistinctOperator operator) {
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPDistinctOperator operator) {
        // The integral of the output is a set
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        // One row for each group
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        // One row for each group
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessRetainKeysOperator operator) {
        // One row for each group
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPAggregateOperatorBase operator) {
        // One row for each group
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPAggregateZeroOperator operator) {
        // One row
        this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPNestedOperator operator) {
        // Each output applies distinct to the stream it returns, as in MultisetAnalysis
        for (int i = 0; i < operator.outputCount(); i++)
            if (operator.hasOutput(i))
                this.setPositive(operator.getOutput(i));
    }

    // Operators whose output is positive if their inputs are

    @Override
    public void postorder(DBSPDifferentiateOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPDeltaOperator operator) {
        // Inside a recursive circuit, the integral of the output is the input
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPIntegrateOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPIndexedTopKOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPRankOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPRowNumberOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPLagOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPFilterOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPWindowOperator operator) {
        // The rows of input 0 whose key is in the window; input 1 has the bounds
        if (this.isDefinitelyPositive(operator.inputs.get(0)))
            this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPFlatMapIndexOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPDeindexOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPChainOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPHopOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPViewBaseOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPDelayOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPSumOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPJoinBaseOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPStarJoinBaseOperator operator) {
        this.positiveIfAllInputsPositive(operator);
    }

    @Override
    public void postorder(DBSPStreamAntiJoinOperator operator) {
        // The rows of the left input without a match on the right
        if (this.isDefinitelyPositive(operator.inputs.get(0)))
            this.setPositive(operator);
    }

    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        if (this.isDefinitelyPositive(operator.inputs.get(0)))
            this.setPositive(operator);
    }
}
