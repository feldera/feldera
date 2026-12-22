package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessRetainKeysOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPInputMapWithWaterlineOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainKeysOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainNValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.SeparateIntegrators;
import org.dbsp.util.graph.Port;

import java.util.HashMap;
import java.util.Map;

/** Check if all GC operators have an obvious operator they apply to */
public class StrayGC extends CircuitWithGraphsVisitor {
    /** Maps each port that has a value-retention operator to that operator. */
    final Map<OutputPort, DBSPOperator> valueRetainers = new HashMap<>();
    /** Maps each port that has a key-retention operator to that operator. */
    final Map<OutputPort, DBSPOperator> keyRetainers = new HashMap<>();

    public StrayGC(DBSPCompiler compiler, CircuitGraphs g) {
        super(compiler, g);
    }

    /** Check that 'operator' is the only retention of its kind attached to
     * its source.
     * The same operator can be visited twice, hence the identity test. */
    void checkSingleRetainer(DBSPBinaryOperator operator,
                             Map<OutputPort, DBSPOperator> retainers, String what) {
        DBSPOperator previous = retainers.put(operator.left(), operator);
        if (previous != null && previous != operator) {
            throw new InternalCompilerError(
                    "Operators " + previous + " and " + operator +
                    " both garbage-collect the " + what + " of " + operator.left().operator +
                    "; the runtime honors only one " + what + " retention condition per trace");
        }
    }

    /** Check that the retain operator invokes the runtime function variant that
     * matches its data source: input tables require the non-accumulate variant,
     * everything else the accumulate_ one.  The wrong variant makes the
     * operator a silent no-op. */
    void checkAccumulate(DBSPBinaryOperator operator, boolean accumulate) {
        boolean input = operator.left().operator.is(DBSPInputMapWithWaterlineOperator.class);
        if (input && accumulate)
            throw new InternalCompilerError(
                    "Operator " + operator + " garbage-collects an input table " +
                    "and must use the non-accumulate variant");
        if (!input && !accumulate)
            throw new InternalCompilerError(
                    "Operator " + operator + " garbage-collects a trace inside the " +
                    "accumulate framework and must use the accumulate_ variant");
    }

    /** Check that an operator keeps the integral that {@code operator} garbage-collects: the
     * producer of the stream, when it holds the integrator of its output, or a consumer that
     * keeps an integral of that input. */
    void check(DBSPBinaryOperator operator) {
        OutputPort left = operator.left();
        // An input table with a primary key keeps the integral of its contents
        if (left.operator.is(DBSPInputMapWithWaterlineOperator.class))
            return;
        if (left.isSimpleNode() && SeparateIntegrators.hasPostIntegrator(left.simpleNode()))
            return;
        for (Port<DBSPOperator> consumer : this.getGraph().getSuccessors(left.operator)) {
            DBSPOperator node = consumer.node();
            if (!node.is(DBSPSimpleOperator.class))
                // TODO: Give up for now
                return;
            if (!node.inputs.get(consumer.port()).equals(left))
                continue;
            // Only circuits for the Gen-2 engine have this operator: LowerToPrimitives replaces it
            // with operators that keep an integral of each reordered input
            if (node.is(DBSPAsofJoinOperator.class))
                return;
            if (SeparateIntegrators.integratesInput(node, consumer.port()))
                return;
        }
        throw new InternalCompilerError("Operator " + operator + " does not have a sibling to GC for");
    }

    @Override
    public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) {
        // This operator always uses the accumulate_ variant
        this.checkAccumulate(operator, true);
        this.checkSingleRetainer(operator, this.valueRetainers, "values");
        this.check(operator);
    }

    @Override
    public void postorder(DBSPIntegrateTraceRetainNValuesOperator operator) {
        // This operator always uses the accumulate_ variant
        this.checkAccumulate(operator, true);
        this.checkSingleRetainer(operator, this.valueRetainers, "values");
        this.check(operator);
    }

    @Override
    public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) {
        this.checkAccumulate(operator, operator.accumulate);
        this.checkSingleRetainer(operator, this.keyRetainers, "keys");
        DBSPOperator left = operator.left().operator;
        if (left.is(DBSPAggregateLinearPostprocessRetainKeysOperator.class) ||
            left.is(DBSPChainAggregateOperator.class) ||
            left.is(DBSPAggregateOperator.class))
            return;
        this.check(operator);
    }
}
