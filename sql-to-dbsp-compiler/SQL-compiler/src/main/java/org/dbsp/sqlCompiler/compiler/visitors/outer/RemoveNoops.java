package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.IGCOperator;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.SeparateIntegrators;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.util.Linq;
import org.dbsp.util.graph.Port;

import java.util.List;

/** Removes the noops that separate no integrals.  A noop stays when a GC operator reads its
 * output, or when it separates a consumer that keeps an integral from a GC operator that reads
 * its input. */
public class RemoveNoops extends CircuitCloneWithGraphsVisitor {
    public RemoveNoops(DBSPCompiler compiler, CircuitGraphs graphs) {
        super(compiler, graphs);
    }

    /** True if a GC operator garbage-collects the integral of the stream that {@code noop} reads,
     * and a consumer of {@code noop} keeps an integral of its input: without the noop the
     * consumer shares the garbage-collected integral.
     * @param destinations  The consumers of {@code noop}. */
    boolean separatesFromGC(DBSPNoopOperator noop, List<Port<DBSPOperator>> destinations) {
        OutputPort input = noop.input();
        boolean garbageCollected = Linq.any(this.getGraph().getSuccessors(input.node()),
                s -> s.node().is(IGCOperator.class) && s.node().to(IGCOperator.class).garbageCollects(input));
        return garbageCollected &&
                Linq.any(destinations, d -> SeparateIntegrators.hasPreIntegrator(d.node(), d.port()));
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        List<Port<DBSPOperator>> destinations = this.getGraph().getSuccessors(operator);
        boolean keep = Linq.any(destinations, d -> d.node().is(IGCOperator.class)) ||
                this.separatesFromGC(operator, destinations);
        if (keep) {
            super.postorder(operator);
        } else {
            OutputPort input = this.mapped(operator.input());
            this.map(operator.outputPort(), input, false);
        }
    }
}
