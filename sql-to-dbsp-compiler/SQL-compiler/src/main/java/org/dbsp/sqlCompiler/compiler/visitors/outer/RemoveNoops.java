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

    /** True if a GC operator garbage-collects the integral of the stream {@code port}. */
    boolean garbageCollected(OutputPort port) {
        return Linq.any(this.getGraph().getSuccessors(port.node()),
                s -> s.node().is(IGCOperator.class) && s.node().to(IGCOperator.class).garbageCollects(port));
    }

    /** True if a consumer of {@code noop} keeps an integral of its input, and a GC operator
     * garbage-collects the integral of the stream that {@code noop} reads: without the noop the
     * consumer shares the garbage-collected integral.  In a chain of noops this visitor can remove
     * the noops before {@code noop}, so the function checks the streams that all of them read.
     * @param destinations  The consumers of {@code noop}. */
    boolean separatesFromGC(DBSPNoopOperator noop, List<Port<DBSPOperator>> destinations) {
        if (!Linq.any(destinations, d -> SeparateIntegrators.hasPreIntegrator(d.node(), d.port())))
            return false;
        OutputPort input = noop.input();
        while (!this.garbageCollected(input)) {
            if (!input.node().is(DBSPNoopOperator.class))
                return false;
            input = input.node().inputs.get(0);
        }
        return true;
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
