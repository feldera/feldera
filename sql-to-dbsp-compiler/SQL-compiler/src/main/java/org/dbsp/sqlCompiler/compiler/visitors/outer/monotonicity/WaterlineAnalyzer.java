package org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.IInputOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.dot.ToDotEdgesVisitor;
import org.dbsp.sqlCompiler.compiler.backend.dot.ToDot;
import org.dbsp.sqlCompiler.compiler.backend.dot.ToDotNodesVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.IRTransform;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitGraph;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitRewriter;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitTransform;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Graph;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.DeltaExpandOperators;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.util.IWritesLogs;
import org.dbsp.util.IndentStream;
import org.dbsp.util.graph.Port;

import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.Set;
import java.util.function.Function;

/** Implements a dataflow analysis that finds the values that have a waterline,
 * and inserts nodes that prune the internal circuit state where possible.
 * It also hooks up all operators that produce lateness errors to the error view.
 *
 * <p>Invariants of the GC operators ({@link org.dbsp.sqlCompiler.circuit.operator.IGCOperator}).
 * The integrators of a stream are the consumers that keep an integral of that input
 * ({@link SeparateIntegrators#integratesInput}) and the producer, when it holds the integrator
 * of its output ({@link SeparateIntegrators#hasPostIntegrator}).
 * <ul>
 *     <li>{@link SeparateIntegrators} gives each integrator a stream of its own, with a noop.</li>
 *     <li>{@link InsertLimiters} creates each GC operator for one integrator, on the stream
 *     of that integrator.</li>
 *     <li>{@link MergeGC} lets integrators share an integral only when their GC operators can be
 *     merged; the merged operator keeps a row when one of them keeps it.  An integrator
 *     without a GC operator shares only with integrators that have none.</li>
 *     <li>A later pass removes a noop only when no GC operator reads the input of the noop, or
 *     no consumer of the noop keeps an integral; see
 *     {@link org.dbsp.sqlCompiler.compiler.visitors.outer.RemoveNoops}.</li>
 * </ul>
 * In the final circuit a GC operator thus removes a row only when no integrator of its stream
 * reads the row again. */
public class WaterlineAnalyzer implements CircuitTransform, IWritesLogs {
    final DBSPCompiler compiler;

    @Override
    public String getName() {
        return "WaterlineAnalyzer";
    }

    /** Extension of ToDot which shows the types that have a waterline.
     * They are shown as M(type) on the edges. */
    static class WaterlineDot extends ToDotEdgesVisitor {
        final WaterlineAnalysis.WaterlineInformation info;

        public WaterlineDot(DBSPCompiler compiler, IndentStream stream, int details,
                           WaterlineAnalysis.WaterlineInformation info) {
            super(compiler, stream, details);
            this.info = info;
        }

        @Override
        public String getEdgeLabel(OutputPort source) {
            WaterlineExpression expr = this.info.get(source);
            if (expr != null) {
                return source.node().id + " " + WaterlineAnalysis.getBodyType(expr);
            } else {
                return super.getEdgeLabel(source);
            }
        }
    }

    public WaterlineAnalyzer(DBSPCompiler compiler) {
        this.compiler = compiler;
    }

    /** Compute and return the set of operators that receive an input directly or
     * indirectly from the ERROR_TABLE_NAME (which only feeds the error view at this point). */
    private Set<DBSPOperator> reachableFromError(DBSPCircuit circuit, CircuitGraph graph) {
        LinkedList<DBSPOperator> queue = new LinkedList<>();
        IInputOperator errorTable = circuit.getInput(DBSPCompiler.ERROR_TABLE_NAME);
        if (errorTable != null)
            queue.add(errorTable.asOperator());

        Set<DBSPOperator> result = new HashSet<>();
        while (!queue.isEmpty()) {
            DBSPOperator operator = queue.removeFirst();
            if (result.contains(operator))
                continue;
            result.add(operator);
            for (Port<DBSPOperator> successor : graph.getSuccessors(operator)) {
                queue.add(successor.node());
            }
        }

        return result;
    }

    @Override
    public DBSPCircuit apply(DBSPCircuit circuit) {
        final boolean debug = this.getDebugLevel() >= 1;
        final int details = this.getDebugLevel();

        IRTransform transform = new IRTransform() {
            @Override
            public void setOperatorContext(DBSPOperator operator) {}

            @Override
            public void setCircuitContext(DBSPCircuit circuit) {}

            @Override
            public IDBSPInnerNode apply(IDBSPInnerNode e) {
                if (e.isExpression()) {
                    return e.to(DBSPExpression.class).ensureTree(compiler);
                }
                return e;
            }

            @Override
            public String toString() {
                return "EnsuresTree";
            }
        };
        CircuitRewriter toTree = new CircuitRewriter(this.compiler, transform, false);
        circuit = toTree.apply(circuit);

        // Insert noops between consecutive integrators
        Graph graph = new Graph(this.compiler);
        graph.apply(circuit);
        if (this.compiler.options.languageOptions.incrementalize) {
            SeparateIntegrators separate = new SeparateIntegrators(this.compiler, graph.getGraphs());
            circuit = separate.apply(circuit);
            // Recompute graph
            graph.apply(circuit);
        }

        CircuitGraph outerGraph = graph.getGraphs().getGraph(circuit);
        Set<DBSPOperator> reachableFromError = this.reachableFromError(circuit, outerGraph);
        // Operators downstream of the error table go last, so InsertLimiters has every error
        // stream when it reaches the error view.  The set is closed under successors and
        // List.sort is stable, so each group stays in topological order.
        Function<Boolean, Integer> bi = b -> b ? 1 : -1;
        circuit.sortOperators(Comparator.comparing(o -> bi.apply(reachableFromError.contains(o))));

        if (debug)
            ToDot.dump(this.compiler, "original.png", details, "png", circuit);

        DeltaExpandOperators expander = new DeltaExpandOperators(this.compiler);
        DBSPCircuit expanded = expander.apply(circuit);
        // ToDot.dump(this.compiler, "expanded-before.png", details, "png", expanded);

        WaterlineAnalysis waterlines = new WaterlineAnalysis(this.compiler);
        expanded = waterlines.apply(expanded);
        if (debug)
            ToDot.customDump("expanded.png", "png", expanded,
                    stream -> new ToDotNodesVisitor(compiler, stream, details),
                    stream -> new WaterlineDot(compiler, stream, details, waterlines.info));

        InsertLimiters limiters = new InsertLimiters(
                this.compiler, expanded, waterlines.info, expander.expansion, reachableFromError);

        // Notice that we apply the limiters to the original circuit, not to the expanded circuit!
        DBSPCircuit result = limiters.apply(circuit);
        if (debug)
            ToDot.dump(compiler, "limited.png", details, "png", result);

        CircuitTransform merger = new MergeGC(this.compiler);
        result = merger.apply(result);
        graph.apply(result);
        CheckRetain check = new CheckRetain(this.compiler, graph.getGraphs());
        check.apply(result);
        return result;
    }

    @Override
    public String toString() {
        return "WaterlineAnalyzer";
    }
}
