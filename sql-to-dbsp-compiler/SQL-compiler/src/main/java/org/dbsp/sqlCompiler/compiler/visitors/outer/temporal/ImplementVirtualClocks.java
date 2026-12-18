package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.AppendOnly;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Conditional;
import org.dbsp.sqlCompiler.compiler.visitors.outer.DeadCode;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Graph;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;

/** Replaces the filters over the join of a stream with a virtual clock by window operators. */
public class ImplementVirtualClocks extends Passes {
    public ImplementVirtualClocks(DBSPCompiler compiler) {
        super("ImplementVirtualClocks", compiler);
        AppendOnly appendOnly = new AppendOnly(compiler);
        Graph graph = new Graph(compiler);
        FindVirtualClockFilters find = new FindVirtualClockFilters(compiler, graph.getGraphs(), appendOnly::isAppendOnly);
        this.add(appendOnly);
        this.add(graph);
        this.add(find);
        // The two passes that copy the circuit run only if there is a filter to implement
        this.add(new Conditional(compiler, new RewriteVirtualClockFilters(compiler, find), find::found));
        this.add(new Conditional(compiler, new DeadCode(compiler, true), find::found));
    }
}
