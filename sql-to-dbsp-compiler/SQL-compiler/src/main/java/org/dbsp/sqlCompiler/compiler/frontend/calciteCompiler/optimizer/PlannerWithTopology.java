package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepRelVertex;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.Project;

/** A HEP planner that lets rules find out how many operators read a node.
 * The planner represents equal subtrees of a plan by a single node. */
public class PlannerWithTopology extends HepPlanner {
    public PlannerWithTopology(HepProgram program) {
        super(program);
    }

    /** True if more than one operator reads the specified input of an operator */
    boolean isShared(RelNode input) {
        return this.getVertexParents((HepRelVertex) input).size() > 1;
    }

    /** True if the filter reads a join, directly or through projections, and no other operator
     * reads the join or the projections.  Pushing a filter into a shared join duplicates the join. */
    boolean readsUnsharedJoin(Filter filter) {
        RelNode input = filter.getInput();
        while (!this.isShared(input)) {
            RelNode node = input.stripped();
            if (node instanceof Join)
                return true;
            if (!(node instanceof Project project))
                return false;
            input = project.getInput();
        }
        return false;
    }
}
