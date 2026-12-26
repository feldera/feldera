package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.FilterProjectTransposeRule;

/** Version of {@link CoreRules#FILTER_PROJECT_TRANSPOSE} that only moves a filter
 * towards a join that has no other consumers */
public class FilterProjectUnsharedJoinRule extends FilterProjectTransposeRule {
    protected FilterProjectUnsharedJoinRule() {
        super(CoreRules.FILTER_PROJECT_TRANSPOSE.config);
    }

    @Override
    public boolean matches(RelOptRuleCall call) {
        PlannerWithTopology planner = (PlannerWithTopology) call.getPlanner();
        return super.matches(call) && planner.readsUnsharedJoin(call.rel(0));
    }
}
