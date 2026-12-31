package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;

import java.util.Collections;
import java.util.Set;

/**
 * Rejects a sub-query in the ON condition of a join that reads only columns of the right input,
 * if a sub-query nested in it also reads these columns:
 * {@code a JOIN b ON a.x = (SELECT MAX(v) FROM c WHERE c.k IN (SELECT k FROM d WHERE d.b = b.k))}.
 * The Calcite rule JOIN_SUB_QUERY_TO_CORRELATE makes the nested sub-query read other columns.
 */
// TODO: remove this rule when https://issues.apache.org/jira/browse/CALCITE-8127 is fixed
public class RejectJoinSubQueryRule extends RelRule<DefaultOptRuleConfig<RejectJoinSubQueryRule>> {
    public RejectJoinSubQueryRule() {
        super(CONFIG);
    }

    /** True if a sub-query nested in 'rel' uses one of the variables */
    static boolean nestedSubQueryUses(RelNode rel, Set<CorrelationId> variables) {
        boolean[] found = { false };
        RexShuttle finder = new RexShuttle() {
            @Override
            public RexNode visitSubQuery(RexSubQuery subQuery) {
                if (!Collections.disjoint(RelOptUtil.getVariablesUsed(subQuery.rel), variables))
                    found[0] = true;
                return super.visitSubQuery(subQuery);
            }
        };
        rel.accept(new RelHomogeneousShuttle() {
            @Override
            public RelNode visit(RelNode node) {
                node.accept(finder);
                return super.visit(node);
            }
        });
        return found[0];
    }

    /** True if the sub-query from the condition of the join reads only columns of the right input */
    static boolean readsOnlyRight(Join join, RexSubQuery subQuery) {
        ImmutableBitSet columns = RelOptUtil.InputFinder.bits(subQuery.getOperands(), null);
        for (CorrelationId id : join.getVariablesSet())
            columns = columns.union(RelOptUtil.correlationColumns(id, subQuery.rel));
        return columns.nextSetBit(0) >= join.getLeft().getRowType().getFieldCount();
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        Join join = call.rel(0);
        join.getCondition().accept(new RexShuttle() {
            @Override
            public RexNode visitSubQuery(RexSubQuery subQuery) {
                if (nestedSubQueryUses(subQuery.rel, join.getVariablesSet()) && readsOnlyRight(join, subQuery))
                    throw new UnimplementedException("Subquery in the ON condition of a JOIN that contains " +
                            "another subquery that uses columns of the right input of the JOIN", 8694,
                            "Compute the subquery in the right input instead", CalciteObject.create(join, subQuery));
                return subQuery;
            }
        });
    }

    public static final DefaultOptRuleConfig<RejectJoinSubQueryRule> CONFIG =
            DefaultOptRuleConfig.<RejectJoinSubQueryRule>create()
                    .withOperandSupplier(b0 -> b0.operand(Join.class)
                            .predicate(RexUtil.SubQueryFinder::containsSubQuery)
                            .anyInputs());
}
