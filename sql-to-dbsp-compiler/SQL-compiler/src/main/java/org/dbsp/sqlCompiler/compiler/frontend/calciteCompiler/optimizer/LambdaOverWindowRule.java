package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.calcite.plan.RelOptRuleCall;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.rules.TransformationRule;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexOver;
import org.apache.calcite.rex.RexShuttle;

import java.util.ArrayList;
import java.util.List;

/**
 * Rule that computes the window aggregates of a projection in a separate projection, if an
 * expression has both a lambda and a window aggregate.
 *
 * <pre>
 * LogicalProject(a=[$0], y=[TRANSFORM(ARRAY_AGG($1) OVER (ORDER BY $0), x -> +(x, 1))])
 * </pre>
 * becomes
 * <pre>
 * LogicalProject(a=[$0], y=[TRANSFORM($2, x -> +(x, 1))])
 *   LogicalProject($0, $1, $2=[ARRAY_AGG($1) OVER (ORDER BY $0)])
 * </pre>
 *
 * <p>PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW makes the lambda of the first plan a column of the
 * input of the window, but a lambda is not a value that a column can have.
 *
 * <p>TODO: remove this rule when CALCITE-8091 is fixed; see issue 8635.
 */
public class LambdaOverWindowRule
        extends RelRule<DefaultOptRuleConfig<LambdaOverWindowRule>>
        implements TransformationRule {
    protected LambdaOverWindowRule() {
        super(CONFIG);
    }

    /** Replaces each window aggregate with a reference to a column that follows the input columns */
    private static class ExtractWindows extends RexShuttle {
        /** Input columns, followed by the window aggregates */
        final List<RexNode> columns;
        /** True if an expression has a lambda and a window aggregate.  A lambda in an argument of
         * a window aggregate does not count. */
        boolean found = false;
        private boolean hasLambda;
        private boolean hasWindow;

        ExtractWindows(RelNode input) {
            this.columns = new ArrayList<>(input.getCluster().getRexBuilder().identityProjects(input.getRowType()));
        }

        RexNode extract(RexNode expression) {
            this.hasLambda = false;
            this.hasWindow = false;
            RexNode result = expression.accept(this);
            this.found |= this.hasLambda && this.hasWindow;
            return result;
        }

        @Override
        public RexNode visitLambda(RexLambda lambda) {
            this.hasLambda = true;
            return super.visitLambda(lambda);
        }

        @Override
        public RexNode visitOver(RexOver over) {
            this.hasWindow = true;
            int index = this.columns.indexOf(over);
            if (index < 0) {
                index = this.columns.size();
                this.columns.add(over);
            }
            return new RexInputRef(index, over.getType());
        }
    }

    @Override
    public void onMatch(RelOptRuleCall call) {
        final Project project = call.rel(0);
        final RelNode input = project.getInput();
        final ExtractWindows extractor = new ExtractWindows(input);
        final List<RexNode> projects = new ArrayList<>();
        for (RexNode expression : project.getProjects())
            projects.add(extractor.extract(expression));
        if (!extractor.found)
            return;

        // RelBuilder would merge the two projections
        final RelNode windows = LogicalProject.create(
                input, ImmutableList.of(), extractor.columns, (List<String>) null, ImmutableSet.of());
        call.transformTo(project.copy(project.getTraitSet(), windows, projects, project.getRowType()));
    }

    public static final DefaultOptRuleConfig<LambdaOverWindowRule> CONFIG =
            DefaultOptRuleConfig.<LambdaOverWindowRule>create()
                    .withOperandSupplier(
                            b0 -> b0.operand(Project.class)
                                    .predicate(Project::containsOver)
                                    .anyInputs());
}
