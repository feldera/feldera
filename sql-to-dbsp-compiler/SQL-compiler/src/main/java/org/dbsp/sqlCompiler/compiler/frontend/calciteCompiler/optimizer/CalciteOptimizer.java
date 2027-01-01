package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.plan.RelOptRule;
import org.apache.calcite.plan.RelRule;
import org.apache.calcite.plan.hep.HepMatchOrder;
import org.apache.calcite.plan.hep.HepPlanner;
import org.apache.calcite.plan.hep.HepProgram;
import org.apache.calcite.plan.hep.HepProgramBuilder;
import org.apache.calcite.rel.RelHomogeneousShuttle;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelVisitor;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.hint.Hintable;
import org.apache.calcite.rel.hint.RelHint;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.PruneEmptyRules;
import org.apache.calcite.rel.rules.SingleValuesOptimizationRules;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql2rel.CorrelateProjectExtractor;
import org.apache.calcite.sql2rel.RelDecorrelator;
import org.apache.calcite.tools.RelBuilder;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.IErrorReporter;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.SqlToRelCompiler;
import org.dbsp.util.IWritesLogs;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/** Optimizer using the Calcite program rewrite rules */
public class CalciteOptimizer implements IWritesLogs {
    final List<CalciteOptimizerStep> steps;
    final int level;
    final RelBuilder builder;
    final IErrorReporter reporter;

    public static RelNode stripRecursively(RelNode node) {
        RelNode stripped = node.stripped();
        List<RelNode> strippedInputs = new ArrayList<>();
        for (RelNode input : stripped.getInputs()) {
            strippedInputs.add(stripRecursively(input));
        }
        return stripped.copy(node.getTraitSet(), strippedInputs);
    }

    public static boolean containsCorrelate(RelNode node) {
        if (node instanceof Correlate)
            return true;
        for (RelNode input : node.getInputs()) {
            if (containsCorrelate(input))
                return true;
        }
        return false;
    }

    /** Copy a plan, such that no node is used twice */
    static RelNode copyAsTree(RelNode node) {
        if (node instanceof LogicalTableScan scan)
            // The 'copy' method of a scan returns the same node
            return LogicalTableScan.create(scan.getCluster(), scan.getTable(), scan.getHints());
        return node.copy(node.getTraitSet(), Linq.map(node.getInputs(), CalciteOptimizer::copyAsTree));
    }

    /** Remove the Correlate nodes of a plan.
     * RelDecorrelator keeps the new columns of each node in a map, so its result is wrong for a node that is
     * used twice.  HepPlanner uses equal nodes only once; Calcite turns this off before it decorrelates. */
    static RelNode decorrelate(RelNode node, RelBuilder builder) {
        if (!containsCorrelate(node))
            return node;
        return RelDecorrelator.decorrelateQuery(copyAsTree(node), builder);
    }

    public static boolean containsUncollect(RelNode node) {
        if (node instanceof Uncollect)
            return true;
        for (RelNode input : node.getInputs()) {
            if (containsUncollect(input))
                return true;
        }
        return false;
    }

    /** True if 'node' has hints that pass the specified predicate */
    static boolean containsHints(RelNode node, Predicate<RelHint> predicate) {
        if (node instanceof Hintable ha) {
            if (!ha.getHints().isEmpty()) {
                for (var hint : ha.getHints()) {
                    if (predicate.test(hint))
                        return true;
                }
            }
        }
        for (RelNode input : node.getInputs()) {
            if (containsHints(input, predicate))
                return true;
        }
        return false;
    }

    /** True if the specified node has join-related hints */
    static boolean containsJoinHints(RelNode node) {
        return containsHints(node, SqlToRelCompiler::isJoinHint);
    }

    static int joinCount(RelNode node) {
        int recurse = 0;
        for (RelNode input : node.getInputs()) {
            recurse += joinCount(input);
        }
        if (node instanceof Join)
            recurse += 1;
        return recurse;
    }

    /** Expands an OR in the condition of an inner join into a UNION ALL of joins.
     * For an outer join the Calcite rule creates ANTI joins, which the compiler does not support. */
    // TODO: use the Calcite rule for all joins once the compiler supports SEMI and ANTI joins,
    // https://github.com/feldera/feldera/issues/7213
    static final RelOptRule INNER_JOIN_EXPAND_OR_TO_UNION =
            CoreRules.JOIN_EXPAND_OR_TO_UNION_RULE.config
                    .withOperandSupplier(b -> b.operand(Join.class)
                            .predicate(join -> join.getJoinType() == JoinRelType.INNER)
                            .anyInputs())
                    .toRule();

    /** True if the projection computes no window function. */
    static boolean noWindow(Project project) {
        return !project.containsOver();
    }

    // Bug in the Calcite rules JOIN_LEFT_PROJECT_INSTANCE and JOIN_RIGHT_PROJECT_INSTANCE:
    //     Join(t, Project[f](single row))  =>  Project[t.*, f](t)
    // is wrong if f is a window function: after the rewrite the window contains all rows of t.
    // The next two rules are the Calcite rules restricted to projections without window functions.
    // TODO: use the Calcite rules when https://issues.apache.org/jira/browse/CALCITE-8106 is fixed
    static final RelOptRule JOIN_LEFT_SINGLE_ROW_PROJECT =
            ((RelRule<?>) SingleValuesOptimizationRules.JOIN_LEFT_PROJECT_INSTANCE).config
                    .withOperandSupplier(b -> b.operand(Join.class).inputs(
                            left -> left.operand(Project.class).predicate(CalciteOptimizer::noWindow).inputs(
                                    values -> values.operand(Values.class).predicate(Values::isSingleValue).noInputs()),
                            right -> right.operand(RelNode.class).anyInputs()))
                    .toRule();

    static final RelOptRule JOIN_RIGHT_SINGLE_ROW_PROJECT =
            ((RelRule<?>) SingleValuesOptimizationRules.JOIN_RIGHT_PROJECT_INSTANCE).config
                    .withOperandSupplier(b -> b.operand(Join.class).inputs(
                            left -> left.operand(RelNode.class).anyInputs(),
                            right -> right.operand(Project.class).predicate(CalciteOptimizer::noWindow).inputs(
                                    values -> values.operand(Values.class).predicate(Values::isSingleValue).noInputs())))
                    .toRule();

    // Bug in the Calcite rule FILTER_AGGREGATE_TRANSPOSE: it moves a condition that reads no columns
    // below an aggregate with an empty grouping set, such as ROLLUP.  This is wrong because the empty
    // grouping set produces a row even if the condition removes all input rows.
    // TODO: use the Calcite rule when https://issues.apache.org/jira/browse/CALCITE-8060 is fixed
    static final RelOptRule FILTER_AGGREGATE_TRANSPOSE =
            CoreRules.FILTER_AGGREGATE_TRANSPOSE.config
                    .withOperandSupplier(b -> b.operand(Filter.class).oneInput(
                            input -> input.operand(Aggregate.class)
                                    .predicate(aggregate -> !aggregate.getGroupSets().contains(ImmutableBitSet.of()))
                                    .anyInputs()))
                    .toRule();

    public interface CalciteOptimizerStep {
        /** Name of the optimizer step */
        String getName();
        /** Optimize the program for the specified optimization level */
        RelNode optimize(RelNode rel, int level);
        /** True if an exception thrown by this step aborts the compilation; otherwise the
         * optimizer skips the step with a warning */
        default boolean abortOnError() {
            return false;
        }
    }

    /** Base class for optimizations that use a HEP optimizer */
    public static abstract class HepOptimizerStep implements CalciteOptimizerStep {
        /** The program that performs the optimization for the specified optimization level */
        abstract HepProgram getProgram(RelNode node, int level);

        @Override
        public RelNode optimize(RelNode rel, int level) {
            HepProgram program = this.getProgram(rel, level);
            HepPlanner planner = new HepPlanner(program);
            // Without this mode each rule match walks the whole plan
            planner.setLargePlanMode(true);
            planner.setRoot(rel);
            return planner.findBestExp();
        }
    }

    /** Applies a RexShuttle to the expressions of every node */
    public static class RexShuttleStep implements CalciteOptimizerStep {
        final String name;
        final RexShuttle shuttle;

        public RexShuttleStep(String name, RexShuttle shuttle) {
            this.name = name;
            this.shuttle = shuttle;
        }

        @Override
        public String getName() {
            return this.name;
        }

        @Override
        public RelNode optimize(RelNode rel, int level) {
            return rel.accept(new RelHomogeneousShuttle() {
                @Override
                public RelNode visit(RelNode other) {
                    return super.visit(other).accept(RexShuttleStep.this.shuttle);
                }
            });
        }
    }

    public class BaseOptimizerStep extends HepOptimizerStep {
        final int level;
        final String name;
        final HepProgramBuilder builder;
        boolean abortOnError = false;

        public BaseOptimizerStep(String name, int level) {
            this.level = level;
            this.name = name;
            this.builder = new HepProgramBuilder();
        }

        /** Make an exception thrown by this step abort the compilation */
        BaseOptimizerStep setAbortOnError() {
            this.abortOnError = true;
            return this;
        }

        @Override
        public boolean abortOnError() {
            return this.abortOnError;
        }

        @Override
        public String getName() {
            return this.name;
        }

        @Override
        HepProgram getProgram(RelNode node, int level) {
            if (level < this.level) {
                // Return an empty program
                return new HepProgramBuilder().build();
            }
            return this.builder.build();
        }

        void logRule(RelOptRule rule) {
            Logger.INSTANCE.belowLevel(CalciteOptimizer.this, 3)
                    .appendSupplier(this::getName)
                    .append(" adding rule: ")
                    .appendSupplier(rule::toString)
                    .newline();
        }

        /** Add rules that the planner applies one after the other, each until it no longer matches */
        void addRules(int level, RelOptRule... rules) {
            if (this.level > level) return;
            for (RelOptRule rule: rules) {
                this.logRule(rule);
                this.builder.addRuleInstance(rule);
            }
        }

        /** Add rules that the planner applies together, until none of them matches */
        void addRuleCollection(int level, RelOptRule... rules) {
            if (this.level > level) return;
            for (RelOptRule rule: rules)
                this.logRule(rule);
            this.builder.addRuleCollection(List.of(rules));
        }

        @Override
        public String toString() {
            return this.getName();
        }
    }

    public class SimpleOptimizerStep extends BaseOptimizerStep {
        SimpleOptimizerStep(String name, int level, RelOptRule... rules) {
            super(name, level);
            this.addRules(level, rules);
        }
    }

    public CalciteOptimizer(int level, RelBuilder builder, IErrorReporter reporter) {
        this.builder = builder;
        this.steps = new ArrayList<>();
        this.level = level;
        this.reporter = reporter;
        this.createOptimizer();
    }

    public RelNode apply(RelNode rel, CompilerOptions options) {
        final RelNode finalRel = rel;
        Logger.INSTANCE.belowLevel(CalciteOptimizer.this, 1)
                .append("Initial plan ")
                .increase()
                .appendSupplier(() -> SqlToRelCompiler.getPlan(finalRel))
                .decrease()
                .newline();
        for (CalciteOptimizerStep step: this.steps) {
            if (step.getName().matches(options.ioOptions.skipCalciteOptimizations))
                continue;
            RelNode optimized;
            try {
                optimized = step.optimize(rel, this.level);
                if (rel != optimized && !rel.deepEquals(optimized)) {
                    Logger.INSTANCE.belowLevel(CalciteOptimizer.this, 1)
                            .append("After ")
                            .appendSupplier(step::getName)
                            .increase()
                            .appendSupplier(() -> SqlToRelCompiler.getPlan(optimized))
                            .decrease()
                            .newline();
                    rel = optimized;
                }
            } catch (Throwable ex) {
                if (step.abortOnError())
                    throw ex;
                Logger.INSTANCE.belowLevel(CalciteOptimizer.this, 1)
                        .append("Skipping ")
                        .appendSupplier(step::getName)
                        .append(" after exception ")
                        .appendSupplier(ex::getMessage)
                        .newline();
            }
        }
        return rel;
    }

    /** Helper class to discover whether a query contains outer joins */
    static class OuterJoinFinder extends RelVisitor {
        public int outerJoinCount = 0;
        public int joinCount = 0;
        @Override public void visit(
                RelNode node, int ordinal,
                @org.checkerframework.checker.nullness.qual.Nullable RelNode parent) {
            if (node instanceof Join join) {
                ++joinCount;
                if (join.getJoinType().isOuterJoin())
                    ++outerJoinCount;
            }
            super.visit(node, ordinal, parent);
        }

        void run(RelNode node) {
            this.go(node);
        }
    }

    void createOptimizer() {
        SimpleOptimizerStep merge = new SimpleOptimizerStep(
                "Merge identical operations", 0,
                CoreRules.PROJECT_MERGE,
                CoreRules.MINUS_MERGE,
                CoreRules.UNION_MERGE,
                CoreRules.AGGREGATE_MERGE,
                CoreRules.INTERSECT_MERGE);

        // Must be the first step: with expand=false the converter leaves
        // RexSubQuery nodes, and every later step expects Correlate/Join nodes.
        BaseOptimizerStep removeSubqueries = new BaseOptimizerStep("Remove sub-queries", 0);
        // A collection: removing a subquery can expose a nested subquery that another rule removes
        removeSubqueries.addRuleCollection(0,
                // First: the rules below would turn the IN sub-query into a join
                new InUnnestToInListRule(),
                // Before JOIN_SUB_QUERY_TO_CORRELATE, which is wrong for the joins that this rule rejects
                new RejectJoinSubQueryRule(),
                CoreRules.FILTER_SUB_QUERY_TO_CORRELATE,
                CoreRules.PROJECT_SUB_QUERY_TO_CORRELATE,
                CoreRules.JOIN_SUB_QUERY_TO_CORRELATE);
        removeSubqueries.addRules(0, CoreRules.AGGREGATE_REMOVE_LITERAL_AGG);
        this.addStep(removeSubqueries.setAbortOnError());
        // Must run right after "Remove sub-queries": later steps rewrite the constructs
        // that RejectUnsupportedPlans checks, such as window frames.
        this.addStep(new CalciteOptimizerStep() {
            @Override
            public String getName() {
                return "Reject unsupported plans";
            }

            @Override
            public RelNode optimize(RelNode rel, int level) {
                rel.accept(new RejectUnsupportedPlans(CalciteOptimizer.this.reporter));
                return rel;
            }

            @Override
            public boolean abortOnError() {
                return true;
            }

            @Override
            public String toString() {
                return this.getName();
            }
        });
        this.addStep(new SimpleOptimizerStep("Reduce table function arguments", 0,
                new TableFunctionReduceExpressionsRule()));
        // Must run before "Expand windows", which converts the RexOver
        // projections this rewrite creates.
        this.addStep(new SimpleOptimizerStep("Rewrite SESSION", 0,
                new SessionRewriteRule()).setAbortOnError());
        this.addStep(new SimpleOptimizerStep("Constant fold", 2,
                CoreRules.COERCE_INPUTS,
                SingleValuesOptimizationRules.JOIN_LEFT_INSTANCE,
                SingleValuesOptimizationRules.JOIN_RIGHT_INSTANCE,
                JOIN_LEFT_SINGLE_ROW_PROJECT,
                JOIN_RIGHT_SINGLE_ROW_PROJECT,
                ReduceExpressionsRule.FILTER_REDUCE_EXPRESSIONS,
                ReduceExpressionsRule.PROJECT_REDUCE_EXPRESSIONS,
                ReduceExpressionsRule.JOIN_REDUCE_EXPRESSIONS,
                ReduceExpressionsRule.WINDOW_REDUCE_EXPRESSIONS,
                ReduceExpressionsRule.CALC_REDUCE_EXPRESSIONS,
                ValuesReduceRule.FILTER_VALUES_MERGE,
                ValuesReduceRule.PROJECT_FILTER_VALUES_MERGE,
                ValuesReduceRule.PROJECT_VALUES_MERGE,
                CoreRules.AGGREGATE_VALUES));
        this.addStep(new SimpleOptimizerStep("Remove empty relations", 0,
                PruneEmptyRules.UNION_INSTANCE,
                PruneEmptyRules.INTERSECT_INSTANCE,
                PruneEmptyRules.MINUS_INSTANCE,
                PruneEmptyRules.PROJECT_INSTANCE,
                PruneEmptyRules.FILTER_INSTANCE,
                PruneEmptyRules.SORT_INSTANCE,
                PruneEmptyRules.AGGREGATE_INSTANCE,
                PruneEmptyRules.JOIN_LEFT_INSTANCE,
                PruneEmptyRules.JOIN_RIGHT_INSTANCE,
                PruneEmptyRules.CORRELATE_LEFT_INSTANCE,
                PruneEmptyRules.CORRELATE_RIGHT_INSTANCE,
                PruneEmptyRules.SORT_FETCH_ZERO_INSTANCE
        ));
        this.addStep(new CalciteOptimizerStep() {
            final CorrelateProjectExtractor extractor =
                    new CorrelateProjectExtractor(RelBuilder.proto(CalciteOptimizer.this.builder));

            @Override
            public String getName() {
                return "Move Correlate projections";
            }

            @Override
            public RelNode optimize(RelNode rel, int level) {
                return this.extractor.visit(rel);
            }
        });
        var uncollect = new BaseOptimizerStep("Convert UNCOLLECT", 0) {
            HepProgram getProgram(RelNode node, int level) {
                if (containsUncollect(node)) {
                    this.addRules(level,
                            CoreRules.PROJECT_FILTER_TRANSPOSE,
                            CoreRules.FILTER_CORRELATE,
                            CoreRules.PROJECT_REMOVE,
                            CoreRules.CORRELATE_UNCOLLECT_MERGE,
                            CoreRules.CORRELATE_UNCOLLECT_OUTER);
                }
                return this.builder.build();
            }
        };
        this.addStep(uncollect);
        this.addStep(new SimpleOptimizerStep("Convert complex aggregates", 0,
                // MaxCaseToCountRule must run before AGGREGATE_CASE_TO_FILTER:
                // both match MAX(CASE WHEN c THEN 1 END), but a COUNT-based
                // rewrite is linear.
                new MaxCaseToCountRule(),
                // Prepares inputs for next rule
                CoreRules.AGGREGATE_CASE_TO_FILTER,
                new AggregateNowFilterRule(),
                // After AGGREGATE_CASE_TO_FILTER, which may give MODE calls a filter
                new ModeToArgMaxRule()
        ));
        this.addStep(new SimpleOptimizerStep("Simplify set operations", 0,
                CoreRules.UNION_MERGE,
                CoreRules.INTERSECT_MERGE,
                CoreRules.MINUS_MERGE,
                new SetopOptimizerRule(SetopOptimizerRule.Config.INTERSECT),
                new SetopOptimizerRule(SetopOptimizerRule.Config.UNION),
                CoreRules.INTERSECT_FILTER_TO_FILTER,
                CoreRules.MINUS_FILTER_TO_FILTER,
                CoreRules.UNION_FILTER_TO_FILTER
        ));
        this.addStep(new SimpleOptimizerStep("Useless sort removal", 0,
                CoreRules.SORT_REMOVE,
                CoreRules.SORT_REMOVE_REDUNDANT,
                CoreRules.SORT_REMOVE_CONSTANT_KEYS));
        this.addStep(new SimpleOptimizerStep("Simplify correlates", 0,
                // Rule is unsound: it can make a correlated subquery read another column
                // (https://issues.apache.org/jira/browse/CALCITE-8123), and it can compute a window function
                // before the join (https://github.com/feldera/feldera/issues/8695)
                // CoreRules.PROJECT_CORRELATE_TRANSPOSE,
                CoreRules.FILTER_CORRELATE));
        this.addStep(merge);
        this.addStep(new SimpleOptimizerStep("Right joins to left joins", 0,
                CoreRules.JOIN_COMMUTE_RIGHT_TO_LEFT));

        var joinOrder = new BaseOptimizerStep("Join order", 2) {
            @Override
            HepProgram getProgram(RelNode node, int level) {
                this.builder.addMatchOrder(HepMatchOrder.BOTTOM_UP);
                this.addRules(level,
                        CoreRules.JOIN_PUSH_EXPRESSIONS,
                        new FilterJoinRule.JoinConditionPushRule(),
                        new FilterJoinRule.FilterIntoJoinRule(),
                        // CoreRules.JOIN_CONDITION_PUSH,
                        // CoreRules.FILTER_INTO_JOIN, // replaced by the rules above
                        CoreRules.EXPAND_FILTER_DISJUNCTION_GLOBAL,
                        CoreRules.EXPAND_JOIN_DISJUNCTION_GLOBAL,
                        INNER_JOIN_EXPAND_OR_TO_UNION,
                        CoreRules.JOIN_PUSH_EXPRESSIONS,
                        // CoreRules.JOIN_PUSH_TRANSITIVE_PREDICATES, // I think this is broken
                        new FilterJoinRule.JoinConditionPushRule(),
                        new FilterJoinRule.FilterIntoJoinRule(),
                        // CoreRules.JOIN_CONDITION_PUSH,
                        // CoreRules.FILTER_INTO_JOIN,
                        // Sometimes this sequence generates extra filters which can be merged
                        CoreRules.FILTER_MERGE
                );
                OuterJoinFinder finder = new OuterJoinFinder();
                finder.run(node);
                // Bushy join optimization fails when the query contains outer joins.
                boolean hasOuterJoins = (finder.outerJoinCount > 0) || (finder.joinCount < 3);
                if (!hasOuterJoins) {
                    this.builder.addMatchOrder(HepMatchOrder.BOTTOM_UP);
                    this.addRules(level,
                            CoreRules.JOIN_TO_MULTI_JOIN,
                            CoreRules.PROJECT_MULTI_JOIN_MERGE,
                            CoreRules.MULTI_JOIN_OPTIMIZE_BUSHY,
                            // If bushy failed, this one will generate back normal joins
                            CoreRules.MULTI_JOIN_OPTIMIZE
                            //CoreRules.FILTER_MULTI_JOIN_MERGE,
                            //CoreRules.MULTI_JOIN_BOTH_PROJECT,
                            //CoreRules.MULTI_JOIN_LEFT_PROJECT,
                            //CoreRules.MULTI_JOIN_RIGHT_PROJECT,
                    );
                }
                return this.builder.build();
            }
        };
        this.addStep(joinOrder);

        // Must run right before decorrelation: a simplification would remove the COALESCE
        // that the rule adds, since the argument of the COALESCE can be NOT NULL
        this.addStep(new SimpleOptimizerStep("Collect to ARRAY_AGG", 0,
                new CollectToArrayAggRule()));
        this.addStep(new SimpleOptimizerStep("Decorrelate UNNEST", 2,
                CoreRules.UNNEST_DECORRELATE,
                CoreRules.UNNEST_PROJECT_DECORRELATE));
        this.addStep(new SimpleOptimizerStep("Decorrelate inner queries 1", 2,
                new InnerDecorrelator()));
        this.addStep(new SimpleOptimizerStep("Correlate/Union", 2,
                new CorrelateUnionSwap()));
        this.addStep(new SimpleOptimizerStep("Decorrelate inner queries 2", 2,
                new InnerDecorrelator()));
        this.addStep(new SimpleOptimizerStep("Desugar EXCEPT", 2,
                new ExceptOptimizerRule()));
        this.addStep(new SimpleOptimizerStep("Rewrite INTERSECT/EXCEPT ALL", 0,
                CoreRules.UNION_MERGE,
                CoreRules.MINUS_MERGE,
                CoreRules.INTERSECT_MERGE,
                new ExceptAllFoldRule()
        ));
        this.addStep(new CalciteOptimizerStep() {
            @Override
            public String getName() {
                return "Decorrelate";
            }

            @Override
            public RelNode optimize(RelNode rel, int level) {
                return decorrelate(rel, CalciteOptimizer.this.builder);
            }

            @Override
            public String toString() {
                return this.getName();
            }
        });

        this.addStep(new SimpleOptimizerStep("Separate lambdas from windows", 0,
                new LambdaOverWindowRule()));
        this.addStep(new SimpleOptimizerStep("Expand windows", 0,
                CoreRules.PROJECT_OVER_SUM_TO_SUM0_RULE,
                // I suspect that in the absence of the above rule
                // there is a bug in Calcite in RexOver which causes
                // the following rule to crash the ComplexQueriesTest.calcite6020issueTest().
                // See discussion in https://issues.apache.org/jira/browse/CALCITE-6020
                CoreRules.PROJECT_TO_LOGICAL_PROJECT_AND_WINDOW
        ));
        this.addStep(new SimpleOptimizerStep("Window ROWS to RANGE", 0,
                new RowsToRangeRule()));
        this.addStep(new SimpleOptimizerStep("Isolate DISTINCT aggregates", 0,
                CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES_TO_JOIN,
                CoreRules.AGGREGATE_EXPAND_DISTINCT_AGGREGATES
        ));
        var hyper = new BaseOptimizerStep("Hypergraph", 0) {
            HepProgram getProgram(RelNode node, int level) {
                // only call this if there are no Correlates or join hints
                if (!containsCorrelate(node) &&
                        !containsJoinHints(node) &&
                        (joinCount(node) > 1)) {
                    this.addRules(level,
                            CoreRules.JOIN_TO_HYPER_GRAPH,
                            CoreRules.HYPER_GRAPH_OPTIMIZE);
                }
                return this.builder.build();
            }
        };
        this.addStep(hyper);
        this.addStep(joinOrder);

        // this.addStep(merge); -- messes up the shape of uncollect

        this.addStep(new SimpleOptimizerStep("Move projections", 0,
                // Tests that fail: IncrementalRegressionTests.issue5182, issue5182a, issue5182b
                // CoreRules.PROJECT_CORRELATE_TRANSPOSE,
                CoreRules.PROJECT_WINDOW_TRANSPOSE,
                CoreRules.PROJECT_SET_OP_TRANSPOSE,
                CoreRules.FILTER_PROJECT_TRANSPOSE,
                FILTER_AGGREGATE_TRANSPOSE
                // Rule is unsound, replaced with UnusedFields done later.
                //CoreRules.PROJECT_JOIN_TRANSPOSE
        ));

        this.addStep(new SimpleOptimizerStep("Push filters through UNNEST", 0,
                new FilterUncollectTransposeRule()));

        this.addStep(new BaseOptimizerStep("Simple Join conditions", 2) {
            @Override
            HepProgram getProgram(RelNode node, int level) {
                // This is a fragment of the Join order rule above
                // It is worth repeating after moving projections.
                this.addRules(level,
                        CoreRules.JOIN_PUSH_EXPRESSIONS
                );
                this.builder.addMatchOrder(HepMatchOrder.BOTTOM_UP);
                return this.builder.build();
            }
        });

        this.addStep(new BaseOptimizerStep("Pushdown", 2) {
            @Override
            HepProgram getProgram(RelNode node, int level) {
                this.builder.addMatchOrder(HepMatchOrder.BOTTOM_UP);
                this.addRules(level,
                        new FilterJoinRule.JoinConditionPushRule(),
                        new FilterJoinRule.FilterIntoJoinRule(),
                        // CoreRules.JOIN_CONDITION_PUSH,
                        // CoreRules.FILTER_INTO_JOIN,
                        CoreRules.JOIN_PUSH_EXPRESSIONS,
                        INNER_JOIN_EXPAND_OR_TO_UNION,
                        CoreRules.EXPAND_FILTER_DISJUNCTION_GLOBAL,
                        CoreRules.EXPAND_JOIN_DISJUNCTION_GLOBAL
                );
                return this.builder.build();
            }
        });
        this.addStep(merge);
        this.addStep(new SimpleOptimizerStep("Remove dead code", 0,
                CoreRules.AGGREGATE_REMOVE,
                new AntiJoinDistinctRemoveRule(),
                CoreRules.UNION_REMOVE,
                CoreRules.PROJECT_REMOVE,
                // Rule is unsound: it can remove a join that the condition of another join uses
                // (https://issues.apache.org/jira/browse/CALCITE-8126)
                // CoreRules.PROJECT_JOIN_JOIN_REMOVE,
                CoreRules.PROJECT_JOIN_REMOVE
        ));
        this.addStep(new RexShuttleStep("SEARCH to ARRAY_CONTAINS",
                new SearchToArrayContains(this.builder.getRexBuilder())));
        /*
        return Linq.list(
            CoreRules.AGGREGATE_PROJECT_PULL_UP_CONSTANTS,
            CoreRules.AGGREGATE_UNION_AGGREGATE,
        );
        */
    }

    public void addStep(CalciteOptimizerStep step) {
        this.steps.add(step);
    }

    /** Insert {@code step} after the first step with the name {@code anchor}, which must be present.
     * Testing hook: production code adds its steps in order and must not use it. */
    public void insertAfter(String anchor, CalciteOptimizerStep step) {
        int index = Linq.map(this.steps, CalciteOptimizerStep::getName).indexOf(anchor);
        Utilities.enforce(index >= 0, () -> "No optimizer step " + Utilities.singleQuote(anchor));
        this.steps.add(index + 1, step);
    }
}
