package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.rel.RelFieldCollation;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.AsofJoin;
import org.apache.calcite.rel.core.Collect;
import org.apache.calcite.rel.core.CorrelationId;
import org.apache.calcite.rel.core.Correlate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.Join;
import org.apache.calcite.rel.core.JoinInfo;
import org.apache.calcite.rel.core.JoinRelType;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.core.Sort;
import org.apache.calcite.rel.core.TableFunctionScan;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Uncollect;
import org.apache.calcite.rel.core.Union;
import org.apache.calcite.rel.core.Values;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.metadata.RelMetadataQuery;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexCorrelVariable;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexLambda;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexSubQuery;
import org.apache.calcite.rex.RexVisitorImpl;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.util.ImmutableBitSet;
import org.dbsp.sqlCompiler.compiler.frontend.statements.DeclareViewStatement;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/** A test oracle for {@link DataLineage}: backward liveness of upstream columns.
 *
 * <p>An upstream column is live if a change of its value can change the output of the plan.
 * The rules go from the view output to the scans. They share no code with the forward rules of
 * {@link DataLineage}, so that one mistake does not appear in both. They over-approximate, except that
 * they skip an input that cannot change the output (see {@link #keepsRowsOf}).
 * The lineage of a view is sound if each live column is a column source or a row source of the view. */
public class Liveness {
    final DataLineage lineage;
    /** The live upstream columns, encoded with {@link DataLineage#encode}. */
    final Set<Long> live = new TreeSet<>();
    /** The upstream columns that are live only because they can break ties of a LIMIT. */
    final Set<Long> tieOnly = new TreeSet<>();
    /** The live fields of the row of each correlation variable. */
    final Map<CorrelationId, BitSet> correlations = new HashMap<>();
    /** True while the visit follows the non-key fields of a Sort with LIMIT or OFFSET. */
    boolean inTie = false;

    Liveness(DataLineage lineage) {
        this.lineage = lineage;
    }

    /** Set in {@code out} the input fields that {@code expression} reads. */
    void refs(RexNode expression, BitSet out) {
        expression.accept(new RexVisitorImpl<Void>(true) {
            @Override
            public Void visitInputRef(RexInputRef ref) {
                out.set(ref.getIndex());
                return null;
            }

            @Override
            public Void visitFieldAccess(RexFieldAccess access) {
                if (access.getReferenceExpr() instanceof RexCorrelVariable variable) {
                    correlations.computeIfAbsent(variable.id, k -> new BitSet()).set(access.getField().getIndex());
                    return null;
                }
                return super.visitFieldAccess(access);
            }

            @Override
            public Void visitCorrelVariable(RexCorrelVariable variable) {
                // The whole row.
                correlations.computeIfAbsent(variable.id, k -> new BitSet())
                        .set(0, variable.getType().getFieldCount());
                return null;
            }

            @Override
            public Void visitSubQuery(RexSubQuery subQuery) {
                visit(subQuery.rel, all(subQuery.rel));
                return super.visitSubQuery(subQuery);
            }

            @Override
            public Void visitLambda(RexLambda lambda) {
                lambda.getExpression().accept(this);
                return null;
            }
        });
    }

    static BitSet all(RelNode rel) {
        BitSet result = new BitSet();
        result.set(0, rel.getRowType().getFieldCount());
        return result;
    }

    /** Visit the inputs of {@code rel} with the live fields {@code in} of the concatenated inputs. */
    void inputs(RelNode rel, BitSet in) {
        // The correlation variables of this node refer to its concatenated inputs.
        for (CorrelationId id: rel.getVariablesSet()) {
            BitSet fields = this.correlations.get(id);
            if (fields != null)
                in.or(fields);
        }
        int offset = 0;
        for (RelNode input: rel.getInputs()) {
            int count = input.getRowType().getFieldCount();
            this.visit(input, in.get(offset, offset + count));
            offset += count;
        }
    }

    /** True if the join keeps each row of the input {@code kept} once, whatever the other input has.
     * Same cases as rule R2 of {@link DataLineage}, written again on purpose. */
    boolean keepsRowsOf(Join join, int kept) {
        RelMetadataQuery mq = join.getCluster().getMetadataQuery();
        RelNode other = join.getInput(1 - kept);
        JoinRelType type = join.getJoinType();
        if (join instanceof AsofJoin)
            return kept == 0 && type == JoinRelType.LEFT_ASOF;
        if (type == JoinRelType.INNER && join.getCondition().isAlwaysTrue()) {
            Double min = mq.getMinRowCount(other);
            Double max = mq.getMaxRowCount(other);
            return min != null && max != null && min == 1 && max == 1;
        }
        boolean outerOnKept = kept == 0 ? type == JoinRelType.LEFT : type == JoinRelType.RIGHT;
        if (!outerOnKept)
            return false;
        JoinInfo info = join.analyzeCondition();
        ImmutableBitSet keys = kept == 0 ? info.rightSet() : info.leftSet();
        if (keys.isEmpty()) {
            Double max = mq.getMaxRowCount(other);
            return max != null && max <= 1;
        }
        return this.isUnique(other, keys);
    }

    /** True if {@code rel} has at most one row for each value of {@code keys}. Knows less than
     * {@link DataLineage#isUnique}, which is sound here: a uniqueness that the oracle does not know only
     * makes more columns live. Calcite does not know the primary keys and the ROW_NUMBER() = 1 filter
     * of a decorrelated ORDER BY ... LIMIT 1, so this method checks them. */
    boolean isUnique(RelNode rel, ImmutableBitSet keys) {
        if (Boolean.TRUE.equals(rel.getCluster().getMetadataQuery().areColumnsUnique(rel, keys)))
            return true;
        if (rel instanceof TableScan scan) {
            DataLineage.Relation relation = this.relationOf(scan);
            return relation != null && !relation.primaryKey().isEmpty() && keys.contains(relation.primaryKey());
        }
        if (rel instanceof Project project) {
            BitSet inputKeys = new BitSet();
            for (int key: keys)
                if (project.getProjects().get(key) instanceof RexInputRef ref)
                    inputKeys.set(ref.getIndex());
            return !inputKeys.isEmpty() && this.isUnique(project.getInput(), ImmutableBitSet.fromBitSet(inputKeys));
        }
        if (rel instanceof Filter filter)
            return isFirstRowNumber(filter, keys) || this.isUnique(filter.getInput(), keys);
        return false;
    }

    /** True if {@code filter} is {@code rn = 1} or {@code rn <= 1}, where {@code rn} is a ROW_NUMBER() of
     * the window below it, with PARTITION BY keys in {@code keys}. */
    static boolean isFirstRowNumber(Filter filter, ImmutableBitSet keys) {
        if (!(filter.getInput() instanceof Window window)
                || !(filter.getCondition() instanceof RexCall call)
                || (call.getKind() != SqlKind.EQUALS && call.getKind() != SqlKind.LESS_THAN_OR_EQUAL)
                || !(call.getOperands().get(0) instanceof RexInputRef ref)
                || !(call.getOperands().get(1) instanceof RexLiteral literal)
                || !Long.valueOf(1).equals(literal.getValueAs(Long.class)))
            return false;
        int field = window.getInput().getRowType().getFieldCount();
        for (Window.Group group: window.groups) {
            for (Window.RexWinAggCall aggregate: group.aggCalls) {
                if (field == ref.getIndex())
                    return aggregate.getKind() == SqlKind.ROW_NUMBER && keys.contains(group.keys);
                field++;
            }
        }
        return false;
    }

    void visit(RelNode rel, BitSet out) {
        if (rel instanceof TableScan scan) {
            this.scan(scan, out);
            return;
        }
        BitSet in = new BitSet();
        if (rel instanceof Project project) {
            for (int i = out.nextSetBit(0); i >= 0; i = out.nextSetBit(i + 1))
                this.refs(project.getProjects().get(i), in);
        } else if (rel instanceof Filter filter) {
            in.or(out);
            this.refs(filter.getCondition(), in);
        } else if (rel instanceof Join join) {
            int leftCount = join.getLeft().getRowType().getFieldCount();
            int rightCount = join.getRight().getRowType().getFieldCount();
            BitSet leftOut = out.get(0, leftCount);
            BitSet rightOut = join.getJoinType().projectsRight() ? out.get(leftCount, leftCount + rightCount) : new BitSet();
            // If the join keeps each row of one input once, and no field of the other input is live,
            // then neither the other input nor the condition can change the output.
            if (rightOut.isEmpty() && this.keepsRowsOf(join, 0)) {
                this.visit(join.getLeft(), leftOut);
                return;
            }
            if (leftOut.isEmpty() && this.keepsRowsOf(join, 1)) {
                this.visit(join.getRight(), rightOut);
                return;
            }
            in.or(leftOut);
            for (int i = rightOut.nextSetBit(0); i >= 0; i = rightOut.nextSetBit(i + 1))
                in.set(leftCount + i);
            this.refs(join.getCondition(), in);
            if (join instanceof AsofJoin asof)
                this.refs(asof.getMatchCondition(), in);
        } else if (rel instanceof Correlate correlate) {
            int leftCount = correlate.getLeft().getRowType().getFieldCount();
            BitSet right = correlate.getJoinType().projectsRight()
                    ? out.get(leftCount, leftCount + correlate.getRight().getRowType().getFieldCount()) : new BitSet();
            this.visit(correlate.getRight(), right);
            BitSet left = out.get(0, leftCount);
            BitSet correlated = this.correlations.get(correlate.getCorrelationId());
            if (correlated != null)
                left.or(correlated);
            this.visit(correlate.getLeft(), left);
            return;
        } else if (rel instanceof Aggregate aggregate) {
            boolean hasOneRow = aggregate.getGroupType() == Aggregate.Group.SIMPLE && aggregate.getGroupSet().isEmpty();
            int groupCount = aggregate.getGroupCount();
            // An aggregate with no GROUP BY has one row for any input.
            if (hasOneRow && out.nextSetBit(groupCount) < 0)
                return;
            for (int key: aggregate.getGroupSet())
                in.set(key);
            for (int i = 0; i < aggregate.getAggCallList().size(); i++) {
                if (!out.get(groupCount + i))
                    continue;
                AggregateCall call = aggregate.getAggCallList().get(i);
                for (int arg: call.getArgList())
                    in.set(arg);
                if (call.filterArg >= 0)
                    in.set(call.filterArg);
                for (RelFieldCollation c: call.getCollation().getFieldCollations())
                    in.set(c.getFieldIndex());
                if (call.distinctKeys != null)
                    for (int key: call.distinctKeys)
                        in.set(key);
            }
        } else if (rel instanceof Collect) {
            // A Collect has one row for any input.
            if (out.isEmpty())
                return;
            in = all(rel.getInput(0));
        } else if (rel instanceof Window window) {
            int inputCount = window.getInput().getRowType().getFieldCount();
            in.or(out.get(0, inputCount));
            int index = inputCount;
            for (Window.Group group: window.groups) {
                boolean isLive = false;
                for (Window.RexWinAggCall call: group.aggCalls) {
                    if (out.get(index)) {
                        isLive = true;
                        BitSet operands = new BitSet();
                        this.refs(call, operands);
                        in.or(operands.get(0, inputCount));
                    }
                    index++;
                }
                if (isLive) {
                    for (int key: group.keys)
                        in.set(key);
                    for (RelFieldCollation c: group.orderKeys.getFieldCollations())
                        in.set(c.getFieldIndex());
                }
            }
        } else if (rel instanceof Sort sort) {
            in.or(out);
            // Without LIMIT or OFFSET the sort only orders the rows. Order is not a part of the view
            // contents, and the pipelines compile with --ignoreOrder.
            if (sort.fetch != null || sort.offset != null) {
                for (RelFieldCollation c: sort.getCollation().getFieldCollations())
                    in.set(c.getFieldIndex());
                // Ties: the other fields can decide which rows remain. The check does not require them,
                // because the lineage does not report them.
                BitSet tie = all(sort.getInput());
                tie.andNot(in);
                boolean saved = this.inTie;
                this.inTie = true;
                this.visit(sort.getInput(), tie);
                this.inTie = saved;
            }
        } else if (rel instanceof SetOp setOp) {
            boolean allFields = !setOp.all || !(setOp instanceof Union);
            for (RelNode input: setOp.getInputs())
                this.visit(input, allFields ? all(input) : (BitSet) out.clone());
            return;
        } else if (rel instanceof Values) {
            return;
        } else if (rel instanceof Uncollect uncollect) {
            List<Integer> passthrough = uncollect.getPassthroughFieldIndices().asList();
            ImmutableBitSet collections = uncollect.getCollectionFieldIndices();
            if (collections.isEmpty())
                collections = ImmutableBitSet.range(uncollect.getInput().getRowType().getFieldCount());
            for (int i = out.nextSetBit(0); i >= 0; i = out.nextSetBit(i + 1))
                if (i < passthrough.size())
                    in.set(passthrough.get(i));
            for (int key: collections)
                in.set(key);
        } else if (rel instanceof TableFunctionScan function) {
            int inputCount = 0;
            for (RelNode input: function.getInputs())
                inputCount += input.getRowType().getFieldCount();
            in.or(out.get(0, inputCount));
            this.refs(function.getCall(), in);
        } else {
            // A node that the oracle does not know: all input fields are live.
            int inputCount = 0;
            for (RelNode input: rel.getInputs())
                inputCount += input.getRowType().getFieldCount();
            in.set(0, inputCount);
        }
        this.inputs(rel, in);
    }

    @Nullable
    DataLineage.Relation relationOf(TableScan scan) {
        String name = Utilities.last(scan.getTable().getQualifiedName());
        DataLineage.Relation relation = this.lineage.byName.get(name);
        if (relation == null && name.endsWith(DeclareViewStatement.declSuffix))
            relation = this.lineage.byName.get(name.substring(0, name.length() - DeclareViewStatement.declSuffix.length()));
        return relation;
    }

    void scan(TableScan scan, BitSet out) {
        DataLineage.Relation relation = this.relationOf(scan);
        if (relation == null)
            return;
        for (int i = out.nextSetBit(0); i >= 0; i = out.nextSetBit(i + 1)) {
            long column = DataLineage.encode(relation.index(), i);
            if (this.inTie) {
                if (!this.live.contains(column))
                    this.tieOnly.add(column);
            } else {
                this.live.add(column);
                this.tieOnly.remove(column);
            }
        }
    }
}
