package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.IPrimitive;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregateList;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregator;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.List;

/** The kernel of a {@link DBSPAggregateOperator}.  Models the low-level DBSP operators
 * {@code AggregateIncremental} and {@code Upsert}.  Input 0 is a snapshot of the changes of a
 * stream in this step; input 1 is the integral of the same stream after the step; input 2 is
 * the integral of the output before the step.  For each key that changes, the output removes
 * the result that the key has before the step, and inserts the aggregate of the values that
 * the key has after the step.  Like the aggregate, the kernel has either a function or a list
 * of aggregates. */
public final class DBSPAggregateKernelOperator extends DBSPSimpleOperator implements IPrimitive {
    @Nullable
    public final DBSPAggregateList aggregateList;

    public DBSPAggregateKernelOperator(CalciteRelNode node, DBSPTypeIndexedZSet outputType,
                                       @Nullable DBSPAggregator function,
                                       @Nullable DBSPAggregateList aggregateList,
                                       OutputPort changes, OutputPort after, OutputPort before) {
        super(node, "aggregate_kernel", function, outputType);
        this.aggregateList = aggregateList;
        Utilities.enforce((function == null) != (aggregateList == null),
                () -> "Aggregate kernel " + this + " needs either a function or a list of aggregates");
        this.addInput(changes);
        this.addInput(after);
        this.addInput(before);
        Utilities.enforce(changes.outputType().sameType(after.outputType()),
                () -> "Aggregate kernel " + this + " reads changes of type " + changes.outputType() +
                        " and an integral of type " + after.outputType());
        Utilities.enforce(changes.getOutputIndexedZSetType().keyType.sameType(outputType.keyType));
        Utilities.enforce(before.outputType().sameType(outputType),
                () -> "Aggregate kernel " + this + " produces " + outputType +
                        " but reads the output before the step as " + before.outputType());
    }

    @Override
    protected StreamKind computeOutputKind() {
        this.requireInputAmong(0, StreamKind.DELTA_SNAPSHOT);
        this.requireInputAmong(1, StreamKind.COLLECTION_SNAPSHOT);
        this.requireInputAmong(2, StreamKind.COLLECTION_SNAPSHOT);
        return StreamKind.DELTA;
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType)) {
            return new DBSPAggregateKernelOperator(this.getRelNode(),
                    outputType.to(DBSPTypeIndexedZSet.class),
                    (DBSPAggregator) function, this.aggregateList,
                    newInputs.get(0), newInputs.get(1), newInputs.get(2))
                    .copyAnnotations(this);
        }
        return this;
    }

    @Override
    public void accept(InnerVisitor visitor) {
        if (this.aggregateList != null) {
            visitor.property("aggregate");
            this.aggregateList.accept(visitor);
        }
        super.accept(visitor);
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPAggregateKernelOperator otherOperator = other.as(DBSPAggregateKernelOperator.class);
        return otherOperator != null
                && EquivalenceContext.equiv(this.aggregateList, otherOperator.aggregateList);
    }

    @Override
    public void accept(CircuitVisitor visitor) {
        visitor.push(this);
        VisitDecision decision = visitor.preorder(this);
        if (!decision.stop())
            visitor.postorder(this);
        visitor.pop(this);
    }

    @SuppressWarnings("unused")
    public static DBSPAggregateKernelOperator fromJson(JsonNode node, JsonDecoder decoder) {
        // The aggregate list is written before the common properties, so it is read first
        DBSPAggregateList aggregate = null;
        if (node.has("aggregate"))
            aggregate = fromJsonInner(node, "aggregate", decoder, DBSPAggregateList.class);
        CommonInfo info = commonInfoFromJson(node, decoder);
        return new DBSPAggregateKernelOperator(CalciteEmptyRel.INSTANCE, info.getIndexedZsetType(),
                (DBSPAggregator) info.function(), aggregate,
                info.getInput(0), info.getInput(1), info.getInput(2))
                .addAnnotations(info.annotations(), DBSPAggregateKernelOperator.class);
    }
}
