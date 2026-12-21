package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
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
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/** The kernel of a {@link DBSPAsofJoinOperator}.  Inputs 0 and 1 are snapshots of the changes of
 * a left and a right stream in this step; inputs 2 and 3 are the integrals of the same streams
 * before the step.  The function and the timestamp closures read the rows with their columns in
 * the original order; the inputs hold the rows with the time first.  The output pairs each left
 * row with the latest right row of its key at or before its time. */
public final class DBSPAsofJoinKernelOperator extends DBSPSimpleOperator implements IPrimitive {
    public final DBSPClosureExpression leftTimestamp;
    public final DBSPClosureExpression rightTimestamp;
    /** Compares a left time with a right time. */
    public final DBSPExpression comparator;
    public final boolean isLeft;

    public DBSPAsofJoinKernelOperator(CalciteRelNode node, DBSPTypeZSet outputType, DBSPExpression function,
                                      DBSPClosureExpression leftTimestamp, DBSPClosureExpression rightTimestamp,
                                      DBSPExpression comparator, boolean isLeft,
                                      OutputPort leftChanges, OutputPort rightChanges,
                                      OutputPort leftBefore, OutputPort rightBefore) {
        super(node, "asof_join_kernel", function, outputType);
        this.leftTimestamp = leftTimestamp;
        this.rightTimestamp = rightTimestamp;
        this.comparator = comparator;
        this.isLeft = isLeft;
        this.addInput(leftChanges);
        this.addInput(rightChanges);
        this.addInput(leftBefore);
        this.addInput(rightBefore);
        Utilities.enforce(leftChanges.outputType().sameType(leftBefore.outputType()),
                () -> "ASOF join kernel " + this + " reads left changes of type " + leftChanges.outputType() +
                        " and a left integral of type " + leftBefore.outputType());
        Utilities.enforce(rightChanges.outputType().sameType(rightBefore.outputType()),
                () -> "ASOF join kernel " + this + " reads right changes of type " + rightChanges.outputType() +
                        " and a right integral of type " + rightBefore.outputType());
        Utilities.enforce(leftChanges.getOutputIndexedZSetType().keyType.sameType(
                rightChanges.getOutputIndexedZSetType().keyType),
                () -> "ASOF join kernel " + this + " joins keys of different types");
    }

    @Override
    protected StreamKind computeOutputKind() {
        this.requireInputAmong(0, StreamKind.DELTA_SNAPSHOT);
        this.requireInputAmong(1, StreamKind.DELTA_SNAPSHOT);
        this.requireInputAmong(2, StreamKind.COLLECTION_SNAPSHOT);
        this.requireInputAmong(3, StreamKind.COLLECTION_SNAPSHOT);
        return StreamKind.DELTA;
    }

    @Override
    public void accept(InnerVisitor visitor) {
        super.accept(visitor);
        visitor.property("leftTimestamp");
        this.leftTimestamp.accept(visitor);
        visitor.property("rightTimestamp");
        this.rightTimestamp.accept(visitor);
        visitor.property("comparator");
        this.comparator.accept(visitor);
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPAsofJoinKernelOperator otherOperator = other.as(DBSPAsofJoinKernelOperator.class);
        return otherOperator != null
                && this.isLeft == otherOperator.isLeft
                && EquivalenceContext.equiv(this.leftTimestamp, otherOperator.leftTimestamp)
                && EquivalenceContext.equiv(this.rightTimestamp, otherOperator.rightTimestamp)
                && EquivalenceContext.equiv(this.comparator, otherOperator.comparator);
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType))
            return new DBSPAsofJoinKernelOperator(this.getRelNode(), outputType.to(DBSPTypeZSet.class),
                    Objects.requireNonNull(function), this.leftTimestamp, this.rightTimestamp,
                    this.comparator, this.isLeft,
                    newInputs.get(0), newInputs.get(1), newInputs.get(2), newInputs.get(3))
                    .copyAnnotations(this);
        return this;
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
    public static DBSPAsofJoinKernelOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = commonInfoFromJson(node, decoder);
        DBSPClosureExpression leftTimestamp =
                fromJsonInner(node, "leftTimestamp", decoder, DBSPClosureExpression.class);
        DBSPClosureExpression rightTimestamp =
                fromJsonInner(node, "rightTimestamp", decoder, DBSPClosureExpression.class);
        DBSPExpression comparator = fromJsonInner(node, "comparator", decoder, DBSPExpression.class);
        boolean isLeft = Utilities.getBooleanProperty(node, "isLeft");
        return new DBSPAsofJoinKernelOperator(CalciteEmptyRel.INSTANCE, info.getZsetType(), info.getFunction(),
                leftTimestamp, rightTimestamp, comparator, isLeft,
                info.getInput(0), info.getInput(1), info.getInput(2), info.getInput(3))
                .addAnnotations(info.annotations(), DBSPAsofJoinKernelOperator.class);
    }
}
