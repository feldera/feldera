package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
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
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/** The kernel of a {@link DBSPIndexedTopKOperator}.  Input 0 is a snapshot of the changes of a
 * stream in this step; input 1 is the integral of the same stream before the step.  The
 * comparator and the other fields of the top-k read values of a type V; the inputs hold V with
 * the columns that the comparator reads first, then the other columns.  For each key that
 * changes, the output removes the rows that the top k of the key produce before the step, and
 * inserts the rows that they produce after the step. */
public final class DBSPTopKKernelOperator extends DBSPBinaryOperator implements IPrimitive {
    public final DBSPIndexedTopKOperator.Numbering numbering;
    public final DBSPExpression limit;
    public final DBSPClosureExpression outputProducer;

    public DBSPTopKKernelOperator(CalciteRelNode node, DBSPIndexedTopKOperator.Numbering numbering,
                                  DBSPExpression comparator, DBSPExpression limit,
                                  DBSPClosureExpression outputProducer, DBSPTypeIndexedZSet outputType,
                                  OutputPort changes, OutputPort before) {
        super(node, "topk_kernel", comparator, outputType, changes, before);
        this.numbering = numbering;
        this.limit = limit;
        this.outputProducer = outputProducer;
        Utilities.enforce(changes.outputType().sameType(before.outputType()),
                () -> "Top-k kernel " + this + " reads changes of type " + changes.outputType() +
                        " and an integral of type " + before.outputType());
        Utilities.enforce(changes.getOutputIndexedZSetType().keyType.sameType(outputType.keyType));
    }

    @Override
    protected StreamKind computeOutputKind() {
        this.requireInputAmong(0, StreamKind.DELTA_SNAPSHOT);
        this.requireInputAmong(1, StreamKind.COLLECTION_SNAPSHOT);
        return StreamKind.DELTA;
    }

    @Override
    public void accept(InnerVisitor visitor) {
        super.accept(visitor);
        visitor.property("limit");
        this.limit.accept(visitor);
        visitor.property("outputProducer");
        this.outputProducer.accept(visitor);
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPTopKKernelOperator otherOperator = other.as(DBSPTopKKernelOperator.class);
        return otherOperator != null
                && this.numbering == otherOperator.numbering
                && EquivalenceContext.equiv(this.limit, otherOperator.limit)
                && EquivalenceContext.equiv(this.outputProducer, otherOperator.outputProducer);
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType))
            return new DBSPTopKKernelOperator(this.getRelNode(), this.numbering,
                    Objects.requireNonNull(function), this.limit, this.outputProducer,
                    outputType.to(DBSPTypeIndexedZSet.class),
                    newInputs.get(0), newInputs.get(1))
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
    public static DBSPTopKKernelOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = commonInfoFromJson(node, decoder);
        DBSPExpression limit = fromJsonInner(node, "limit", decoder, DBSPExpression.class);
        DBSPClosureExpression outputProducer =
                fromJsonInner(node, "outputProducer", decoder, DBSPClosureExpression.class);
        DBSPIndexedTopKOperator.Numbering numbering =
                DBSPIndexedTopKOperator.Numbering.valueOf(Utilities.getStringProperty(node, "numbering"));
        return new DBSPTopKKernelOperator(CalciteEmptyRel.INSTANCE, numbering, info.getFunction(), limit,
                outputProducer, info.getIndexedZsetType(),
                info.getInput(0), info.getInput(1))
                .addAnnotations(info.annotations(), DBSPTopKKernelOperator.class);
    }
}
