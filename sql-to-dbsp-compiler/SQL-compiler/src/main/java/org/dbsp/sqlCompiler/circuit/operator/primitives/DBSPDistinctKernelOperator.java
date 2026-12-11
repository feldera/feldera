package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.IPrimitive;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.List;

/** The kernel of a {@link DBSPDistinctOperator}.  Models the low-level DBSP operators
 * {@code DistinctIncrementalTotal} and, in a nested circuit, {@code DistinctIncremental}.
 * Input 0 is a snapshot of the changes of a stream in this step;
 * input 1 is the integral of the same stream before the step.  The output holds the changes of
 * the set of rows that have a positive weight: a row enters with weight 1 when its weight
 * becomes positive, and leaves when its weight stops being positive. */
public final class DBSPDistinctKernelOperator extends DBSPBinaryOperator implements IPrimitive {
    public DBSPDistinctKernelOperator(CalciteRelNode node, OutputPort changes, OutputPort before) {
        super(node, "distinct_kernel", null, changes.outputType(), changes, before);
        Utilities.enforce(changes.outputType().sameType(before.outputType()),
                () -> "Distinct kernel " + this + " reads changes of type " + changes.outputType() +
                        " and an integral of type " + before.outputType());
    }

    @Override
    protected StreamKind computeOutputKind() {
        StreamKind changes = this.left().kind();
        StreamKind before = this.right().kind();
        Utilities.enforce(changes == StreamKind.DELTA_SNAPSHOT && before == StreamKind.COLLECTION_SNAPSHOT,
                () -> "Distinct kernel " + this + " reads " + changes + " and " + before +
                        "; it needs " + StreamKind.DELTA_SNAPSHOT + " and " + StreamKind.COLLECTION_SNAPSHOT);
        return StreamKind.DELTA;
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        Utilities.enforce(function == null);
        if (this.mustReplace(force, null, newInputs, outputType))
            return new DBSPDistinctKernelOperator(this.getRelNode(), newInputs.get(0), newInputs.get(1))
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
    public static DBSPDistinctKernelOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = commonInfoFromJson(node, decoder);
        return new DBSPDistinctKernelOperator(CalciteEmptyRel.INSTANCE, info.getInput(0), info.getInput(1))
                .addAnnotations(info.annotations(), DBSPDistinctKernelOperator.class);
    }
}
