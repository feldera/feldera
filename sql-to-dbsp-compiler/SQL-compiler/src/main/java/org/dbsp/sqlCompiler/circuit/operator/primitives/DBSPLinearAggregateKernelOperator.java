package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.Annotations;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.IMultiOutput;
import org.dbsp.sqlCompiler.circuit.operator.IPrimitive;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.IIndentStream;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.List;

/** The kernel of a {@link DBSPAggregateLinearPostprocessOperator}.  It keeps the sums of each
 * group.  Input 0 is a snapshot of the changes of a stream in this step; input 1 is the integral
 * of the sums before the step.  {@link #function} computes the terms that a row adds to the sums
 * of its group.  Output 0 holds the changes of the sums.  Output 1 holds the changes of the
 * aggregate, which {@link #postProcess} computes from the sums of a group. */
public final class DBSPLinearAggregateKernelOperator extends DBSPOperator implements IMultiOutput, IPrimitive {
    public static final String OPERATION = "linear_aggregate_kernel";
    public final DBSPClosureExpression function;
    public final DBSPClosureExpression postProcess;
    /** The type of output 1. */
    public final DBSPTypeIndexedZSet outputType;
    /** The type of output 0 and of input 1. */
    final DBSPTypeIndexedZSet sumsType;

    /** The type of the sums: for each key of {@code outputType}, the result of {@code function}. */
    public static DBSPTypeIndexedZSet sumsType(DBSPTypeIndexedZSet outputType, DBSPClosureExpression function) {
        return new DBSPTypeIndexedZSet(outputType.getNode(), outputType.keyType, function.getResultType());
    }

    public DBSPLinearAggregateKernelOperator(CalciteRelNode node, DBSPTypeIndexedZSet outputType,
                                             DBSPClosureExpression function, DBSPClosureExpression postProcess,
                                             OutputPort changes, OutputPort before) {
        super(node);
        this.outputType = outputType;
        this.function = function;
        this.postProcess = postProcess;
        this.sumsType = sumsType(outputType, function);
        this.addInput(changes);
        this.addInput(before);
        Utilities.enforce(function.parameters.length == 1);
        Utilities.enforce(postProcess.parameters.length == 1);
        Utilities.enforce(postProcess.parameters[0].getType().sameType(function.getResultType()));
        Utilities.enforce(outputType.elementType.sameType(postProcess.getResultType()));
        DBSPTypeIndexedZSet changesType = changes.getOutputIndexedZSetType();
        Utilities.enforce(changesType.keyType.sameType(outputType.keyType));
        Utilities.enforce(changesType.elementType.ref().sameType(function.parameters[0].getType()));
        Utilities.enforce(before.outputType().sameType(this.sumsType),
                () -> "Linear aggregate kernel " + this + " keeps sums of type " + this.sumsType +
                        " but reads the sums before the step as " + before.outputType());
    }

    @Override
    public boolean hasOutput(int outputNumber) {
        return outputNumber == 0 || outputNumber == 1;
    }

    @Override
    public int outputCount() {
        return 2;
    }

    @Override
    public DBSPType outputType(int outputNo) {
        return switch (outputNo) {
            case 0 -> this.sumsType;
            case 1 -> this.outputType;
            default -> throw new InternalCompilerError("No output " + outputNo, this);
        };
    }

    @Override
    public StreamKind outputKind(int outputNo) {
        this.requireInputAmong(0, StreamKind.DELTA_SNAPSHOT);
        this.requireInputAmong(1, StreamKind.COLLECTION_SNAPSHOT);
        if (!this.hasOutput(outputNo))
            throw new InternalCompilerError("No output " + outputNo, this);
        return StreamKind.DELTA;
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        DBSPLinearAggregateKernelOperator otherOperator = other.as(DBSPLinearAggregateKernelOperator.class);
        return otherOperator != null
                && this.sameInputs(other)
                && this.function.equivalent(otherOperator.function)
                && this.postProcess.equivalent(otherOperator.postProcess);
    }

    @Override
    public DBSPOperator withInputs(List<OutputPort> newInputs, boolean force) {
        Utilities.enforce(newInputs.size() == 2);
        if (force || this.inputsDiffer(newInputs))
            return new DBSPLinearAggregateKernelOperator(this.getRelNode(), this.outputType,
                    this.function, this.postProcess, newInputs.get(0), newInputs.get(1))
                    .copyAnnotations(this);
        return this;
    }

    @Override
    public DBSPOperator asOperator() {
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

    @Override
    public void accept(InnerVisitor visitor) {
        visitor.property("outputType");
        this.outputType.accept(visitor);
        visitor.property("function");
        this.function.accept(visitor);
        visitor.property("postProcess");
        this.postProcess.accept(visitor);
    }

    @Override
    public IIndentStream toString(IIndentStream builder) {
        return builder.append("let ")
                .append(this.getNodeName(false))
                .append(" = ")
                .append(this.inputs.get(0).getOutputName())
                .append(".")
                .append(OPERATION)
                .append("(&")
                .append(this.inputs.get(1).getOutputName())
                .append(", ")
                .append(this.function)
                .append(", ")
                .append(this.postProcess)
                .append(");");
    }

    @SuppressWarnings("unused")
    public static DBSPLinearAggregateKernelOperator fromJson(JsonNode node, JsonDecoder decoder) {
        // Read in the order of accept(InnerVisitor)
        DBSPTypeIndexedZSet outputType = fromJsonInner(node, "outputType", decoder, DBSPTypeIndexedZSet.class);
        DBSPClosureExpression function = fromJsonInner(node, "function", decoder, DBSPClosureExpression.class);
        DBSPClosureExpression postProcess = fromJsonInner(node, "postProcess", decoder, DBSPClosureExpression.class);
        List<OutputPort> inputs = Linq.list(Linq.map(
                Utilities.getProperty(node, "inputs").elements(), e -> OutputPort.fromJson(e, decoder)));
        Utilities.enforce(inputs.size() == 2);
        return new DBSPLinearAggregateKernelOperator(CalciteEmptyRel.INSTANCE, outputType,
                function, postProcess, inputs.get(0), inputs.get(1))
                .addAnnotations(Annotations.fromJson(Utilities.getProperty(node, "annotations")),
                        DBSPLinearAggregateKernelOperator.class);
    }
}
