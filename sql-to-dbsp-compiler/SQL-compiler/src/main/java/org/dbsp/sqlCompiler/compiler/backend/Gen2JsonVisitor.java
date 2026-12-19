package org.dbsp.sqlCompiler.compiler.backend;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDelayOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.ISplitInput;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDelayInputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDelayOutputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralInputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralOutputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPReorderOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.util.Utilities;

import java.util.HashMap;
import java.util.Map;

/** Serializes as JSON a circuit by writing operators represented as pairs of halves
 * as a single node each, and each Reorder with the layout of its output. */
public class Gen2JsonVisitor extends ToJsonOuterVisitor {
    /** The class name of the node written for the two halves of an integral.  Output 0 of the
     * node is the stream of the output half: the integral before the step. */
    public static final String INTEGRAL = "DBSPIntegralOperator";
    /** The output of the {@link #INTEGRAL} node that is the stream of the input half:
     * the integral after the step. */
    public static final int INTEGRAL_AFTER_STEP = 1;

    /** Maps the output half of each split operator to its input half. */
    final Map<DBSPOperator, DBSPSimpleOperator> inputHalf;

    public Gen2JsonVisitor(DBSPCompiler compiler, int verbosity, ToJsonInnerVisitor innerVisitor) {
        super(compiler, verbosity, innerVisitor);
        this.inputHalf = new HashMap<>();
    }

    public static Gen2JsonVisitor create(DBSPCompiler compiler, int verbosity) {
        return new Gen2JsonVisitor(compiler, verbosity, createInner(compiler));
    }

    void findSplitOperators(Iterable<DBSPOperator> operators) {
        for (DBSPOperator operator: operators) {
            ISplitInput split = operator.as(ISplitInput.class);
            if (split != null)
                Utilities.putNew(this.inputHalf, split.splitOutput().outputPort().node(),
                        operator.to(DBSPSimpleOperator.class));
            DBSPNestedOperator nested = operator.as(DBSPNestedOperator.class);
            if (nested != null)
                this.findSplitOperators(nested.getAllOperators());
        }
    }

    @Override
    public VisitDecision preorder(DBSPCircuit circuit) {
        this.inputHalf.clear();
        this.findSplitOperators(circuit.allOperators);
        return super.preorder(circuit);
    }

    /** A reference to 'port' that does not serialize its operator, which can come later. */
    void reference(OutputPort port) {
        DBSPOperator node = port.node();
        int outputNumber = port.outputNumber;
        DBSPIntegralInputOperator integral = node.as(DBSPIntegralInputOperator.class);
        if (integral != null) {
            // The node written for the two halves of an integral has the id of the output half;
            // the stream of the input half is output INTEGRAL_AFTER_STEP of that node
            node = integral.output;
            outputNumber = INTEGRAL_AFTER_STEP;
        }
        this.stream.beginObject()
                .label("outputNumber").append(outputNumber)
                .label("operator").beginObject()
                .label("node").append(node.getId());
        this.stream.endObject();
        this.stream.endObject();
    }

    /** Writes an edge that reads {@code port}. */
    @Override
    protected void edge(OutputPort port) {
        Utilities.enforce(!port.node().is(DBSPDelayInputOperator.class),
                () -> "The input half of a delay produces no stream, but an edge reads " + port.node());
        if (port.node().is(DBSPIntegralInputOperator.class))
            // The input half of an integral is not a node of the JSON
            this.reference(port);
        else
            super.edge(port);
    }

    /** Writes 'output' and its input half as one node with the class name 'className'. */
    VisitDecision fused(DBSPSimpleOperator output, String className) {
        if (this.checkDone(output, false))
            return VisitDecision.STOP;
        DBSPSimpleOperator input = Utilities.getExists(this.inputHalf, output);
        this.stream.beginObject()
                .label("class").append(className);
        this.property("id");
        this.stream.append(output.getId());
        this.serialized.add(output.getId());
        this.label("annotations");
        output.annotations.asJson(this.stream);
        this.label("inputs");
        this.stream.beginArray();
        for (OutputPort port: input.inputs)
            this.reference(port);
        this.stream.endArray();
        output.accept(this.innerVisitor);
        this.stream.endObject();
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPIntegralOutputOperator operator) {
        return this.fused(operator, INTEGRAL);
    }

    @Override
    public VisitDecision preorder(DBSPDelayOutputOperator operator) {
        return this.fused(operator, DBSPDelayOperator.class.getSimpleName());
    }

    @Override
    public VisitDecision preorder(DBSPReorderOperator operator) {
        if (super.preorder(operator).stop())
            return VisitDecision.STOP;
        // For each output value column, the input value column it holds
        this.label("columns");
        this.stream.beginArray();
        for (int column: operator.columns())
            this.stream.append(column);
        this.stream.endArray();
        // One entry for each leading output column, the most significant first; the other
        // columns are ascending with NULL first
        this.label("order");
        this.stream.beginArray();
        for (DBSPReorderOperator.SortKey key: operator.sortKeys()) {
            this.stream.beginObject()
                    .label("descending").append(key.descending())
                    .label("nullsFirst").append(key.nullsFirst());
            this.stream.endObject();
        }
        this.stream.endArray();
        return VisitDecision.CONTINUE;
    }

    /** The node of the output half contains the input half */
    @Override
    public VisitDecision preorder(DBSPIntegralInputOperator operator) {
        return VisitDecision.STOP;
    }

    /** The node of the output half contains the input half */
    @Override
    public VisitDecision preorder(DBSPDelayInputOperator operator) {
        return VisitDecision.STOP;
    }
}
