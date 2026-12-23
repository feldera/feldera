/*
 * Copyright 2022 VMware, Inc.
 * SPDX-License-Identifier: MIT
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.ICircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ICompilerComponent;
import org.dbsp.sqlCompiler.ir.DBSPNode;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.circuit.operator.*;
import org.dbsp.sqlCompiler.circuit.operator.primitives.*;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.util.IWritesLogs;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.*;

/** This visitor rewrites a circuit by replacing each operator
 * recursively with an equivalent one.
 * The entire work is done in 'postorder' methods, except for ICircuit nodes.
 * Each operator is replaced in one of two cases:
 * - any of its inputs has changed
 * - the 'force' flag is 'true'.
 * This visitor is a base class for all visitors that modify circuits. */
public class CircuitCloneVisitor extends CircuitVisitor implements IWritesLogs, ICompilerComponent {
    /** For each {@link OutputPort} in the original circuit an {@link OutputPort} in the
     * result circuit which computes the same result. */
    protected Map<OutputPort, OutputPort> remap;
    protected Map<ICircuit, ICircuit> circuitRemap;
    protected final boolean force;
    protected Set<IDBSPOuterNode> visited = new HashSet<>();
    /** Stack of circuits under construction.  Not the same as 'current': current
     * has nodes from the *old* circuit, whereas these are nodes in the *new* circuit. */
    protected final List<ICircuit> underConstruction;
    /** True if the rewriting never changes the output type of an operator */
    protected boolean preservesTypes = true;
    /** True if the rewriting never changes the kind of stream an operator produces */
    protected boolean preservesKinds = true;

    public CircuitCloneVisitor(DBSPCompiler compiler, boolean force) {
        super(compiler);
        this.remap = new HashMap<>();
        this.circuitRemap = new HashMap<>();
        this.force = force;
        this.underConstruction = new ArrayList<>();
    }

    /** Whether the circuit this visitor produces is incremental; only IncrementalizeVisitor changes it. */
    protected boolean resultIncremental(DBSPCircuit circuit) {
        return circuit.incremental;
    }

    public CircuitCloneVisitor withPreservesTypes(boolean preservesTypes) {
        this.preservesTypes = preservesTypes;
        return this;
    }

    public OutputPort mapped(OutputPort original) {
        return Utilities.getExists(this.remap, original);
    }

    /** The input half of a split operator must feed the replacement of its output half,
     * which this visitor has already mapped, because the output half precedes the input half.
     * @param newPort  Port about to replace a port of the previous circuit.
     * @param add      True if the newPort.node() operator is not yet in the new circuit.
     * @return         newPort, or the output port of a copy of its operator that feeds the
     *                 replacement output half. */
    OutputPort relinkSplit(OutputPort newPort, boolean add) {
        ISplitInput first = newPort.node().as(ISplitInput.class);
        if (first == null)
            return newPort;
        OutputPort second = first.splitOutput().outputPort();
        OutputPort replacement = this.remap.get(second);
        if (replacement == null || replacement.equals(second))
            return newPort;
        Utilities.enforce(add, () -> this + ": " + newPort.node() + " is already in the circuit, but it feeds "
                + second.node() + ", which was replaced by " + replacement.node());
        return first.withSplitOutput(replacement.node().to(ISplitOutput.class)).outputPort();
    }

    /**
     * The output that used to be computed by 'old' is now
     * computed by 'newPort',
     * @param oldPort  Port in the previous circuit.
     * @param port     Port replacing it in the new circuit.
     * @param add      If true add the port.node() operator to the new circuit.
     *                 This may not be necessary if the operator has already been added. */
    protected void map(OutputPort oldPort, OutputPort port, boolean add) {
        OutputPort newPort = this.relinkSplit(port, add);
        if (!oldPort.equals(newPort)) {
            if (this.preservesTypes && oldPort.exists() && newPort.exists()) {
                Utilities.enforce(oldPort.outputType().sameType(newPort.outputType()),
                        () -> "Replacing operator with type\n" + oldPort.outputType() +
                                " with new type\n" + newPort.outputType());
            }
            if (this.preservesKinds && oldPort.exists() && newPort.exists()) {
                Utilities.enforce(oldPort.kind() == newPort.kind(),
                        () -> this + ": replacing " + oldPort + " producing " + oldPort.kind() +
                                " with " + newPort + " producing " + newPort.kind());
            }
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(this::toString)
                    .append(":")
                    .appendSupplier(oldPort::toString)
                    .append(" -> ")
                    .appendSupplier(newPort::toString)
                    .newline();
        }
        Utilities.putNew(this.remap, oldPort, newPort);
        if (add)
            this.addOperator(newPort.node());
    }

    protected void map(DBSPSimpleOperator old, DBSPSimpleOperator newOp, boolean add) {
        this.map(old.outputPort(), newOp.outputPort(), add);
    }

    protected void map(IMultiOutput old, IMultiOutput newOp, boolean add) {
        Utilities.enforce(old.outputCount() == newOp.outputCount());
        for (int i = 0; i < old.outputCount(); i++) {
            // Only add for the last port
            boolean toAdd = i == old.outputCount() - 1 && add;
            this.map(old.getOutput(i), newOp.getOutput(i), toAdd);
        }
    }

    protected void map(OutputPort old, OutputPort newOp) {
        this.map(old, newOp, true);
        Utilities.enforce(old.node() == this.getCurrent());
    }

    protected void map(DBSPSimpleOperator old, DBSPSimpleOperator newOp) {
        this.map(old.outputPort(), newOp.outputPort());
    }

    protected void map(ICircuit old, ICircuit newOp) {
        if (newOp.is(DBSPOperator.class))
            this.addOperator(newOp.to(DBSPOperator.class));
        Utilities.putNew(this.circuitRemap, old, newOp);
    }

    /**
     * Add an operator to the produced circuit.
     * @param operator  Operator to add. */
    protected void addOperator(DBSPOperator operator) {
        Logger.INSTANCE.belowLevel(this, 2)
                .appendSupplier(this::toString)
                .append(" adding ")
                .appendSupplier(operator::toString)
                .newline();
        ICircuit parent = this.getUnderConstruction();
        parent.addOperator(operator);
    }

    /**
     * Replace the specified operator with an equivalent one
     * by replacing all the inputs with their replacements from the 'mapped' map.
     * @param operator  Operator to replace. */
    public void replace(DBSPSimpleOperator operator) {
        if (this.visited.contains(operator))
            // Graph can be a DAG
            return;
        this.visited.add(operator);
        List<OutputPort> sources = Linq.map(operator.inputs, this::mapped);
        if (!Linq.same(sources, operator.inputs)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .appendSupplier(this::toString)
                    .append(" replacing inputs of ")
                    .increase()
                    .appendSupplier(operator::toString)
                    .append(":")
                    .joinSupplier(", ", () -> Linq.map(operator.inputs, OutputPort::toString))
                    .newline()
                    .append("with:")
                    .joinSupplier(", ", () -> Linq.map(sources, OutputPort::toString))
                    .newline()
                    .decrease();
        }
        DBSPOperator result = operator.withInputs(sources, this.force);
        this.map(operator, result.to(DBSPSimpleOperator.class));
    }

    /**
     * Replace the specified operator with an equivalent one
     * by replacing all the inputs with their replacements from the 'mapped' map.
     * @param operator  Operator to replace. */
    public void replaceMultiOutput(IMultiOutput operator) {
        DBSPOperator op = operator.asOperator();
        if (this.visited.contains(op))
            // Graph can be a DAG
            return;
        this.visited.add(op);
        List<OutputPort> sources = Linq.map(op.inputs, this::mapped);
        if (!Linq.same(sources, op.inputs)) {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append(this.toString())
                    .append(" replacing inputs of ")
                    .increase()
                    .append(operator.toString())
                    .append(":")
                    .joinSupplier(", ", () -> Linq.map(op.inputs, OutputPort::toString))
                    .newline()
                    .append("with:")
                    .joinSupplier(", ", () -> Linq.map(sources, OutputPort::toString))
                    .newline()
                    .decrease();
        }
        DBSPOperator result = operator.asOperator().withInputs(sources, this.force);
        for (int i = 0; i < operator.outputCount(); i++) {
            boolean add = i == operator.outputCount() - 1;
            this.map(operator.getOutput(i), result.getOutput(i), add);
        }
    }

    @Override
    public void postorder(DBSPDeclaration declaration) {
        this.getUnderConstructionCircuit().addDeclaration(declaration);
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateWithWaterlineOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPNoopOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPApplyOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPApplyNOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPDeltaOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPApply2Operator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPDelayOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPIndexedTopKOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPRankOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPRowNumberOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPLagWithWaterlineOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPMapIndexOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPUnaryOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPStreamAggregateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPConstantOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAggregateZeroOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPNowOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPIncrementalConstantOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDelayOutputOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDelayInputOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPIntegralOutputOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPIntegralInputOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAccumulatorOperator operator) {
        this.replaceMultiOutput(operator);
    }

    @Override
    public void postorder(DBSPAccumulateConcatOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAggregateKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPConsolidateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDistinctKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPJoinKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPReorderOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPTopKKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAsofJoinKernelOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPLinearAggregateKernelOperator operator) {
        this.replaceMultiOutput(operator);
    }

    @Override
    public void postorder(DBSPDifferentiateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStreamDistinctOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPFilterOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPFlatMapIndexOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPHopOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPIntegrateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPWeightValidatorOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPUpsertFeedbackOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDelayedIntegralOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPNegateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPSinkOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPViewOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPSourceMultisetOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPViewDeclarationOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPSourceMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPSubtractOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPSumOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStreamAntiJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStarJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStarJoinIndexOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStarJoinFilterMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPLeftJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPLeftJoinFilterMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPLeftJoinIndexOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPJoinIndexOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPConcreteAsofJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAsofJoinOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPJoinFilterMapOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDistinctOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPBinaryDistinctOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAggregateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPChainOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessRetainKeysOperator operator) {
        this.replace(operator);
    }

    @Override
    public void postorder(DBSPDeindexOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPPrimitiveAggregateOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPWindowOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPIntegrateTraceRetainKeysOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPIntegrateTraceRetainNValuesOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPWaterlineOperator operator) { this.replace(operator); }

    @Override
    public void postorder(DBSPControlledKeyFilterOperator operator) { this.replaceMultiOutput(operator); }

    @Override
    public void postorder(DBSPOperatorWithError operator) { this.replaceMultiOutput(operator); }

    @Override
    public void postorder(DBSPInputMapWithWaterlineOperator operator) { this.replaceMultiOutput(operator); }

    public DBSPCircuit getUnderConstructionCircuit() {
        return this.underConstruction.get(0).to(DBSPCircuit.class);
    }

    public ICircuit getUnderConstruction() {
        return Utilities.last(this.underConstruction);
    }

    @Override
    public Token startVisit(IDBSPOuterNode circuit) {
        this.visited.clear();
        this.remap.clear();
        this.circuitRemap.clear();
        return super.startVisit(circuit);
    }

    @Override
    public void drop() {
        super.drop();
        // New collections, because clear() keeps the table of the old ones
        this.visited = new HashSet<>();
        this.remap = new HashMap<>();
        this.circuitRemap = new HashMap<>();
    }

    @Override
    public VisitDecision preorder(DBSPNestedOperator operator) {
        if (this.visited.contains(operator))
            return VisitDecision.STOP;
        this.visited.add(operator);
        DBSPNestedOperator result = new DBSPNestedOperator(operator.getRelNode());
        this.underConstruction.add(result);
        return VisitDecision.CONTINUE;
    }

    /** Check that the input edges to view declarations have the same type as the
     * output types from these operators.  The operator received as argument
     * is the *new* operator, produced by the rewrite. */
    public void typecheckBackEdges(DBSPNestedOperator operator) {
        for (DBSPOperator node: operator.getAllOperators()) {
            // Check that back-edges still type-check
            if (node.is(DBSPViewDeclarationOperator.class)) {
                var decl = node.to(DBSPViewDeclarationOperator.class);
                OutputPort backEdge = operator.internalOutputForDeclaration(decl);
                Utilities.enforce(backEdge != null, () ->
                        "No output of the recursive circuit feeds the declaration of view " +
                        decl.originalViewName().singleQuote());
                DBSPSimpleOperator source = decl.getCorrespondingView(operator);
                if (source == null)
                    source = backEdge.simpleNode();
                Utilities.enforce(node.getOutput(0).outputType().sameType(source.outputType));
            }
        }
    }

    @Override
    public void postorder(DBSPNestedOperator operator) {
        DBSPNestedOperator result = Utilities.removeLast(this.underConstruction).to(DBSPNestedOperator.class);
        result.copyAnnotations(operator);
        if (result.sameCircuit(operator))
            result = operator;
        for (int i = 0; i < operator.outputCount(); i++) {
            OutputPort originalOutput = operator.internalOutputs.get(i);
            @Nullable OutputPort newPort = this.remap.get(originalOutput);
            // Output may have been deleted if it was unused, so newPort can be null
            if (result != operator)
                result.addOutput(operator.outputViews.get(i), newPort);
            this.map(new OutputPort(operator, i), new OutputPort(result, i), false);
        }
        this.typecheckBackEdges(result);
        Utilities.enforce(operator.outputCount() == result.outputCount());
        this.map(operator, result);
    }

    @Override
    public VisitDecision preorder(DBSPCircuit circuit) {
        if (this.visited.contains(circuit))
            return VisitDecision.STOP;
        this.underConstruction.add(new DBSPCircuit(circuit.metadata, this.resultIncremental(circuit)));
        return VisitDecision.CONTINUE;
    }

    @Override
    public void postorder(DBSPCircuit circuit) {
        DBSPCircuit result = Utilities.removeLast(this.underConstruction).to(DBSPCircuit.class);
        if (result.sameCircuit(circuit)) {
            DBSPNode.discardOuterNode(result);
            result = circuit;
        } else {
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("Circuit has changed").newline();
        }
        this.map(circuit, result);
    }

    @Override
    public DBSPCircuit apply(DBSPCircuit circuit) {
        this.startVisit(circuit);
        circuit.accept(this);
        this.endVisit();
        ICircuit result = Utilities.getExists(this.circuitRemap, circuit);
        this.drop();
        return result.to(DBSPCircuit.class);
    }
}
