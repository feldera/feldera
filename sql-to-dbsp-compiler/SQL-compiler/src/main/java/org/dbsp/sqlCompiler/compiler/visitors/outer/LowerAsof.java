package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPBinaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConcreteAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainNValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.IGCOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.TypeCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCustomOrdExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCustomOrdField;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPNoComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapCustomOrdExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPComparatorType;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeWithCustomOrd;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;
import org.dbsp.util.graph.Port;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Lower {@link org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator} into
 * {@link org.dbsp.sqlCompiler.circuit.operator.DBSPConcreteAsofJoinOperator}.
 * Also moves their corresponding {@link DBSPIntegrateTraceRetainValuesOperator}
 * and {@link DBSPIntegrateTraceRetainNValuesOperator}, if they exist. */
public class LowerAsof implements CircuitTransform {
    final DBSPCompiler compiler;

    LowerAsof(DBSPCompiler compiler) {
        this.compiler = compiler;
    }

    @Override
    public DBSPCircuit apply(DBSPCircuit circuit) {
        // Maps an integrate trace node in the original graph to the asof join operators that it should
        // be moved to: CSE lets two joins share an input and its integrate trace node
        Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> leftGces = new HashMap<>();
        Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> rightGces = new HashMap<>();
        // Maps an integrate trace operator in the new graph to the original one.
        // The dependency edges below are added in the iteration order of this map, and that
        // order breaks ties when the circuit is sorted, so it must be the insertion order.
        Map<IGCOperator, IGCOperator> original = new LinkedHashMap<>();

        Graph graph = new Graph(this.compiler);
        graph.apply(circuit);

        // First scan the circuit, populate the maps, and replace asof operators
        var lower = new LowerAsofInner(compiler, graph.graphs, leftGces, rightGces, original);
        circuit = lower.apply(circuit);
        if (leftGces.isEmpty() && rightGces.isEmpty()) {
            return circuit;
        }

        graph = new Graph(this.compiler);
        graph.apply(circuit);
        // Add dependency edges to the circuit to enforce the processing of integrate trace operators
        // after the corresponding joins
        var cg = graph.graphs.getGraph(circuit);
        for (var entry: original.entrySet()) {
            var newIntegrate = entry.getKey();
            var originalIntegrate = entry.getValue();
            for (var newJoin : leftGces.getOrDefault(originalIntegrate, List.of()))
                cg.addEdge(newJoin, newIntegrate.asOperator(), 0);
            for (var newJoin : rightGces.getOrDefault(originalIntegrate, List.of()))
                cg.addEdge(newJoin, newIntegrate.asOperator(), 0);
        }
        circuit.resort(cg);

        // Scan the circuit a second time and fix the integrate nodes.
        var moveGc = new MoveGC(compiler, leftGces, rightGces, original);
        circuit = moveGc.apply(circuit);
        return circuit;
    }

    @Override
    public String getName() {
        return "LowerAsof";
    }

    @Override
    public String toString() {
        return this.getName();
    }

    /** Move the integrate trace operators to the new joins */
    static class MoveGC extends CircuitCloneVisitor {
        final Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> leftGces;
        final Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> rightGces;
        final Map<IGCOperator, IGCOperator> original;

        public MoveGC(
                DBSPCompiler compiler,
                Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> leftGces,
                Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> rightGces,
                Map<IGCOperator, IGCOperator> original) {
            super(compiler, false);
            this.leftGces = leftGces;
            this.rightGces = rightGces;
            this.original = original;
        }

        /** Replace {@code operator} with one copy for each of {@code inputs}, which are inputs of new
         * joins.  This visitor replaces only such operators, which have no successors, so the
         * rest of the circuit does not change, including the joins. */
        void replicate(DBSPBinaryOperator operator, List<OutputPort> inputs) {
            DBSPClosureExpression originalRetain = operator.getClosureFunction();
            Utilities.enforce(originalRetain.parameters.length == 2);
            for (OutputPort input : inputs) {
                // The original function has the signature (value, bound), the new one has the
                // signature (WithCustomOrd(value), bound).
                // If the original function of operator was |x, y| f(x, y),
                // the new one is |z, y| f(unwrapCustomOrd(z), y)
                DBSPVariablePath z = input.getOutputIndexedZSetType().elementType.ref().var();
                DBSPVariablePath y = originalRetain.parameters[1].getType().var();
                DBSPExpression arg = new DBSPUnwrapCustomOrdExpression(z.deref()).borrow();
                DBSPClosureExpression newRetain = originalRetain.call(arg, y).reduce(this.compiler).closure(z, y);
                this.addOperator(operator.with(
                        newRetain, input.outputType(), Linq.list(input, operator.right()), true));
            }
        }

        @Override
        public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) {
            IGCOperator original = this.original.get(operator);
            if (original == null || !this.leftGces.containsKey(original)) {
                super.postorder(operator);
                return;
            }
            this.replicate(operator, Linq.map(this.leftGces.get(original), DBSPConcreteAsofJoinOperator::left));
        }

        @Override
        public void postorder(DBSPIntegrateTraceRetainNValuesOperator operator) {
            IGCOperator original = this.original.get(operator);
            if (original == null || !this.rightGces.containsKey(original)) {
                super.postorder(operator);
                return;
            }
            this.replicate(operator, Linq.map(this.rightGces.get(original), DBSPConcreteAsofJoinOperator::right));
        }
    }

    static class LowerAsofInner extends CircuitCloneWithGraphsVisitor {
        final Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> leftGces;
        final Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> rightGces;
        final Map<IGCOperator, IGCOperator> original;

        public LowerAsofInner(
                DBSPCompiler compiler, CircuitGraphs graphs,
                Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> leftGces,
                Map<IGCOperator, List<DBSPConcreteAsofJoinOperator>> rightGces,
                Map<IGCOperator, IGCOperator> original) {
            super(compiler, graphs);
            this.leftGces = leftGces;
            this.rightGces = rightGces;
            this.original = original;
        }

        @Override
        public void postorder(DBSPAsofJoinOperator join) {
            // Convert AsofJoinOperator to ConcreteAsofJoinOperator
            // The new operator has two MapIndex operators in front of its
            // inputs, producing DBSPCustomOrdExpressions.
            // Internally the new operator also has a function which converts
            // back to normal types.
            CalciteRelNode node = join.getRelNode();
            DBSPTypeTuple leftElementType = join.getLeftInputValueType()
                    .to(DBSPTypeTuple.class);
            DBSPTypeTuple rightElementType = join.getRightInputValueType()
                    .to(DBSPTypeTuple.class);
            DBSPType keyType = join.getKeyType();

            DBSPVariablePath l = join.left().getOutputIndexedZSetType().getKVRefType().var();
            DBSPVariablePath r = join.right().getOutputIndexedZSetType().getKVRefType().var();

            DBSPTupleExpression tuple = DBSPTupleExpression.flatten(l.field(1).deref());
            DBSPComparatorExpression leftComparator =
                    new DBSPNoComparatorExpression(node, leftElementType)
                            .field(join.leftTimestampIndex, true);
            DBSPComparatorType leftComparatorType = leftComparator.getComparatorType();
            DBSPExpression wrapper = new DBSPCustomOrdExpression(node, tuple, leftComparator);
            DBSPClosureExpression toLeftKey =
                    new DBSPRawTupleExpression(DBSPTupleExpression.flatten(l.field(0).deref()), wrapper)
                            .closure(l);
            DBSPMapIndexOperator leftIndex = new DBSPMapIndexOperator(
                    node, toLeftKey,
                    TypeCompiler.makeIndexedZSet(keyType, wrapper.getType()), this.mapped(join.left()));
            this.addOperator(leftIndex);

            DBSPComparatorExpression rightComparator =
                    new DBSPNoComparatorExpression(node, rightElementType)
                            .field(join.rightTimestampIndex, true);
            DBSPType rightComparatorType = rightComparator.getComparatorType();
            wrapper = new DBSPCustomOrdExpression(node,
                    DBSPTupleExpression.flatten(r.field(1).deref()), rightComparator);
            DBSPClosureExpression toRightKey =
                    new DBSPRawTupleExpression(r.field(0).deref(), wrapper)
                            .closure(r);
            DBSPMapIndexOperator rightIndex = new DBSPMapIndexOperator(
                    node, toRightKey,
                    TypeCompiler.makeIndexedZSet(keyType, wrapper.getType()), this.mapped(join.right()));
            this.addOperator(rightIndex);

            DBSPType wrappedLeftType = new DBSPTypeWithCustomOrd(node, leftElementType, leftComparatorType);
            DBSPType wrappedRightType = new DBSPTypeWithCustomOrd(node, rightElementType, rightComparatorType);

            DBSPVariablePath leftVar = wrappedLeftType.ref().var();
            DBSPVariablePath rightVar = wrappedRightType.ref().var();

            DBSPExpression leftTS = new DBSPUnwrapCustomOrdExpression(leftVar.deref())
                    .field(join.leftTimestampIndex);
            DBSPExpression rightTS = new DBSPUnwrapCustomOrdExpression(rightVar.deref())
                    .field(join.rightTimestampIndex);

            DBSPType leftTSType = leftTS.getType();
            DBSPType rightTSType = rightTS.getType();
            // Rust expects both timestamps to have the same type
            boolean nullable = leftTSType.mayBeNull || rightTSType.mayBeNull;
            DBSPType commonTSType = leftTSType.withMayBeNull(nullable);
            Utilities.enforce(commonTSType.sameType(rightTSType.withMayBeNull(nullable)));

            DBSPClosureExpression leftTimestamp = leftTS.cast(
                    leftTS.getNode(), commonTSType, DBSPCastExpression.CastType.SqlUnsafe)
                    .applyCloneIfNeeded()
                    .closure(leftVar);
            DBSPClosureExpression rightTimestamp = rightTS.cast(
                    rightTS.getNode(), commonTSType, DBSPCastExpression.CastType.SqlUnsafe)
                    .applyCloneIfNeeded()
                    .closure(rightVar);

            DBSPVariablePath k = keyType.ref().var();
            DBSPVariablePath l0 = wrappedLeftType.ref().var();
            // Signature of the function is (k: &K, l: &L, r: Option<&R>)
            DBSPVariablePath r0 = wrappedRightType.ref().withMayBeNull(true).var();
            List<DBSPExpression> lFields = new ArrayList<>();
            for (int i = 0; i < leftElementType.size(); i++)
                lFields.add(new DBSPUnwrapCustomOrdExpression(l0.deref()).field(i));
            List<DBSPExpression> rFields = new ArrayList<>();
            for (int i = 0; i < rightElementType.size(); i++)
                rFields.add(new DBSPCustomOrdField(r0, i));
            DBSPTupleExpression lTuple = new DBSPTupleExpression(lFields, false);
            DBSPTupleExpression rTuple = new DBSPTupleExpression(rFields, false);
            DBSPExpression call = join.getClosureFunction().call(k, lTuple.borrow(), rTuple.borrow())
                    .reduce(this.compiler);
            DBSPExpression function = call.closure(k, l0, r0);

            DBSPConcreteAsofJoinOperator result = new DBSPConcreteAsofJoinOperator(node, join.getOutputZSetType(),
                    function, leftTimestamp, rightTimestamp, join.comparator,
                    join.isLeft,
                    leftIndex.outputPort(), rightIndex.outputPort())
                    .copyAnnotations(join)
                    .to(DBSPConcreteAsofJoinOperator.class);
            this.map(join, result);

            // If there is an IntegrateTraceRetainValues operator on the left input, it needs to be moved.
            // The graph has edges per operator, so a successor can read another output of the input.
            CircuitGraph graph = this.getGraph();
            for (Port<DBSPOperator> port : graph.getSuccessors(join.left().operator)) {
                IGCOperator op = port.node().as(DBSPIntegrateTraceRetainValuesOperator.class);
                if (op != null && op.garbageCollects(join.left()))
                    this.leftGces.computeIfAbsent(op, o -> new ArrayList<>()).add(result);
            }

            // Similar procedure for the right input
            for (Port<DBSPOperator> port : graph.getSuccessors(join.right().operator)) {
                IGCOperator op = port.node().as(DBSPIntegrateTraceRetainNValuesOperator.class);
                if (op != null && op.garbageCollects(join.right()))
                    this.rightGces.computeIfAbsent(op, o -> new ArrayList<>()).add(result);
            }
        }

        @Override
        public void postorder(DBSPIntegrateTraceRetainValuesOperator operator) {
            super.postorder(operator);
            DBSPIntegrateTraceRetainValuesOperator repl = this.mapped(operator.getOutput(0))
                    .operator.to(DBSPIntegrateTraceRetainValuesOperator.class);
            Utilities.putNew(this.original, operator, repl);
        }

        @Override
        public void postorder(DBSPIntegrateTraceRetainNValuesOperator operator) {
            super.postorder(operator);
            DBSPIntegrateTraceRetainNValuesOperator repl = this.mapped(operator.getOutput(0))
                    .operator.to(DBSPIntegrateTraceRetainNValuesOperator.class);
            Utilities.putNew(this.original, operator, repl);
        }
    }
}
