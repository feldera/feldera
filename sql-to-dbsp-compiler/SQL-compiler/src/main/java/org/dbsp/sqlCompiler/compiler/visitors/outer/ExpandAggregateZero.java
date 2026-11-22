package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.annotation.RegionAnnotation;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateZeroOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeltaOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Replaces the {@link DBSPAggregateZeroOperator} with a graph;
 * see the diagram in the definition of this operator. */
public class ExpandAggregateZero extends Passes {
    /** Tag of the region of the operators that implement the zero of a global aggregate */
    static final String REGION = "agg_zero";

    // Maps the aggregate zero operators in recursive components to constant values that have be inserted
    // in the outer component.
    final Map<DBSPAggregateZeroOperator, DBSPExpression> zeros = new HashMap<>();

    public ExpandAggregateZero(DBSPCompiler compiler) {
        super("ExpandAggregateZero", compiler);
        this.add(new CollectZeros(compiler, zeros));
        this.add(new ExpandAggregateZeros(compiler, zeros));
    }

    /** The Java visitor hoists nested constants in HashMap iteration order.
     * Export that ordering while the original operator identities are available. */
    public static List<Long> nestedHoistOrder(DBSPCompiler compiler, DBSPCircuit circuit) {
        var nested = new HashMap<DBSPAggregateZeroOperator, Boolean>();
        new CircuitVisitor(compiler) {
            @Override
            public void postorder(DBSPAggregateZeroOperator operator) {
                if (this.getParent().is(DBSPNestedOperator.class))
                    nested.put(operator, true);
            }
        }.apply(circuit);
        return nested.keySet().stream().map(op -> op.id).toList();
    }

    static class CollectZeros extends CircuitVisitor {
        final Map<DBSPAggregateZeroOperator, DBSPExpression> zeros;

        CollectZeros(DBSPCompiler compiler, Map<DBSPAggregateZeroOperator, DBSPExpression> zeros) {
            super(compiler);
            this.zeros = zeros;
        }

        @Override
        public void postorder(DBSPAggregateZeroOperator operator) {
            DBSPExpression emptySetResult = operator.getFunction();
            DBSPZSetExpression constant = new DBSPZSetExpression(emptySetResult);
            if (this.getParent().is(DBSPNestedOperator.class)) {
                Utilities.putNew(this.zeros, operator, constant);
            }
        }
    }

    public static class ExpandAggregateZeros extends CircuitCloneVisitor {
        int crdId = 0;

        final Map<DBSPAggregateZeroOperator, DBSPExpression> zeros;
        final Map<DBSPAggregateZeroOperator, DBSPConstantOperator> zeroOperators;

        public List<Long> hoistOrder() {
            return this.zeros.keySet().stream().map(op -> op.id).toList();
        }

        public ExpandAggregateZeros(
                DBSPCompiler compiler,
                Map<DBSPAggregateZeroOperator, DBSPExpression> zeros) {
            super(compiler, false);
            this.zeros = zeros;
            this.zeroOperators = new HashMap<>();
        }

        @Override
        public Token startVisit(IDBSPOuterNode circuit) {
            this.crdId = 0;
            return super.startVisit(circuit);
        }

        @Override
        public VisitDecision preorder(DBSPCircuit circuit) {
            // Insert first all the new constants
            VisitDecision result = super.preorder(circuit);
            for (var entry: this.zeros.entrySet()) {
                DBSPAggregateZeroOperator agg = entry.getKey();
                CalciteRelNode node = agg.getRelNode();
                DBSPConstantOperator op = new DBSPConstantOperator(
                        node.intermediate(), entry.getValue());
                this.addOperator(op);
                Utilities.putNew(this.zeroOperators, agg, op);
            }
            return result;
        }

        @Override
        public void postorder(DBSPAggregateZeroOperator operator) {
            int id = this.crdId++;
            RegionAnnotation region = new RegionAnnotation(REGION, id);

            CalciteRelNode node = operator.getRelNode();
            DBSPExpression emptySetResult = operator.getFunction();
            OutputPort input = this.mapped(operator.input());
            DBSPVariablePath _t = emptySetResult.getType().ref().var();
            DBSPClosureExpression toZero = emptySetResult.closure(_t);
            DBSPSimpleOperator map1 = new DBSPMapOperator(node.intermediate(), toZero, input)
                    .addAnnotation(region, DBSPSimpleOperator.class);
            this.addOperator(map1);
            DBSPSimpleOperator neg = new DBSPNegateOperator(node.intermediate(), map1.outputPort())
                    .addAnnotation(region, DBSPSimpleOperator.class);
            this.addOperator(neg);
            DBSPSimpleOperator constant;
            if (this.zeroOperators.containsKey(operator)) {
                constant = Utilities.getExists(this.zeroOperators, operator);
                DBSPSimpleOperator delta = new DBSPDeltaOperator(node.intermediate(), constant.outputPort())
                        .addAnnotation(region, DBSPSimpleOperator.class);
                this.addOperator(delta);
                constant = new DBSPIntegrateOperator(node.intermediate(), delta.outputPort())
                        .addAnnotation(region, DBSPSimpleOperator.class);
            } else {
                constant = new DBSPConstantOperator(
                        node.intermediate(), new DBSPZSetExpression(emptySetResult))
                        .addAnnotation(region, DBSPSimpleOperator.class);
            }
            this.addOperator(constant);
            DBSPSimpleOperator sum = new DBSPAtomicSumOperator(node, Linq.list(constant.outputPort(), neg.outputPort(), input))
                    .addAnnotation(region, DBSPSimpleOperator.class);
            this.map(operator, sum);
        }
    }
}
