package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIncrementalConstantOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.RustCircuitPass;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ExpressionsCSE;
import org.dbsp.sqlCompiler.compiler.visitors.inner.IRTransform;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ValueNumbering;
import org.dbsp.sqlCompiler.ir.DBSPFunction;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.util.Logger;

/** Perform common-subexpression elimination on the inner IR */
public class InnerCSE implements IRTransform {
    final DBSPCompiler compiler;
    final ValueNumbering numbering;
    final ExpressionsCSE cse;

    /** Return 'true' for operators where we want to apply CSE */
    public static boolean process(DBSPOperator operator) {
        return !operator.is(DBSPConstantOperator.class)
                && !operator.is(DBSPIncrementalConstantOperator.class);
    }

    public InnerCSE(DBSPCompiler compiler) {
        this.compiler = compiler;
        this.numbering = ValueNumbering.forRewrite(compiler);
        this.cse = new ExpressionsCSE(compiler, this.numbering.canonical);
    }

    @Override
    public IDBSPInnerNode apply(IDBSPInnerNode node) {
        if (node.is(DBSPFunctionItem.class)) {
            DBSPFunctionItem item = node.to(DBSPFunctionItem.class);
            if (item.function.body == null)
                return node;
            DBSPClosureExpression closure = item.function.asClosure();
            DBSPClosureExpression transformed = this.apply(closure).to(DBSPClosureExpression.class);
            DBSPFunction function = new DBSPFunction(
                    item.function.getNode(), item.function.name, item.function.parameters,
                    item.function.returnType, transformed.body, item.function.annotations);
            return new DBSPFunctionItem(function);
        }
        if (!node.isExpression())
            return node;
        // ExpressionsCSE translates each node once, but a subtree shared by two closures
        // needs a separate translation in each closure.
        DBSPExpression tree = node.to(DBSPExpression.class).ensureTree(this.compiler);
        if (this.compiler.options.ioOptions.rustOptimizerPasses) {
            var plan = RustCircuitPass.planCse(this.compiler, tree);
            return plan == null ? node : this.cse.applyPlan(tree, plan);
        }
        this.numbering.apply(tree);
        if (!this.numbering.foundAssignment) {
            return this.cse.apply(tree);
        } else {
            Logger.INSTANCE.belowLevel(ExpressionsCSE.class, 1)
                    .append("Skipping ")
                    .appendSupplier(node::toString);
            return node;
        }
    }

    @Override
    public String toString() {
        return "InnerCSE";
    }

    @Override
    public void setCircuitContext(DBSPCircuit circuit) {
        this.numbering.setCircuitContext(circuit);
        this.cse.setCircuitContext(circuit);
    }

    @Override
    public void setOperatorContext(DBSPOperator operator) {
        this.numbering.setOperatorContext(operator);
        this.cse.setOperatorContext(operator);
    }

    @Override
    public void drop() {
        this.numbering.drop();
        this.cse.drop();
    }
}
