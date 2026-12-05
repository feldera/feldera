package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerRewriteVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.Passes;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullExpressions.Value;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.type.IsNumericType;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/** Replaces IS NULL(e) by false, COALESCE(e, f) by e, and INDICATOR(e) by 1 in the closures of
 * operators when e never holds NULL.
 *
 * <p>Example: a join on a key that a WHERE clause already tests.
 * <pre>
 * CREATE TABLE a(k INT, x INT);
 * CREATE TABLE b(k INT, y INT);
 * CREATE VIEW v AS SELECT a.k, x, y FROM (SELECT * FROM a WHERE k IS NOT NULL) AS a JOIN b ON a.k = b.k;
 * </pre>
 * The plan of the join drops the rows of each input whose key is NULL.  Column {@code k} of the
 * left input never holds NULL, so the test of its key is false.  Simplify and RemoveConstantFilters
 * then remove the filter of the left input. */
public class OptimizeNonNulls extends Passes {
    /** Rewrites the closures that {@link NonNullColumns} interpreted. */
    static class Rewrite extends InnerRewriteVisitor {
        final NonNullColumns nonNull;
        /** The abstract values of the expressions of the closure that the visitor rewrites */
        @Nullable
        NonNullExpressions values = null;

        Rewrite(DBSPCompiler compiler, NonNullColumns nonNull) {
            super(compiler, false);
            this.nonNull = nonNull;
        }

        @Override
        public IDBSPInnerNode apply(IDBSPInnerNode node) {
            if (!(node instanceof DBSPClosureExpression closure))
                return node;
            List<Value> parameters = this.nonNull.parameterValues(closure);
            if (parameters == null)
                return node;
            DBSPClosureExpression tree = closure.ensureTree(this.compiler).to(DBSPClosureExpression.class);
            this.values = NonNullColumns.interpreter(this.compiler, tree, parameters);
            this.values.analyze(tree);
            IDBSPInnerNode result = super.apply(tree);
            this.values = null;
            return result == tree ? closure : result;
        }

        /** True if {@code expression}, a node of the closure that the visitor rewrites, never holds NULL. */
        private boolean isNeverNull(DBSPExpression expression) {
            return Objects.requireNonNull(this.values).get(expression).nonNull();
        }

        @Override
        public VisitDecision preorder(DBSPIsNullExpression expression) {
            if (this.isNeverNull(expression.expression)) {
                this.map(expression, new DBSPBoolLiteral(false));
                return VisitDecision.STOP;
            }
            return super.preorder(expression);
        }

        @Override
        public VisitDecision preorder(DBSPBinaryExpression expression) {
            if (expression.opcode != DBSPOpcode.COALESCE || !this.isNeverNull(expression.left))
                return super.preorder(expression);
            // Only the left operand remains: it is never NULL, so COALESCE never evaluates the right operand
            this.push(expression);
            DBSPExpression left = this.transform(expression.left);
            this.pop(expression);
            this.map(expression, left.cast(
                    expression.getNode(), expression.getType(), DBSPCastExpression.CastType.SqlUnsafe));
            return VisitDecision.STOP;
        }

        @Override
        public VisitDecision preorder(DBSPUnaryExpression expression) {
            if (expression.opcode != DBSPOpcode.INDICATOR || !this.isNeverNull(expression.source))
                return super.preorder(expression);
            this.map(expression, expression.getType().to(IsNumericType.class).getOne());
            return VisitDecision.STOP;
        }
    }

    public OptimizeNonNulls(DBSPCompiler compiler) {
        super("OptimizeNonNulls", compiler);
        NonNullColumns nonNull = new NonNullColumns(compiler);
        this.add(nonNull);
        this.add(new Rewrite(compiler, nonNull).circuitRewriter(false));
    }
}
