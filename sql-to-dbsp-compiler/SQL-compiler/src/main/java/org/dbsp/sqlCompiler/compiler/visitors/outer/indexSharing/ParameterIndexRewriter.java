package org.dbsp.sqlCompiler.compiler.visitors.outer.indexSharing;

import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ExpressionTranslator;
import org.dbsp.sqlCompiler.compiler.visitors.inner.SimplifyConditionals;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.util.Utilities;

/** Rewrites a closure whose parameters read the values of {@link DBSPMapIndexOperator}s so that
 * they read the wider values of the shared MapIndexes that replace them. */
class ParameterIndexRewriter extends ExpressionTranslator {
    /** Key is a parameter to replace; value is a fresh variable of the shared value type
     * together with a map from a field index in the original value to the index of the same
     * field in the shared value. */
    final ReplaceSharedIndexes.ParameterIndexMapSet rewriteMap;

    public ParameterIndexRewriter(DBSPCompiler compiler, ReplaceSharedIndexes.ParameterIndexMapSet rewriteMap) {
        super(compiler);
        this.rewriteMap = rewriteMap;
    }

    @Override
    public IDBSPInnerNode apply(IDBSPInnerNode node) {
        IDBSPInnerNode result = super.apply(node);
        if (node.is(DBSPClosureExpression.class)) {
            // The closure computes its result from the same value, rebuilt from the wider value
            DBSPType before = node.to(DBSPClosureExpression.class).getResultType();
            DBSPType after = result.to(DBSPClosureExpression.class).getResultType();
            Utilities.enforce(after.sameType(before),
                    () -> "Reading the shared index changed the result of " + node +
                            "\nfrom " + before + " to " + after);
        }
        return result;
    }

    /** The value of type {@code type} built from the fields of the shared value that {@code map} lists */
    private DBSPExpression narrowValue(DBSPTypeTupleBase type, ReplaceSharedIndexes.ParameterIndexMap map) {
        DBSPExpression[] fields = new DBSPExpression[type.size()];
        for (int i = 0; i < fields.length; i++) {
            final int field = i;
            Integer wideField = map.indexRemap().get(field);
            Utilities.enforce(wideField != null, () -> "The shared value does not hold field " + field);
            // A field of a nullable value is nullable
            DBSPExpression read = map.var().deepCopy().deref().field(wideField).applyCloneIfNeeded();
            boolean nullable = type.getFieldType(field).mayBeNull;
            if (!nullable && read.getType().mayBeNull)
                // The value is read only when it is not NULL
                read = read.neverFailsUnwrap(read.getNode());
            else if (nullable && !read.getType().mayBeNull)
                read = read.some();
            fields[field] = read;
        }
        DBSPExpression value = type.withMayBeNull(false).to(DBSPTypeTupleBase.class).makeTuple(fields);
        if (!type.mayBeNull)
            return value;
        DBSPExpression wide = map.var().deepCopy().deref();
        if (!wide.getType().mayBeNull)
            return value.some();
        // if (*w).is_none() { None } else { Some(Tup::new(..)) }
        return new DBSPIfExpression(wide.getNode(), wide.is_null(), type.none(), value.some());
    }

    @Override
    public void postorder(DBSPClosureExpression closure) {
        if (this.maybeGet(closure) != null) {
            // Already translated
            return;
        }
        DBSPClosureExpression translated = new DBSPClosureExpression(
                closure.getNode(), this.getE(closure.body), closure.parameters);
        DBSPParameter[] parameters = new DBSPParameter[closure.parameters.length];
        DBSPExpression[] arguments = new DBSPExpression[closure.parameters.length];
        boolean rewritten = false;
        for (int i = 0; i < parameters.length; i++) {
            DBSPParameter parameter = closure.parameters[i];
            var map = this.rewriteMap.get(parameter);
            if (map == null) {
                parameters[i] = parameter;
                arguments[i] = parameter.asVariable();
                continue;
            }
            rewritten = true;
            parameters[i] = map.var().asParameter();
            DBSPType type = parameter.getType();
            DBSPExpression value = this.narrowValue(type.derefIfNeeded().to(DBSPTypeTupleBase.class), map);
            arguments[i] = type.is(DBSPTypeRef.class) ? value.borrow() : value;
        }
        if (!rewritten) {
            this.map(closure, translated);
            return;
        }
        // The simplifications turn the reads of the rebuilt value into reads of the shared value,
        // e.g., (*v).0 into (*w).2, and (*v).is_none() into (*w).is_none()
        DBSPExpression call = translated.call(arguments).reduce(this.compiler).closure(parameters);
        DBSPExpression simplified = new SimplifyConditionals(this.compiler).apply(call).to(DBSPExpression.class);
        this.map(closure, simplified.reduce(this.compiler));
    }
}
