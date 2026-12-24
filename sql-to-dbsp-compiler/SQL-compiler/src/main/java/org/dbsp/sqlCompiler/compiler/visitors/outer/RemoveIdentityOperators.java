package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;

/** Removes Map and MapIndex operators that compute the identity function.
 *
 * <p>Such an operator can separate two integrals, one of them garbage-collected.  The pass replaces
 * the operator with a {@link DBSPNoopOperator}, and {@link RemoveNoops} removes the noops that
 * separate no integrals. */
public class RemoveIdentityOperators extends Passes {
    public RemoveIdentityOperators(DBSPCompiler compiler) {
        super("RemoveIdentityOperators", compiler);
        this.add(new ReplaceIdentities(compiler));
        this.add(new OptimizeWithGraph(compiler, g -> new RemoveNoops(compiler, g)));
    }

    /** Check whether a closure is an "identity" function for a Map or MapIndex operator.
     * There are three possible shapes we check:
     * |x| *x
     * and, when x is a tuple, the copy of each field
     * |x| Tup::new(x.0, x.1, ...)
     * and
     * |(&k, &v)| (*k, *v) */
    public static boolean isIdentityFunction(DBSPClosureExpression expression) {
        if (expression.parameters.length != 1)
            return false;
        // After some fast negative checks we compare equivalence with
        // an identity function of the appropriate type.
        DBSPType paramType = expression.parameters[0].getType();
        if (paramType.is(DBSPTypeRef.class)) {
            if (!paramType.deref().sameType(expression.getResultType()))
                return false;
            DBSPVariablePath var = paramType.var();
            DBSPTypeTupleBase tuple = paramType.deref().as(DBSPTypeTupleBase.class);
            DBSPClosureExpression id;
            if (tuple != null) {
                id = new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.deref()), tuple.mayBeNull).closure(var);
                if (EquivalenceContext.equiv(expression, id))
                    return true;
            }
            id = var.deref().applyCloneIfNeeded().closure(var);
            return EquivalenceContext.equiv(expression, id);
        } else if (paramType.is(DBSPTypeRawTuple.class)) {
            DBSPTypeRawTuple raw = paramType.to(DBSPTypeRawTuple.class);
            if (raw.size() != 2) {
                return false;
            }
            if (!raw.tupFields[0].is(DBSPTypeRef.class) || !raw.tupFields[1].is(DBSPTypeRef.class))
                return false;
            if (!expression.getResultType().is(DBSPTypeRawTuple.class))
                return false;
            DBSPTypeRawTuple result = expression.getResultType().to(DBSPTypeRawTuple.class);
            if (result.size() != 2 ||
                    !raw.tupFields[0].deref().sameType(result.tupFields[0]) ||
                    !raw.tupFields[1].deref().sameType(result.tupFields[1]))
                return false;
            DBSPVariablePath var = paramType.var();
            DBSPClosureExpression id = new DBSPRawTupleExpression(
                    new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.field(0).deref()), false),
                    new DBSPTupleExpression(DBSPTypeTupleBase.flatten(var.field(1).deref()), false)
            ).closure(var);
            return EquivalenceContext.equiv(expression, id);
        } else {
            return false;
        }
    }

    /** True for a Map or MapIndex operator that computes the identity. */
    static boolean isIdentityOperator(DBSPOperator operator) {
        if (!operator.is(DBSPMapOperator.class) && !operator.is(DBSPMapIndexOperator.class))
            return false;
        DBSPSimpleOperator simple = operator.to(DBSPSimpleOperator.class);
        if (simple.function == null || !simple.function.is(DBSPClosureExpression.class))
            return false;
        DBSPUnaryOperator unary = operator.to(DBSPUnaryOperator.class);
        if (!unary.input().outputType().sameType(unary.outputType()))
            return false;
        return isIdentityFunction(simple.getClosureFunction());
    }

    /** Replaces each identity operator with a noop. */
    static class ReplaceIdentities extends CircuitCloneVisitor {
        ReplaceIdentities(DBSPCompiler compiler) {
            super(compiler, false);
        }

        /** Replaces {@code operator} with a noop if it computes the identity.
         * @return True if the operator was replaced. */
        boolean replaceIdentity(DBSPUnaryOperator operator) {
            if (!isIdentityOperator(operator))
                return false;
            this.map(operator, new DBSPNoopOperator(operator.getRelNode(), this.mapped(operator.input())));
            return true;
        }

        @Override
        public void postorder(DBSPMapOperator operator) {
            if (!this.replaceIdentity(operator))
                super.postorder(operator);
        }

        @Override
        public void postorder(DBSPMapIndexOperator operator) {
            if (!this.replaceIdentity(operator))
                super.postorder(operator);
        }
    }
}
