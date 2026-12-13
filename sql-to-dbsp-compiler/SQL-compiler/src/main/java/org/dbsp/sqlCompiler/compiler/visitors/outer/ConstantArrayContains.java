package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ExpressionTranslator;
import org.dbsp.sqlCompiler.ir.DBSPFunction;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Replaces {@code ARRAY_CONTAINS(C, x)} with a binary search in the sorted {@code C}, when the
 * search is faster than a scan of {@code C}.  {@code C} is a constant array, or a call
 * {@code f()} of a function without parameters which returns a constant array.
 * <pre>{@code
 * array_contains_(C, x)  =>  array_contains_sorted_(sort_array(C, true), x)
 * array_containsN(C, x)  =>  array_contains_sortedN(sort_arrayN(C, true), x)
 * }</pre>
 * {@code sort_array(C, true)} is a constant, so the runtime sorts {@code C} once, in the order
 * that its binary search uses. */
public class ConstantArrayContains extends CircuitRewriter {
    static class Searches extends ExpressionTranslator {
        // Measured: a binary search is faster than a scan starting from about 8 BIGINT or
        // VARCHAR elements
        static final int MIN_ELEMENTS = 16;
        /** The runtime function that searches a sorted array, without its nullability suffix */
        static final String ARRAY_CONTAINS_SORTED = "array_contains_sorted";

        /** Key: function name; value: the function, for the functions with a body */
        final Map<String, DBSPFunction> functions = new HashMap<>();

        Searches(DBSPCompiler compiler) {
            super(compiler);
        }

        @Override
        public void setCircuitContext(DBSPCircuit circuit) {
            this.functions.clear();
            for (var entry : circuit.declarationMap.entrySet()) {
                DBSPFunctionItem item = entry.getValue().item.as(DBSPFunctionItem.class);
                if (item != null && item.function.body != null)
                    this.functions.put(entry.getKey(), item.function);
            }
            super.setCircuitContext(circuit);
        }

        /** True if {@code array} is a constant array, and a search of {@code array} is faster
         * than a scan */
        private boolean isLargeConstant(DBSPArrayExpression array) {
            return array.data != null && array.size() >= MIN_ELEMENTS && array.isCompileTimeConstant();
        }

        /** True if {@code array} is a large constant array, or a call of a function without
         * parameters which returns one */
        private boolean isSearchable(DBSPExpression array) {
            DBSPArrayExpression constructor = array.as(DBSPArrayExpression.class);
            if (constructor != null)
                return this.isLargeConstant(constructor);
            DBSPApplyExpression call = array.as(DBSPApplyExpression.class);
            if (call == null || call.arguments.length != 0)
                return false;
            String name = call.getFunctionName();
            DBSPFunction function = name != null ? this.functions.get(name) : null;
            if (function == null || !function.parameters.isEmpty())
                return false;
            DBSPArrayExpression body = Objects.requireNonNull(function.body).as(DBSPArrayExpression.class);
            return body != null && this.isLargeConstant(body);
        }

        /** The binary search that computes {@code call}, a call of {@code array_contains}.
         *
         * @param array  The translated array argument of {@code call}.
         * @param needle The translated element argument of {@code call}. */
        private DBSPExpression search(DBSPApplyExpression call, DBSPExpression array, DBSPExpression needle) {
            CalciteObject node = call.getNode();
            DBSPType arrayType = array.getType();
            String sortArray = ExpressionCompiler.getSortArrayCallName(SqlLibraryOperators.SORT_ARRAY, arrayType);
            DBSPExpression sorted = new DBSPApplyExpression(
                    node, sortArray, arrayType, array, new DBSPBoolLiteral(true));
            String contains = ARRAY_CONTAINS_SORTED + arrayType.nullableUnderlineSuffix();
            return new DBSPApplyExpression(node, contains, call.getType(), sorted, needle);
        }

        @Override
        public void postorder(DBSPApplyExpression expression) {
            if (this.done(expression))
                return;
            if (expression.arguments.length == 2) {
                String arrayContains = ExpressionCompiler.getArrayOrMapCallName(
                        SqlLibraryOperators.ARRAY_CONTAINS, expression.arguments[0].getType());
                DBSPExpression[] arguments = this.get(expression.arguments);
                if (arrayContains.equals(expression.getFunctionName()) && this.isSearchable(arguments[0])) {
                    this.map(expression, this.search(expression, arguments[0], arguments[1]));
                    return;
                }
            }
            super.postorder(expression);
        }
    }

    public ConstantArrayContains(DBSPCompiler compiler) {
        super(compiler, new Searches(compiler), true);
    }
}
