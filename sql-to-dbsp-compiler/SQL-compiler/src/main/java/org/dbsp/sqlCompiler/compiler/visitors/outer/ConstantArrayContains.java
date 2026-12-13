package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.DBSPDeclaration;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ExpressionTranslator;
import org.dbsp.sqlCompiler.ir.DBSPFunction;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPVoidLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPFunctionItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBinary;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVoid;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeMap;
import org.dbsp.util.FreshName;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Replaces {@code ARRAY_CONTAINS(C, x)} with a lookup in a map, when the lookup is faster than a
 * scan of {@code C}.  {@code C} is an array of literals, or a call {@code f()} of a function
 * without parameters which returns an array of literals.
 * <pre>{@code
 * // K: Map<T, ()> of the distinct non-null elements of C.
 * //    For f(), K is f_keys(), a new synthesized function that returns the map.
 * // C_HAS_NULL: true if C has a NULL element
 *
 * array_contains_(C, x)    // x: T
 *   => map_contains_key__(K, x)
 * array_contains_(C, x)    // x: Option<T>
 *   => let t = x; if t.is_none() { C_HAS_NULL } else { map_contains_key__(K, t.unwrap()) }
 * array_containsN(C, x)    // C: Option<Array<_>>
 *   => Some(L)             // L: the replacement of array_contains_(C, x)
 * }</pre> */
public class ConstantArrayContains extends CircuitRewriter {
    final Lookups lookups;

    /** The non-null elements of a constant array as a {@code Map<T, ()>}, and whether the array
     * has a NULL element */
    record ElementSet(DBSPMapExpression map, boolean hasNull) {}

    /** A function that returns the {@link ElementSet#map} of a constant array, and whether the
     * array has a NULL element */
    record ElementSetFunction(DBSPFunction function, boolean hasNull) {}

    static class Lookups extends ExpressionTranslator {
        // Measured: a lookup in a BTreeMap is faster than a scan of a Vec starting from about
        // 200 BIGINT elements, and from about 12 VARCHAR elements
        static final int MIN_FIXED_SIZE_ELEMENTS = 256;
        static final int MIN_VARIABLE_SIZE_ELEMENTS = 16;

        /** Function index by name */
        final Map<String, DBSPFunction> functions = new HashMap<>();
        /** Generates names that no declaration uses */
        FreshName names = new FreshName(new HashSet<>());
        /** Maps the name of each function called in an array_contains to the function that returns
         * the element set of its body; null when the array_contains calls of the function stay
         * unchanged */
        final Map<String, ElementSetFunction> setFunctions = new HashMap<>();
        /** Functions that return the element sets of constant arrays */
        final List<DBSPFunction> newFunctions = new ArrayList<>();

        Lookups(DBSPCompiler compiler) {
            super(compiler);
        }

        @Override
        public void setCircuitContext(DBSPCircuit circuit) {
            this.functions.clear();
            this.setFunctions.clear();
            this.newFunctions.clear();
            this.names = new FreshName(new HashSet<>(circuit.declarationMap.keySet()));
            for (var entry : circuit.declarationMap.entrySet()) {
                DBSPFunctionItem item = entry.getValue().item.as(DBSPFunctionItem.class);
                if (item != null && item.function.body != null)
                    this.functions.put(entry.getKey(), item.function);
            }
            super.setCircuitContext(circuit);
        }

        /** True if a lookup of an element of {@code array} is faster than a scan of {@code array} */
        private boolean lookupIsFaster(DBSPArrayExpression array) {
            DBSPType elementType = array.getElementType();
            boolean variableSize = elementType.is(DBSPTypeString.class) || elementType.is(DBSPTypeBinary.class);
            int minimum = variableSize ? MIN_VARIABLE_SIZE_ELEMENTS : MIN_FIXED_SIZE_ELEMENTS;
            return array.size() >= minimum;
        }

        /** The element set of {@code array}; null if {@code array} is not constant, or a scan of
         * {@code array} is faster than a lookup */
        @Nullable
        private ElementSet elementSet(DBSPArrayExpression array) {
            if (array.data == null || !this.lookupIsFaster(array))
                return null;
            // Elements in the order of the array, without duplicates
            Set<DBSPExpression> elements = new LinkedHashSet<>();
            boolean hasNull = false;
            for (DBSPExpression element : array.data) {
                DBSPLiteral literal = element.as(DBSPLiteral.class);
                if (literal == null)
                    return null;
                if (literal.isNull())
                    hasNull = true;
                else
                    elements.add(literal.getWithNullable(false));
            }
            List<DBSPExpression> values = new ArrayList<>();
            for (int i = 0; i < elements.size(); i++)
                values.add(new DBSPVoidLiteral());
            DBSPTypeMap mapType = new DBSPTypeMap(
                    array.getElementType().withMayBeNull(false), DBSPTypeVoid.INSTANCE, false);
            return new ElementSet(new DBSPMapExpression(mapType, new ArrayList<>(elements), values), hasNull);
        }

        /** The function that returns the element set of the body of function {@code name}; null if
         * {@code name} has parameters, or its body is not a constant array that {@link #elementSet}
         * accepts */
        @Nullable
        private ElementSetFunction elementSetFunction(String name) {
            if (this.setFunctions.containsKey(name))
                return this.setFunctions.get(name);
            ElementSetFunction result = null;
            DBSPFunction function = this.functions.get(name);
            if (function != null && function.parameters.isEmpty()) {
                DBSPArrayExpression array = Objects.requireNonNull(function.body).as(DBSPArrayExpression.class);
                ElementSet set = array != null ? this.elementSet(array) : null;
                if (set != null) {
                    DBSPFunction setFunction = new DBSPFunction(function.getNode(),
                            this.names.freshName(name + "_keys", true), new ArrayList<>(),
                            set.map().getType(), set.map(), new ArrayList<>());
                    this.newFunctions.add(setFunction);
                    result = new ElementSetFunction(setFunction, set.hasNull());
                }
            }
            this.setFunctions.put(name, result);
            return result;
        }

        /** The lookup of {@code needle} in {@code map} that computes {@code call}; null if the
         * keys of {@code map} do not have the type of {@code needle}.
         *
         * @param call    A call of {@code array_contains}.
         * @param map     The element set of the constant array argument of {@code call}.
         * @param hasNull True if the constant array has a NULL element.
         * @param needle  The translated element argument of {@code call}. */
        @Nullable
        private DBSPExpression lookup(
                DBSPApplyExpression call, DBSPExpression map, boolean hasNull, DBSPExpression needle) {
            DBSPType keyType = map.getType().to(DBSPTypeMap.class).getKeyType();
            if (!keyType.sameType(needle.getType().withMayBeNull(false)))
                return null;
            CalciteObject node = call.getNode();
            String containsKey = ExpressionCompiler.getArrayOrMapCallName(
                    SqlLibraryOperators.MAP_CONTAINS_KEY, map.getType(), keyType);
            DBSPExpression result;
            if (needle.getType().mayBeNull) {
                // A NULL needle is found when the array has a NULL element; map keys are never NULL
                DBSPVariablePath var = needle.getType().var();
                DBSPExpression contains = new DBSPApplyExpression(
                        node, containsKey, DBSPTypeBool.INSTANCE, map, var.neverFailsUnwrap(node));
                DBSPExpression test = new DBSPIfExpression(
                        node, var.is_null(), new DBSPBoolLiteral(hasNull), contains);
                result = new DBSPLetExpression(var, needle, test);
            } else {
                result = new DBSPApplyExpression(node, containsKey, DBSPTypeBool.INSTANCE, map, needle);
            }
            if (call.getType().mayBeNull)
                result = result.some();
            Utilities.enforce(result.getType().sameType(call.getType()));
            return result;
        }

        /** The lookup that computes {@code call}, a call of {@code array_contains}; null if
         * {@code call} stays unchanged */
        @Nullable
        private DBSPExpression rewrite(DBSPApplyExpression call) {
            DBSPExpression[] arguments = this.get(call.arguments);
            DBSPExpression array = arguments[0];
            DBSPExpression needle = arguments[1];
            DBSPArrayExpression constructor = array.as(DBSPArrayExpression.class);
            if (constructor != null) {
                ElementSet set = this.elementSet(constructor);
                return set != null ? this.lookup(call, set.map(), set.hasNull(), needle) : null;
            }
            DBSPApplyExpression arrayCall = array.as(DBSPApplyExpression.class);
            if (arrayCall == null || arrayCall.arguments.length != 0)
                return null;
            String name = arrayCall.getFunctionName();
            ElementSetFunction setFunction = name != null ? this.elementSetFunction(name) : null;
            if (setFunction == null)
                return null;
            return this.lookup(call, setFunction.function().call(), setFunction.hasNull(), needle);
        }

        @Override
        public void postorder(DBSPApplyExpression expression) {
            if (this.done(expression))
                return;
            if (expression.arguments.length == 2) {
                String arrayContains = ExpressionCompiler.getArrayOrMapCallName(
                        SqlLibraryOperators.ARRAY_CONTAINS, expression.arguments[0].getType());
                DBSPExpression lookup = arrayContains.equals(expression.getFunctionName())
                        ? this.rewrite(expression) : null;
                if (lookup != null) {
                    this.map(expression, lookup);
                    return;
                }
            }
            super.postorder(expression);
        }
    }

    public ConstantArrayContains(DBSPCompiler compiler) {
        this(compiler, new Lookups(compiler));
    }

    private ConstantArrayContains(DBSPCompiler compiler, Lookups lookups) {
        super(compiler, lookups, true);
        this.lookups = lookups;
    }

    @Override
    public void postorder(DBSPCircuit circuit) {
        for (DBSPFunction function : this.lookups.newFunctions)
            this.getUnderConstructionCircuit().addDeclaration(new DBSPDeclaration(new DBSPFunctionItem(function)));
        super.postorder(circuit);
    }
}
