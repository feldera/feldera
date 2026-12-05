package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.compiler.visitors.inner.SymbolicInterpreter;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPDeclaration;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPAssignmentExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBorrowExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPReturnExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPSomeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Finds the fields of a closure's result that never hold NULL, given the fields of
 * its parameters that never hold NULL.  For a predicate, also finds the fields of its
 * parameter that never hold NULL when the predicate is true. */
public class NonNullExpressions extends SymbolicInterpreter<NonNullExpressions.Value> {
    /** An abstract value: the parts of a value that are never NULL */
    public sealed interface Value permits Scalar, Tuple {
        /** True if the value is never NULL */
        boolean nonNull();

        /** This abstract value, with {@code nonNull} for the value itself */
        Value withNonNull(boolean nonNull);
    }

    /** The abstract value of a value whose type is not a tuple.
     * @param nonNull True if the value is never NULL */
    public record Scalar(boolean nonNull) implements Value {
        public static final Scalar NON_NULL = new Scalar(true);
        public static final Scalar MAY_BE_NULL = new Scalar(false);

        @Override
        public Value withNonNull(boolean nonNull) {
            return nonNull ? NON_NULL : MAY_BE_NULL;
        }
    }

    /** The abstract value of a tuple.
     * @param nonNull True if the tuple is never NULL
     * @param fields  The abstract values of the fields when the tuple is not NULL */
    public record Tuple(boolean nonNull, List<Value> fields) implements Value {
        @Override
        public Value withNonNull(boolean nonNull) {
            return new Tuple(nonNull, this.fields);
        }
    }

    final ResolveReferences resolver;
    /** Key is a parameter of the analyzed closure, value is its abstract value */
    final Map<DBSPParameter, Value> parameters;
    /** True if the analyzed closure may write a variable or return early; the abstract values of
     * its variables and of its result then come from their types */
    boolean writes = false;

    public NonNullExpressions(DBSPCompiler compiler, Map<DBSPParameter, Value> parameters) {
        super(compiler);
        this.resolver = new ResolveReferences(compiler, false);
        this.parameters = parameters;
    }

    /** Convert a type to an abstract value.
     * @param allNonNull If true, every part of the value is never NULL, whatever its type */
    private static Value fromType(DBSPType type, boolean allNonNull) {
        DBSPType valueType = type.derefIfNeeded();
        boolean nonNull = allNonNull || !valueType.mayBeNull;
        if (valueType.is(DBSPTypeTupleBase.class)) {
            DBSPTypeTupleBase tuple = valueType.to(DBSPTypeTupleBase.class);
            List<Value> fields = new ArrayList<>();
            for (int i = 0; i < tuple.size(); i++)
                fields.add(fromType(tuple.getFieldType(i), allNonNull));
            return new Tuple(nonNull, fields);
        }
        return nonNull ? Scalar.NON_NULL : Scalar.MAY_BE_NULL;
    }

    /** Convert a type to an abstract value. */
    public static Value fromType(DBSPType type) {
        return fromType(type, false);
    }

    /** The most precise abstract value of a NULL with type {@code type}. */
    private static Value fromNull(DBSPType type) {
        // NULL has no fields, so "its fields are never NULL" holds vacuously
        return fromType(type, true).withNonNull(false);
    }

    /** True if the cast changes only the nullability of its source. */
    private static boolean changesOnlyNullability(DBSPCastExpression cast) {
        DBSPType type = cast.getType();
        // A cast to VARIANT may turn NULL into a VARIANT that is not NULL
        return cast.source.getType().sameTypeIgnoringNullability(type) && !type.is(DBSPTypeVariant.class);
    }

    /** The intersection of two abstract values of the same type: the parts that are never NULL in both. */
    static Value intersect(Value left, Value right) {
        boolean nonNull = left.nonNull() && right.nonNull();
        if (left instanceof Tuple l && right instanceof Tuple r) {
            Utilities.enforce(l.fields().size() == r.fields().size());
            List<Value> fields = new ArrayList<>();
            for (int i = 0; i < l.fields().size(); i++)
                fields.add(intersect(l.fields().get(i), r.fields().get(i)));
            return new Tuple(nonNull, fields);
        }
        Utilities.enforce(left instanceof Scalar && right instanceof Scalar);
        return new Scalar(nonNull);
    }

    /** The union of two abstract values of the same value: the parts that are never NULL in either. */
    static Value union(Value left, Value right) {
        boolean nonNull = left.nonNull() || right.nonNull();
        if (left instanceof Tuple l && right instanceof Tuple r) {
            Utilities.enforce(l.fields().size() == r.fields().size());
            List<Value> fields = new ArrayList<>();
            for (int i = 0; i < l.fields().size(); i++)
                fields.add(union(l.fields().get(i), r.fields().get(i)));
            return new Tuple(nonNull, fields);
        }
        Utilities.enforce(left instanceof Scalar && right instanceof Scalar);
        return new Scalar(nonNull);
    }

    /** True if {@code closure} has a mutable parameter, a mutable variable, an assignment, a mutable
     * borrow, or a return. */
    private boolean mayWrite(DBSPClosureExpression closure) {
        boolean[] found = {false};
        for (DBSPParameter parameter : closure.parameters) {
            DBSPTypeRef reference = parameter.getType().as(DBSPTypeRef.class);
            found[0] |= reference != null && reference.mutable;
        }
        InnerVisitor finder = new InnerVisitor(this.compiler()) {
            @Override
            public void postorder(DBSPLetStatement statement) {
                found[0] |= statement.mutable;
            }

            @Override
            public void postorder(DBSPAssignmentExpression expression) {
                found[0] = true;
            }

            @Override
            public void postorder(DBSPBorrowExpression expression) {
                found[0] |= expression.mut;
            }

            @Override
            public void postorder(DBSPReturnExpression expression) {
                found[0] = true;
            }
        };
        finder.apply(closure);
        return found[0];
    }

    /** Analyze a closure and return the abstract value of its result. */
    public Value analyze(DBSPClosureExpression closure) {
        DBSPClosureExpression tree = closure.ensureTree(this.compiler()).to(DBSPClosureExpression.class);
        this.writes = this.mayWrite(tree);
        this.apply(tree);
        return this.writes ? fromType(tree.body.getType()) : this.get(tree.body);
    }

    /** The fields that {@code expression} reads from {@code parameter}, outermost first, maybe under clones,
     * dereferences and casts that only change nullability: [1, 0] for (*p).1.0.
     * Null if the expression is not such a read. */
    @Nullable
    private static List<Integer> fieldPath(DBSPExpression expression, DBSPParameter parameter) {
        List<Integer> path = new ArrayList<>();
        while (true) {
            if (expression.is(DBSPCloneExpression.class)) {
                expression = expression.to(DBSPCloneExpression.class).expression;
            } else if (expression.is(DBSPDerefExpression.class)) {
                expression = expression.to(DBSPDerefExpression.class).expression;
            } else if (expression.is(DBSPBorrowExpression.class)) {
                expression = expression.to(DBSPBorrowExpression.class).expression;
            } else if (expression.is(DBSPCastExpression.class) &&
                    changesOnlyNullability(expression.to(DBSPCastExpression.class))) {
                expression = expression.to(DBSPCastExpression.class).source;
            } else if (expression.is(DBSPFieldExpression.class)) {
                DBSPFieldExpression field = expression.to(DBSPFieldExpression.class);
                path.add(0, field.fieldNo);
                expression = field.expression;
            } else {
                break;
            }
        }
        boolean readsParameter = expression.is(DBSPVariablePath.class) &&
                expression.to(DBSPVariablePath.class).variable.equals(parameter.name);
        return readsParameter ? path : null;
    }

    /** {@code value}, where the field at {@code path} and every tuple that contains it are never NULL. */
    private static Value withNonNullPath(Value value, List<Integer> path) {
        // A field of a NULL tuple is NULL, so the tuples along the path are not NULL either
        Value result = value.withNonNull(true);
        if (path.isEmpty())
            return result;
        Utilities.enforce(result instanceof Tuple);
        List<Value> fields = new ArrayList<>(((Tuple) result).fields());
        int field = path.get(0);
        fields.set(field, withNonNullPath(fields.get(field), path.subList(1, path.size())));
        return new Tuple(true, fields);
    }

    /** True if {@code expression} is IS NULL(x), or an OR of such tests; adds each x to {@code tested}. */
    private static boolean nullTests(DBSPExpression expression, List<DBSPExpression> tested) {
        if (expression.is(DBSPIsNullExpression.class)) {
            tested.add(expression.to(DBSPIsNullExpression.class).expression);
            return true;
        }
        if (expression.is(DBSPBinaryExpression.class)) {
            DBSPBinaryExpression or = expression.to(DBSPBinaryExpression.class);
            return or.opcode == DBSPOpcode.OR && nullTests(or.left, tested) && nullTests(or.right, tested);
        }
        return false;
    }

    /** The operands of a condition that are not NULL when the condition is true:
     * x in NOT(IS NULL(x)) and in NOT(IS NULL(x) OR IS NULL(y) ...), and both operands of a strict comparison. */
    private static List<DBSPExpression> nonNullOperands(DBSPExpression condition) {
        List<DBSPExpression> result = new ArrayList<>();
        condition = condition.stripWrapBool();
        if (condition.is(DBSPUnaryExpression.class)) {
            DBSPUnaryExpression not = condition.to(DBSPUnaryExpression.class);
            if (not.opcode == DBSPOpcode.NOT && nullTests(not.source, result))
                return result;
            result.clear();
        }
        if (condition.is(DBSPBinaryExpression.class)) {
            DBSPBinaryExpression comparison = condition.to(DBSPBinaryExpression.class);
            // A strict comparison with a NULL operand is NULL, which is not true
            boolean strict = comparison.opcode.isComparison() && comparison.opcode.isStrict();
            if (strict) {
                result.add(comparison.left);
                result.add(comparison.right);
            }
        }
        return result;
    }

    /** The abstract value of the only parameter of {@code predicate} when the predicate is true. */
    public Value whenTrue(DBSPClosureExpression predicate) {
        Utilities.enforce(predicate.parameters.length == 1);
        DBSPParameter parameter = predicate.parameters[0];
        Value value = this.parameters.get(parameter);
        if (value == null)
            value = fromType(parameter.getType());
        if (this.mayWrite(predicate))
            return value;
        // Each top-level conjunct is true
        for (DBSPExpression conjunct : predicate.body.conjuncts()) {
            for (DBSPExpression operand : nonNullOperands(conjunct)) {
                List<Integer> path = fieldPath(operand, parameter);
                if (path != null)
                    value = withNonNullPath(value, path);
            }
        }
        return value;
    }

    @Override
    public void startVisit(IDBSPInnerNode node) {
        this.resolver.apply(node);
        super.startVisit(node);
    }

    @Override
    public void postorder(DBSPType type) {}

    @Override
    public void postorder(DBSPExpression expression) {
        // All the expressions without a specific rule
        this.set(expression, fromType(expression.getType()));
    }

    @Override
    public void postorder(DBSPVariablePath var) {
        if (this.writes) {
            this.set(var, fromType(var.getType()));
            return;
        }
        IDBSPDeclaration declaration = this.resolver.reference.getDeclaration(var);
        Value value;
        if (declaration.is(DBSPParameter.class))
            value = this.parameters.get(declaration.to(DBSPParameter.class));
        else
            value = this.getCurrentValue(declaration);
        this.set(var, value != null ? value : fromType(var.getType()));
    }

    @Override
    public void postorder(DBSPLetStatement statement) {
        Value value = statement.initializer != null ?
                this.get(statement.initializer) : fromType(statement.type);
        this.setCurrentValue(statement, value);
    }

    @Override
    public void postorder(DBSPBlockExpression expression) {
        Value value = expression.lastExpression != null ?
                this.get(expression.lastExpression) : fromType(expression.getType());
        this.set(expression, value);
        super.postorder(expression);
    }

    @Override
    public void postorder(DBSPClosureExpression expression) {
        this.set(expression, this.get(expression.body));
        super.postorder(expression);
    }

    @Override
    public void postorder(DBSPLiteral expression) {
        DBSPType type = expression.getType();
        this.set(expression, expression.isNull() ? fromNull(type) : fromType(type).withNonNull(true));
    }

    @Override
    public void postorder(DBSPSomeExpression expression) {
        this.set(expression, this.get(expression.expression).withNonNull(true));
    }

    @Override
    public void postorder(DBSPUnwrapExpression expression) {
        this.set(expression, this.get(expression.expression).withNonNull(true));
    }

    @Override
    public void postorder(DBSPCloneExpression expression) {
        this.set(expression, this.get(expression.expression));
    }

    @Override
    public void postorder(DBSPDerefExpression expression) {
        this.set(expression, this.get(expression.expression));
    }

    @Override
    public void postorder(DBSPBorrowExpression expression) {
        this.set(expression, this.get(expression.expression));
    }

    @Override
    public void postorder(DBSPCastExpression expression) {
        DBSPType type = expression.getType();
        if (!changesOnlyNullability(expression)) {
            // Other casts may produce NULL from a value: from a VARIANT, or with SAFE_CAST
            this.set(expression, fromType(type));
            return;
        }
        Value source = this.get(expression.source);
        this.set(expression, source.withNonNull(source.nonNull() || !type.mayBeNull));
    }

    @Override
    public void postorder(DBSPFieldExpression expression) {
        Value source = this.get(expression.expression);
        if (!(source instanceof Tuple tuple)) {
            this.set(expression, fromType(expression.getType()));
            return;
        }
        Utilities.enforce(expression.fieldNo < tuple.fields().size());
        Value field = tuple.fields().get(expression.fieldNo);
        // A field of a NULL tuple is NULL
        this.set(expression, field.withNonNull(field.nonNull() && tuple.nonNull()));
    }

    @Override
    public void postorder(DBSPBaseTupleExpression expression) {
        if (expression.fields == null) {
            this.set(expression, fromNull(expression.getType()));
            return;
        }
        List<Value> fields = new ArrayList<>();
        for (DBSPExpression field : expression.fields)
            fields.add(this.get(field));
        this.set(expression, new Tuple(true, fields));
    }

    @Override
    public void postorder(DBSPIfExpression expression) {
        if (expression.negative == null) {
            this.set(expression, fromType(expression.getType()));
            return;
        }
        Value negative = this.get(expression.negative);
        // IS NULL of a value that is never NULL is false
        boolean neverTrue = expression.condition.is(DBSPIsNullExpression.class) &&
                this.get(expression.condition.to(DBSPIsNullExpression.class).expression).nonNull();
        if (neverTrue) {
            this.set(expression, negative);
            return;
        }
        this.set(expression, intersect(this.get(expression.positive), negative));
    }
}
