package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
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
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCustomOrdField;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPHandleErrorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPReturnExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPSomeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapCustomOrdExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.statement.DBSPExpressionStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeVariant;
import org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber.RowTypeValue.AbstractRowType;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** An abstract interpreter that computes the {@link RowTypeValue} of each expression of a closure,
 * from the abstract values of its parameters.  This interpreter is similar to
 * a type checker that assigns a type to each value. When type checking fails, it indicates
 * that a row number value is used in some "unsafe" way and thus cannot be eliminated.
 *
 * <p>A value with an {@link AbstractRowType} abstract value supports three operations: a copy to
 * a column of the result, an IS NULL test, and an equality comparison with a value of the same
 * abstract value.  Any other operation will fail to "typecheck". */
final class RowNumberTypeInnerVisitor extends SymbolicInterpreter<RowTypeValue> {
    /** The abstract values of the row number operators whose numbers fail to typecheck in the
     * closure */
    final Set<AbstractRowType> failed = new HashSet<>();
    /** Key is the id of an expression, value is the {@link AbstractRowType} values that the
     * expression holds and that its parent has not read yet.  The numbers that the parent does not
     * read fail to typecheck. */
    private final Map<Long, Set<AbstractRowType>> pending = new HashMap<>();
    /** Key is a parameter of the closure, value is its abstract value */
    private final Map<DBSPParameter, RowTypeValue> parameterValues = new HashMap<>();
    private final ResolveReferences resolver;
    /** True if the closure contains an unanalyzable expression or statement */
    private boolean foundUnhandled = false;

    RowNumberTypeInnerVisitor(DBSPCompiler compiler) {
        super(compiler);
        this.resolver = new ResolveReferences(compiler, false);
    }

    /** Records that a parent reads its operands: removes their {@link AbstractRowType} values from
     * {@link #pending}.
     * @return The values that the operands hold */
    private Set<AbstractRowType> read(DBSPExpression... operands) {
        Set<AbstractRowType> result = new HashSet<>();
        for (DBSPExpression operand : operands) {
            Set<AbstractRowType> values = this.pending.remove(operand.getId());
            if (values != null)
                result.addAll(values);
        }
        return result;
    }

    /** Records the abstract value of an expression that reads its operands without using their
     * values.
     * @param expression The expression whose abstract value is recorded
     * @param value      The abstract value of the expression.  The {@link AbstractRowType} values
     *                   that it holds go to {@link #pending}, until the parent of the expression
     *                   reads them.
     * @param operands   The children of the expression that it reads.  The
     *                   {@link AbstractRowType} values that they hold do not fail.
     *                   The values of a child that is not an operand stay in {@link #pending}. */
    private void setValueWithoutUses(DBSPExpression expression, RowTypeValue value, DBSPExpression... operands) {
        this.read(operands);
        this.set(expression, value);
        Set<AbstractRowType> held = value.rowNumberValues();
        if (!held.isEmpty())
            // Fails for an expression with two parents
            Utilities.putNew(this.pending, expression.getId(), held);
    }

    /** Records the abstract value of an expression that reads its operands and uses their values.
     * @param expression The expression whose abstract value is recorded
     * @param value      The abstract value of the expression.  The {@link AbstractRowType} values
     *                   that it holds go to {@link #pending}, until the parent of the expression
     *                   reads them.
     * @param operands   The children of the expression that it reads.  The {@link AbstractRowType}
     *                   values that they hold and {@code value} does not hold fail to typecheck.
     *                   The values of a child that is not an operand stay in {@link #pending}. */
    private void setValue(DBSPExpression expression, RowTypeValue value, DBSPExpression... operands) {
        Set<AbstractRowType> used = this.read(operands);
        used.removeAll(value.rowNumberValues());
        this.failed.addAll(used);
        this.setValueWithoutUses(expression, value);
    }

    @Override
    public void startVisit(IDBSPInnerNode node) {
        this.resolver.apply(node);
        super.startVisit(node);
    }

    /** An expression without a `postorder` holds no row numbers.
     * The types of its operands remain in
     * {@link #pending}, so they fail to typecheck. */
    @Override
    public void postorder(DBSPExpression expression) {
        this.setValue(expression, RowTypeValue.DontCare.INSTANCE);
    }

    private void unhandled(DBSPExpression expression) {
        this.foundUnhandled = true;
        this.setValue(expression, RowTypeValue.DontCare.INSTANCE);
    }

    @Override
    public void postorder(DBSPReturnExpression expression) {
        this.unhandled(expression);
    }

    @Override
    public void postorder(DBSPAssignmentExpression expression) {
        this.unhandled(expression);
    }

    @Override
    public void postorder(DBSPVariablePath var) {
        IDBSPDeclaration declaration = this.resolver.reference.getDeclaration(var);
        RowTypeValue value = declaration.is(DBSPParameter.class) ?
                this.parameterValues.get(declaration.to(DBSPParameter.class)) :
                this.getCurrentValue(declaration);
        this.setValue(var, value != null ? value : RowTypeValue.DontCare.INSTANCE);
    }

    /** The variable holds the value of the initializer. */
    @Override
    public void postorder(DBSPLetStatement statement) {
        RowTypeValue value = RowTypeValue.DontCare.INSTANCE;
        if (statement.initializer != null) {
            this.read(statement.initializer);
            value = this.get(statement.initializer);
        }
        this.setCurrentValue(statement, value);
    }

    /** The variable holds the value of the initializer, and the let has the value of the consumer.
     * The consumer reads the variable, so the rule visits the initializer, sets the value of the
     * variable, and then visits the consumer. */
    @Override
    public VisitDecision preorder(DBSPLetExpression expression) {
        expression.initializer.accept(this);
        this.read(expression.initializer);
        this.setCurrentValue(expression, this.get(expression.initializer));
        expression.consumer.accept(this);
        this.setValue(expression, this.get(expression.consumer), expression.consumer);
        return VisitDecision.STOP;
    }

    /** The statement drops the value of its expression. */
    @Override
    public void postorder(DBSPExpressionStatement statement) {
        this.read(statement.expression);
    }

    @Override
    public void postorder(DBSPBlockExpression expression) {
        DBSPExpression last = expression.lastExpression;
        if (last != null)
            this.setValue(expression, this.get(last), last);
        else
            this.setValue(expression, RowTypeValue.DontCare.INSTANCE);
        super.postorder(expression);
    }

    @Override
    public void postorder(DBSPClosureExpression expression) {
        this.setValue(expression, this.get(expression.body), expression.body);
        super.postorder(expression);
    }

    @Override
    public void postorder(DBSPSomeExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    @Override
    public void postorder(DBSPUnwrapExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    @Override
    public void postorder(DBSPCloneExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    @Override
    public void postorder(DBSPDerefExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    @Override
    public void postorder(DBSPBorrowExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    @Override
    public void postorder(DBSPHandleErrorExpression expression) {
        this.setValue(expression, this.get(expression.source), expression.source);
    }

    @Override
    public void postorder(DBSPUnwrapCustomOrdExpression expression) {
        this.setValue(expression, this.get(expression.expression), expression.expression);
    }

    /** A cast that changes only nullability copies the value.  A cast to VARIANT may turn NULL
     * into a value. */
    @Override
    public void postorder(DBSPCastExpression expression) {
        DBSPType type = expression.getType();
        boolean copies = expression.source.getType().sameTypeIgnoringNullability(type) &&
                !type.is(DBSPTypeVariant.class);
        RowTypeValue value = copies ? this.get(expression.source) : RowTypeValue.DontCare.INSTANCE;
        this.setValue(expression, value, expression.source);
    }

    /** A field read of a tuple reads only the field. */
    private void readField(DBSPExpression expression, DBSPExpression source, int field) {
        this.setValueWithoutUses(expression, this.get(source).field(field), source);
    }

    @Override
    public void postorder(DBSPFieldExpression expression) {
        this.readField(expression, expression.expression, expression.fieldNo);
    }

    @Override
    public void postorder(DBSPCustomOrdField expression) {
        this.readField(expression, expression.expression, expression.fieldNo);
    }

    @Override
    public void postorder(DBSPBaseTupleExpression expression) {
        if (expression.fields == null) {
            this.setValue(expression, RowTypeValue.DontCare.INSTANCE);
            return;
        }
        List<RowTypeValue> fields = new ArrayList<>();
        for (DBSPExpression field : expression.fields)
            fields.add(this.get(field));
        this.setValue(expression, new RowTypeValue.Tuple(fields), expression.fields);
    }

    /** IS NULL does not use the value. */
    @Override
    public void postorder(DBSPIsNullExpression expression) {
        this.setValueWithoutUses(expression, RowTypeValue.DontCare.INSTANCE, expression.expression);
    }

    /** The result of COALESCE is one of its operands, unchanged.  An equality comparison of two
     * values with the same abstract value uses only the equality of the values. */
    @Override
    public void postorder(DBSPBinaryExpression expression) {
        DBSPExpression left = expression.left;
        DBSPExpression right = expression.right;
        RowTypeValue leftValue = this.get(left);
        RowTypeValue rightValue = this.get(right);
        DBSPOpcode opcode = expression.opcode;
        boolean equality = opcode == DBSPOpcode.EQ || opcode == DBSPOpcode.NEQ || opcode == DBSPOpcode.IS_DISTINCT;
        if (opcode == DBSPOpcode.COALESCE)
            this.setValue(expression, RowTypeValue.meet(leftValue, rightValue), left, right);
        else if (equality && leftValue instanceof AbstractRowType && leftValue.equals(rightValue))
            this.setValueWithoutUses(expression, RowTypeValue.DontCare.INSTANCE, left, right);
        else
            this.setValue(expression, RowTypeValue.DontCare.INSTANCE, left, right);
    }

    /** The choice of the branch uses the value of the condition.  The expression
     * {@code if c { None } else { x }} has the value of x: the result holds the value of x, or
     * None.  The same holds with the branches swapped.  None is any constant for which
     * {@link DBSPExpression#isNone()} is true. */
    @Override
    public void postorder(DBSPIfExpression expression) {
        this.failed.addAll(this.read(expression.condition));
        DBSPExpression positive = expression.positive;
        DBSPExpression negative = expression.negative;
        if (negative == null) {
            this.setValue(expression, RowTypeValue.DontCare.INSTANCE, positive);
            return;
        }
        RowTypeValue value;
        if (positive.isNone())
            value = this.get(negative);
        else if (negative.isNone())
            value = this.get(positive);
        else
            value = RowTypeValue.meet(this.get(positive), this.get(negative));
        this.setValue(expression, value, positive, negative);
    }

    /** Computes the abstract value of the result of a closure, and fills {@link #failed}.
     * @param initialParameterValues The abstract value of each parameter of the closure */
    RowTypeValue analyze(DBSPClosureExpression closure, List<RowTypeValue> initialParameterValues) {
        DBSPClosureExpression tree = closure.ensureTree(this.compiler).to(DBSPClosureExpression.class);
        Utilities.enforce(initialParameterValues.size() == tree.parameters.length);
        for (int i = 0; i < tree.parameters.length; i++)
            this.parameterValues.put(tree.parameters[i], initialParameterValues.get(i));
        this.apply(tree);
        if (this.foundUnhandled) {
            // The interpreter cannot follow each value that holds row numbers
            for (RowTypeValue value : initialParameterValues)
                this.failed.addAll(value.rowNumberValues());
            return RowTypeValue.DontCare.INSTANCE;
        }
        // The caller reads the result of the closure
        this.read(tree);
        for (Set<AbstractRowType> values : this.pending.values())
            this.failed.addAll(values);
        return this.get(tree);
    }
}
