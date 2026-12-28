package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.apache.calcite.util.Pair;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.IDBSPDeclaration;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPHandleErrorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLazyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPStaticExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDecimalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPStatement;
import org.dbsp.sqlCompiler.ir.statement.DBSPStaticItem;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeLazy;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Use static values when possible.  If 'declare' is true, creates declarations for static values
 * and replaces their uses with PathExpressions that refer to the declarations.
 * A static replaces each variable that a let binds to a constant value.  The static for an expression
 * that reads such variables refers to their statics. */
public class ImplementStatics extends ExpressionTranslator {
    // Yes, we extend ExpressionTranslator, but we override some preorder methods.
    // This is counterintuitive, but we want the default translator behavior,
    // except when we find a constant expression, and then we replace it immediately in preorder.

    /** A reference to the declaration for each literal */
    final List<Pair<DBSPLiteral, DBSPPathExpression>> canonical;
    public final List<DBSPStaticItem> newDeclarations;
    /** If true, create declarations, otherwise create just static expressions */
    final boolean declare;
    @Nullable
    ConstantExpressions constants = null;
    final ResolveReferences resolver;
    /** Maps the declaration of a constant variable to a reference to the static that replaces the variable */
    final Map<IDBSPDeclaration, DBSPExpression> variableStatics;

    /** Converts an expression to the initializer of a static.
     * <ul>
     * <li>Renumbers the indexes in {@link DBSPHandleErrorExpression}.
     * These expressions hold an index within the operator they belong to; when made global, the index
     * has to be recomputed.
     * <li>Replaces the variables declared outside the expression with their statics.
     * </ul> */
    class MakeInitializer extends ExpressionTranslator {
        int index;

        @Override
        protected void set(IDBSPInnerNode node, IDBSPInnerNode translation) {
            if (this.translationMap.containsKey(node)) {
                return;
            }
            this.translationMap.putNew(node, translation);
        }

        public MakeInitializer(DBSPCompiler compiler) {
            super(compiler);
            this.index = 0;
        }

        @Override
        public VisitDecision preorder(DBSPDerefExpression expression) {
            DBSPExpression value = ImplementStatics.this.staticValue(expression);
            if (value == null)
                return super.preorder(expression);
            this.map(expression, value);
            return VisitDecision.STOP;
        }

        @Override
        public VisitDecision preorder(DBSPVariablePath var) {
            DBSPExpression value = ImplementStatics.this.staticValue(var);
            if (value == null)
                return super.preorder(var);
            this.map(var, value);
            return VisitDecision.STOP;
        }

        @Override
        public void postorder(DBSPHandleErrorExpression expression) {
            DBSPExpression source = this.getE(expression.source);
            DBSPExpression result = new DBSPHandleErrorExpression(
                    expression.getNode(), this.index++, expression.runtimeBehavior, source, expression.hasSourcePosition);
            this.map(expression, result);
        }

        @Override
        public void postorder(DBSPIsNullExpression expression) {
            // is_null() removes the clone() of a static that replaces a variable.  InnerRewriteVisitor
            // does the same, and it must not change the initializer, because the name is its hash.
            DBSPExpression source = this.getE(expression.expression);
            this.map(expression, source.is_null());
        }
    }

    final MakeInitializer makeInitializer;

    public ImplementStatics(DBSPCompiler compiler, boolean declare) {
        super(compiler);
        this.canonical = new ArrayList<>();
        this.newDeclarations = new ArrayList<>();
        this.declare = declare;
        this.makeInitializer = new MakeInitializer(compiler);
        this.resolver = new ResolveReferences(compiler, false);
        this.variableStatics = new HashMap<>();
    }

    @Override
    protected void set(IDBSPInnerNode node, IDBSPInnerNode translation) {
        if (this.translationMap.containsKey(node)) {
            return;
        }
        this.translationMap.putNew(node, translation);
    }

    @Override
    public VisitDecision preorder(DBSPClosureExpression expression) {
        if (this.context.isEmpty()) {
            this.constants = new ConstantExpressions(this.compiler);
            this.constants.apply(expression);
            this.resolver.apply(expression);
            this.variableStatics.clear();
        }
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPPathExpression expression) {
        // Do not convert into a static
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPLiteral literal) {
        // Do not convert into a static
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPBaseTupleExpression expression) {
        if (expression.fields == null)
            return VisitDecision.CONTINUE;
        // If any field is a closure, do not generate a static.
        // This is used mostly for handling the CONVERT_MAP binary expression second argument.
        for (DBSPExpression field : expression.fields) {
            if (field.is(DBSPClosureExpression.class)) {
                return VisitDecision.CONTINUE;
            }
        }
        return super.preorder(expression);
    }

    /** True if a static can hold values of this type.
     * A static cannot hold a reference to a temporary value, a closure, or a lazy cell.
     * The declaration of a static needs a type with a name in Rust, and ANY has none. */
    static boolean isValidStaticType(DBSPType type) {
        if (type.is(DBSPTypeRef.class) || type.is(DBSPTypeFunction.class) || type.is(DBSPTypeLazy.class) ||
                type.is(DBSPTypeAny.class))
            return false;
        DBSPTypeTupleBase tuple = type.as(DBSPTypeTupleBase.class);
        return tuple == null || Linq.all(tuple.tupFields, ImplementStatics::isValidStaticType);
    }

    /** A reference to the static that replaces 'var', or null if no static replaces 'var' */
    @Nullable
    DBSPExpression getStatic(DBSPVariablePath var) {
        IDBSPDeclaration declaration = this.resolver.reference.get(var);
        return declaration == null ? null : this.variableStatics.get(declaration);
    }

    /** True if a static can compute 'expression': the expression is constant, a static can hold its value,
     * and statics replace all the variables declared outside the expression. */
    boolean canBeStatic(DBSPExpression expression) {
        if (this.constants == null ||
                !this.constants.isConstant(expression) ||
                !isValidStaticType(expression.getType()))
            return false;
        ResolveReferences resolve = new ResolveReferences(this.compiler, true);
        resolve.apply(expression);
        return Linq.all(resolve.freeVariables, var -> this.getStatic(var) != null);
    }

    /** True if 'expression' only reads a variable or a field of a variable */
    static boolean readsVariable(DBSPExpression expression) {
        while (true) {
            if (expression.is(DBSPCloneExpression.class))
                expression = expression.to(DBSPCloneExpression.class).expression;
            else if (expression.is(DBSPDerefExpression.class))
                expression = expression.to(DBSPDerefExpression.class).expression;
            else if (expression.is(DBSPFieldExpression.class))
                expression = expression.to(DBSPFieldExpression.class).expression;
            else
                return expression.is(DBSPVariablePath.class);
        }
    }

    /** True if a static should compute 'expression': a static can do it, and computing the value once saves work. */
    boolean shouldBeStatic(DBSPExpression expression) {
        if (expression.is(DBSPPathExpression.class) ||
                expression.is(DBSPLiteral.class) ||
                expression.isNone() ||
                readsVariable(expression))
            return false;
        return this.canBeStatic(expression);
    }

    /** Create a static that holds the value of 'expression'; return a reference to the static */
    DBSPExpression makeStatic(DBSPExpression expression) {
        DBSPExpression initializer = this.makeInitializer.apply(expression).to(DBSPExpression.class);
        String name = DBSPStaticExpression.generateName(initializer, this.operatorContext, this.compiler);
        DBSPStaticExpression stat = new DBSPStaticExpression(expression.getNode(), initializer, name);
        if (!this.declare)
            return stat;
        DBSPStaticItem item = new DBSPStaticItem(stat);
        this.newDeclarations.add(item);
        return item.getReference();
    }

    /** The expression that uses the value of a static: Rust clones the value, and the Gen-2 circuit
     * has no {@code clone()}. */
    DBSPExpression useStatic(DBSPExpression stat) {
        return this.compiler.options.ioOptions.gen2 ? stat : stat.applyClone();
    }

    @Override
    public VisitDecision preorder(DBSPExpression expression) {
        if (!this.shouldBeStatic(expression))
            return VisitDecision.CONTINUE;
        this.map(expression, this.useStatic(this.makeStatic(expression)));
        return VisitDecision.STOP;
    }

    /** Replace the variable that 'declaration' declares with a static, if a static can compute its value.
     * @param declaration A let statement or a let expression that binds 'initializer' to an immutable variable.
     * @return True if a static replaces the variable. */
    boolean makeVariableStatic(IDBSPDeclaration declaration, DBSPExpression initializer) {
        // A node shared by two parents is visited twice
        if (this.variableStatics.containsKey(declaration))
            return true;
        // If the variable is a lazy cell, the static computes the value inside the cell
        DBSPLazyExpression cell = initializer.as(DBSPLazyExpression.class);
        DBSPExpression value = cell == null ? initializer : cell.expression;
        if (!this.canBeStatic(value))
            return false;
        Utilities.putNew(this.variableStatics, declaration, this.makeStatic(value));
        return true;
    }

    @Override
    public VisitDecision preorder(DBSPLetStatement statement) {
        if (statement.initializer != null && !statement.mutable &&
                this.makeVariableStatic(statement, statement.initializer)) {
            // A static replaces the variable that 'statement' declares;
            // the translation of the enclosing block does not contain 'statement'
            return VisitDecision.STOP;
        }
        return super.preorder(statement);
    }

    @Override
    public VisitDecision preorder(DBSPLetExpression expression) {
        if (this.done(expression))
            return VisitDecision.STOP;
        if (this.shouldBeStatic(expression))
            // One static holds the value of the entire expression
            return this.preorder((DBSPExpression) expression);
        if (!this.makeVariableStatic(expression, expression.initializer))
            return super.preorder(expression);
        expression.consumer.accept(this);
        this.map(expression, this.getE(expression.consumer));
        return VisitDecision.STOP;
    }

    @Override
    public void postorder(DBSPBlockExpression expression) {
        if (this.done(expression))
            return;
        List<DBSPStatement> statements = new ArrayList<>();
        for (DBSPStatement statement : expression.contents) {
            DBSPLetStatement let = statement.as(DBSPLetStatement.class);
            if (let != null && this.variableStatics.containsKey(let))
                continue;
            statements.add(this.get(statement).to(DBSPStatement.class));
        }
        DBSPExpression last = this.getEN(expression.lastExpression);
        this.map(expression, new DBSPBlockExpression(statements, last));
    }

    /** The translation of (*p) if a static replaces the lazy cell 'p', otherwise null */
    @Nullable
    DBSPExpression staticValue(DBSPDerefExpression expression) {
        DBSPVariablePath var = expression.expression.as(DBSPVariablePath.class);
        if (var == null || !var.getType().is(DBSPTypeLazy.class))
            return null;
        DBSPExpression stat = this.getStatic(var);
        return stat == null ? null : this.useStatic(stat.deepCopy());
    }

    /** The translation of 'var' if a static replaces it, otherwise null */
    @Nullable
    DBSPExpression staticValue(DBSPVariablePath var) {
        DBSPExpression stat = this.getStatic(var);
        if (stat == null)
            return null;
        Utilities.enforce(!var.getType().is(DBSPTypeLazy.class),
                () -> "Lazy cell " + var + " is used without a dereference");
        return this.useStatic(stat.deepCopy());
    }

    @Override
    public VisitDecision preorder(DBSPDerefExpression expression) {
        DBSPExpression value = this.staticValue(expression);
        if (value == null)
            return super.preorder(expression);
        this.map(expression, value);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPVariablePath var) {
        DBSPExpression value = this.staticValue(var);
        if (value == null)
            return super.preorder(var);
        this.map(var, value);
        return VisitDecision.STOP;
    }

    VisitDecision replaceLiteral(DBSPLiteral expression) {
        DBSPExpression canonical = null;
        for (var e: this.canonical) {
            if (expression.getType().sameType(e.getKey().getType()) &&
                    expression.sameValue(e.getKey())) {
                canonical = e.getValue();
                break;
            }
        }

        if (canonical == null) {
            String name = DBSPStaticExpression.generateName(expression, this.operatorContext, this.compiler);
            DBSPStaticExpression stat = new DBSPStaticExpression(expression.getNode(), expression, name);
            if (this.declare) {
                DBSPStaticItem item = new DBSPStaticItem(stat);
                this.newDeclarations.add(item);
                DBSPPathExpression path = item.getReference();
                canonical = path;
                this.canonical.add(new Pair<>(expression, path));
            } else {
                canonical = stat;
            }
        }
        this.map(expression, this.useStatic(canonical));
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPStringLiteral expression) {
        return this.replaceLiteral(expression);
    }

    @Override
    public VisitDecision preorder(DBSPDecimalLiteral expression) {
        return this.replaceLiteral(expression);
    }

    @Override
    public VisitDecision preorder(DBSPStaticExpression expression) {
        if (this.declare) {
            DBSPStaticItem item = new DBSPStaticItem(expression);
            this.newDeclarations.add(item);
            DBSPExpression result = item.getReference();
            this.map(expression, result);
        } else {
            this.map(expression, expression);
        }
        return VisitDecision.STOP;
    }
}
