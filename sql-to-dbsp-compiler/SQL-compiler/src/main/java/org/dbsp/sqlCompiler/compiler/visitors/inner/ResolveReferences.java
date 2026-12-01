package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.RustCircuitPass;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.ir.IDBSPDeclaration;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPBlockExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.util.Utilities;

/** Resolves the variable references by pointing each variable reference
 * to a declaration that introduced the variable. */
public class ResolveReferences extends InnerVisitor {
    private final Scopes<String, IDBSPDeclaration> substitutionContext;
    public final ReferenceMap reference;
    /** If true allow "free variables" that have no declarations */
    public final boolean allowFreeVariables;
    boolean freeVariablesFound;

    /** True after a visit that met a variable declared nowhere in the visited node */
    public boolean hasFreeVariables() {
        return this.freeVariablesFound;
    }

    public ResolveReferences(DBSPCompiler compiler, boolean allowFreeVariables) {
        super(compiler);
        this.substitutionContext = new Scopes<>();
        this.reference = new ReferenceMap();
        this.allowFreeVariables = allowFreeVariables;
        this.freeVariablesFound = false;
    }

    @Override
    public IDBSPInnerNode apply(IDBSPInnerNode node) {
        if (!this.compiler.options.ioOptions.rustOptimizerPasses || getClass() != ResolveReferences.class)
            return super.apply(node);
        this.startVisit(node);
        if (!(node instanceof DBSPType)) {
            var result = RustCircuitPass.resolveReferences(this.compiler, node, this.allowFreeVariables, this.reference);
            this.freeVariablesFound = result.hasFree();
            if (result.diagnostic() != null)
                throw result.diagnostic();
        }
        this.endVisit();
        return node;
    }

    @Override
    public VisitDecision preorder(DBSPVariablePath variable) {
        IDBSPDeclaration declaration = this.substitutionContext.get(variable.variable);
        if (declaration == null) {
            if (!this.allowFreeVariables) {
                throw new InternalCompilerError("Could not resolve " + variable);
            } else {
                this.freeVariablesFound = true;
                return VisitDecision.STOP;
            }
        }
        this.reference.declare(variable, declaration);
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPParameter parameter) {
        IDBSPDeclaration previous = this.substitutionContext.get(parameter.name);
        if (previous != null)
            throw shadowedParameter(parameter.name);
        this.substitutionContext.substitute(parameter.name, parameter);
        return VisitDecision.CONTINUE;
    }

    public static InternalCompilerError shadowedParameter(String name) {
        return new InternalCompilerError("Parameter " + name + " shadows a declaration of an enclosing scope" +
                System.lineSeparator() + Utilities.getCurrentStackTrace());
    }

    @Override
    public VisitDecision preorder(DBSPBlockExpression block) {
        this.substitutionContext.newContext();
        return VisitDecision.CONTINUE;
    }

    @Override
    public void postorder(DBSPBlockExpression block) {
        this.substitutionContext.popContext();
    }

    @Override
    public void postorder(DBSPLetStatement statement) {
        this.substitutionContext.substitute(statement.variable, statement);
    }

    @Override
    public VisitDecision preorder(DBSPLetExpression expression) {
        // Initializer variables resolved in outer context
        expression.initializer.accept(this);
        this.substitutionContext.newContext();
        this.substitutionContext.substitute(expression.variable.variable, expression);
        this.reference.declare(expression.variable, expression);
        expression.consumer.accept(this);
        this.substitutionContext.popContext();
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPClosureExpression expression) {
        this.substitutionContext.newContext();
        return VisitDecision.CONTINUE;
    }

    @Override
    public VisitDecision preorder(DBSPType type) {
        return VisitDecision.STOP;
    }

    @Override
    public void postorder(DBSPClosureExpression expression) {
        this.substitutionContext.popContext();
    }

    @Override
    public void startVisit(IDBSPInnerNode node) {
        this.substitutionContext.clear();
        this.substitutionContext.newContext();
        this.reference.clear();
        this.freeVariablesFound = false;
        super.startVisit(node);
    }

    @Override
    public void endVisit() {
        this.substitutionContext.popContext();
        this.substitutionContext.mustBeEmpty();
        super.endVisit();
    }
}
