package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;

/** Checks whether a part of a closure reads a parameter of the closure. */
public class ReadsParameter extends InnerVisitor {
    final ReferenceMap references;
    final DBSPParameter parameter;
    boolean found = false;

    /** @param references The declaration of each variable of the closure.
     * @param parameter  A parameter of the closure. */
    public ReadsParameter(DBSPCompiler compiler, ReferenceMap references, DBSPParameter parameter) {
        super(compiler);
        this.references = references;
        this.parameter = parameter;
    }

    @Override
    public VisitDecision preorder(DBSPType type) {
        return VisitDecision.STOP;
    }

    @Override
    public VisitDecision preorder(DBSPVariablePath var) {
        if (this.references.get(var) == this.parameter)
            this.found = true;
        return VisitDecision.STOP;
    }

    /** True if {@code expression} reads the parameter.
     * @param expression A part of the closure. */
    public boolean check(DBSPExpression expression) {
        this.found = false;
        this.apply(expression);
        return this.found;
    }
}
