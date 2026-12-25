package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.ir.IDBSPDeclaration;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyMethodExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPArrayExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBorrowExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCloneExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPConstructorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDerefExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPEnumValue;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPGeoPointConstructor;
import org.dbsp.sqlCompiler.ir.expression.DBSPHandleErrorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLazyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPLetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPMapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPQualifyTypeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPQuestionExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPSomeExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnwrapExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariantExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.statement.DBSPLetStatement;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;

import javax.annotation.Nullable;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Builds a list with all expressions that are "constant".
 * A variable is considered constant if a let binds it to a constant value. */
public class ConstantExpressions extends InnerVisitor {
    final HashSet<Long> constants;
    /** The declarations of the variables holding constant values */
    final Set<IDBSPDeclaration> constantVariables;
    /** Finds the declaration of each variable */
    final ResolveReferences resolver;

    public ConstantExpressions(DBSPCompiler compiler) {
        super(compiler);
        this.constants = new HashSet<>();
        this.constantVariables = new HashSet<>();
        this.resolver = new ResolveReferences(compiler, true);
    }

    @Override
    public void startVisit(IDBSPInnerNode node) {
        this.resolver.apply(node);
        super.startVisit(node);
    }

    public boolean isConstant(DBSPExpression expression) {
        return this.constants.contains(expression.id);
    }

    boolean allConstant(DBSPExpression... expressions) {
        for (var e: expressions)
            if (!this.isConstant(e))
                return false;
        return true;
    }

    /** True if 'expression' is constant; a null field describes a NULL value, which is constant */
    boolean isNullOrConstant(@Nullable DBSPExpression expression) {
        return expression == null || this.isConstant(expression);
    }

    /** True if all elements of a collection are constant; a null list describes a NULL collection */
    boolean allConstant(@Nullable List<DBSPExpression> elements) {
        return elements == null || Linq.all(elements, this::isConstant);
    }

    void setConstant(DBSPExpression expression) {
        Logger.INSTANCE.belowLevel(this, 1)
                .appendSupplier(expression::toString)
                .append(" is constant")
                .newline();
        this.constants.add(expression.getId());
    }

    @Override
    public void postorder(DBSPLiteral literal) {
        this.setConstant(literal);
    }

    @Override
    public void postorder(DBSPVariablePath variable) {
        IDBSPDeclaration declaration = this.resolver.reference.get(variable);
        if (declaration != null && this.constantVariables.contains(declaration))
            this.setConstant(variable);
    }

    @Override
    public VisitDecision preorder(DBSPLetExpression expression) {
        expression.initializer.accept(this);
        // The consumer reads the variable
        if (this.isConstant(expression.initializer))
            this.constantVariables.add(expression);
        expression.consumer.accept(this);
        if (this.allConstant(expression.initializer, expression.consumer))
            this.setConstant(expression);
        return VisitDecision.STOP;
    }

    @Override
    public void postorder(DBSPLetStatement statement) {
        if (statement.initializer != null && !statement.mutable && this.isConstant(statement.initializer))
            this.constantVariables.add(statement);
    }

    @Override
    public void postorder(DBSPLazyExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPFieldExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPUnaryExpression expression) {
        if (this.isConstant(expression.source))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPIsNullExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPQuestionExpression expression) {
        if (this.isConstant(expression.source))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPSomeExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPQualifyTypeExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPHandleErrorExpression expression) {
        if (this.isConstant(expression.source))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPPathExpression expression) {
        this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPUnwrapExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPBinaryExpression expression) {
        if (this.isConstant(expression.left) && this.isConstant(expression.right))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPApplyMethodExpression expression) {
        if (this.isConstant(expression.self) && this.allConstant(expression.arguments))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPApplyExpression expression) {
        if (this.allConstant(expression.arguments))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPBaseTupleExpression expression) {
        if (expression.fields == null || this.allConstant(expression.fields))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPClosureExpression expression) {
        ResolveReferences resolve = new ResolveReferences(this.compiler, true);
        resolve.apply(expression);
        if (Linq.all(resolve.freeVariables, this::isConstant))
            this.setConstant(expression);
    }

    @Override
    public VisitDecision preorder(DBSPType type) {
        return VisitDecision.STOP;
    }

    @Override
    public void postorder(DBSPCloneExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPBorrowExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPDerefExpression expression) {
        if (this.isConstant(expression.expression))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPEnumValue expression) {
        this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPCastExpression expression) {
        if (this.isConstant(expression.source))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPArrayExpression expression) {
        if (expression.getElementType().code == DBSPTypeCode.ANY) {
            throw new CompilationError("Could not infer a type for array elements; " +
                    "please specify it using CAST(array AS X ARRAY)", expression.getNode());
        }
        if (this.allConstant(expression.data))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPMapExpression expression) {
        if (this.allConstant(expression.keys) && this.allConstant(expression.values))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPConstructorExpression expression) {
        if (this.isConstant(expression.function) && this.allConstant(expression.arguments))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPGeoPointConstructor expression) {
        if (this.isNullOrConstant(expression.left) && this.isNullOrConstant(expression.right))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPVariantExpression expression) {
        if (this.isNullOrConstant(expression.value))
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPIfExpression expression) {
        if (this.isConstant(expression.condition) &&
                this.isConstant(expression.positive) &&
                (expression.negative == null || this.isConstant(expression.negative))) {
            this.setConstant(expression);
        }
    }

    @Override
    public void postorder(DBSPZSetExpression expression) {
        if (expression.isConstant())
            this.setConstant(expression);
    }

    @Override
    public void postorder(DBSPIndexedZSetExpression expression) {
        if (expression.isConstant())
            this.setConstant(expression);
    }
}
