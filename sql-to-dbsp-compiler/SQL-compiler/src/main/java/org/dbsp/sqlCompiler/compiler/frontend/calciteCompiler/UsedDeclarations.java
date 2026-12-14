package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.dbsp.sqlCompiler.compiler.IErrorReporter;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.ExternalFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlUserDefinedAggregationFunction;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Tracks the uses of user-defined functions, aggregates, and types, and warns for each
 * one that no CREATE VIEW or CREATE TABLE statement uses, directly or through other declarations. */
public class UsedDeclarations {
    /** Name of the warning; silenced by {@code SET FELDERA_IGNORE_WARNING_UNUSED_DECLARATION = ON} */
    public static final String WARNING = "Unused declaration";

    /** The statement that declares a user-defined object */
    public enum DeclarationKind {
        FUNCTION("Function"),
        AGGREGATE("Aggregate"),
        TYPE("Type");

        /** The word that the warning uses */
        final String text;

        DeclarationKind(String text) {
            this.text = text;
        }
    }

    /** A CREATE FUNCTION, CREATE AGGREGATE, or CREATE TYPE statement */
    public static final class Declaration {
        final DeclarationKind kind;
        final ProgramIdentifier name;
        final SourcePositionRange position;
        /** Declarations that this declaration uses */
        final Set<Declaration> uses = new HashSet<>();

        Declaration(DeclarationKind kind, SqlIdentifier name) {
            this.kind = kind;
            this.name = ProgramIdentifier.fromSqlId(name);
            this.position = new SourcePositionRange(name.getParserPosition());
        }
    }

    /** Defined declarations in source order */
    private final List<Declaration> declarations = new ArrayList<>();
    /** Key: the operator of a user-defined function, an {@link ExternalFunction},
     * or of a user-defined aggregate, a {@link SqlUserDefinedAggregationFunction};
     * value: its declaration */
    private final Map<SqlOperator, Declaration> operators = new HashMap<>();
    /** Key: name of a user-defined type; value: its declaration */
    private final Map<ProgramIdentifier, Declaration> types = new HashMap<>();
    /** Declarations that a CREATE VIEW or CREATE TABLE statement uses.
     * In {@code CREATE FUNCTION f(x INT) RETURNS INT AS g(x); CREATE VIEW V AS SELECT f(x) FROM T;}
     * the query that defines V calls f directly, and calls g only through f, so g is not in this set. */
    private final Set<Declaration> directlyUsed = new HashSet<>();
    /** The declaration that the compiler compiles; null for other statements.
     * Currently declarations cannot be nested, so there is at most one. */
    @Nullable
    private Declaration currentDeclaration = null;

    /** Makes a declaration the current declaration until {@link #end} is called */
    public Declaration start(DeclarationKind kind, SqlIdentifier name) {
        Utilities.enforce(this.currentDeclaration == null);
        this.currentDeclaration = new Declaration(kind, name);
        return this.currentDeclaration;
    }

    /** Ends the current declaration */
    public void end() {
        this.currentDeclaration = null;
    }

    /** Defines the user-defined function or aggregate 'operator';
     * the calls of 'operator' that follow are uses of 'declaration' */
    public void defineOperator(SqlOperator operator, Declaration declaration) {
        this.declarations.add(declaration);
        Utilities.putNew(this.operators, operator, declaration);
    }

    /** Defines a user-defined type; the mentions of its name that follow are uses of 'declaration' */
    public void defineType(Declaration declaration) {
        this.declarations.add(declaration);
        Utilities.putNew(this.types, declaration.name, declaration);
    }

    void use(@Nullable Declaration declaration) {
        if (declaration == null)
            return;
        if (this.currentDeclaration == null)
            this.directlyUsed.add(declaration);
        else if (declaration != this.currentDeclaration)
            this.currentDeclaration.uses.add(declaration);
    }

    /** Records a use of the user-defined type 'name' */
    public void useType(ProgramIdentifier name) {
        this.use(this.types.get(name));
    }

    /** Records the calls of user-defined functions and aggregates in a validated statement */
    public SqlBasicVisitor<Void> recordCalls() {
        return new SqlBasicVisitor<>() {
            @Override
            public Void visit(SqlCall call) {
                UsedDeclarations.this.use(UsedDeclarations.this.operators.get(call.getOperator()));
                return super.visit(call);
            }
        };
    }

    /** Warns for each declaration that no CREATE VIEW or CREATE TABLE statement uses,
     * directly or through other declarations */
    public void report(IErrorReporter reporter) {
        Set<Declaration> used = new HashSet<>(this.directlyUsed);
        List<Declaration> pending = new ArrayList<>(this.directlyUsed);
        while (!pending.isEmpty()) {
            for (Declaration declaration : Utilities.removeLast(pending).uses)
                if (used.add(declaration))
                    pending.add(declaration);
        }
        for (Declaration declaration : this.declarations) {
            if (!used.contains(declaration))
                reporter.reportWarning(declaration.position, WARNING,
                        declaration.kind.text + " " + declaration.name.singleQuote() + " is not used");
        }
    }
}
