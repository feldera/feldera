package org.dbsp.sqlCompiler.compiler.sql.tools;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.backend.rust.ToRustVisitor;
import org.dbsp.sqlCompiler.compiler.backend.rust.multi.ProjectDeclarations;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitTransform;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitPostfix;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.MultisetAnalysis;
import org.dbsp.util.IndentStreamBuilder;

/**
 * Helper class for testing.  Holds together
 * - the compiler that is used to compile a program,
 * - the circuit */
public class CompilerCircuit {
    public final DBSPCompiler compiler;
    // May be mutated by some JSON deserialization tests
    DBSPCircuit circuit;
    /** The circuit that the Gen-2 engine runs: {@link #circuit} lowered when the test runs on
     * the engine, otherwise {@link #circuit}. */
    DBSPCircuit gen2Circuit;

    public CompilerCircuit(DBSPCompiler compiler) {
        this.compiler = compiler;
        Gen2Runner.Compiled compiled = BaseSQLTests.compile(compiler);
        this.circuit = compiled.inspected();
        this.gen2Circuit = compiled.engine();
    }

    public void showErrors() {
        this.compiler.messages.show(System.err);
        this.compiler.messages.clear();
    }

    public void visit(CircuitVisitor visitor) {
        visitor.apply(this.circuit);
    }

    public void visit(CircuitTransform visitor) {
        visitor.apply(this.circuit);
    }

    public DBSPCircuit getCircuit() {
        return this.circuit;
    }

    public String getRustSources() {
        IndentStreamBuilder builder = new IndentStreamBuilder();
        MultisetAnalysis multisets = new MultisetAnalysis(this.compiler);
        multisets.apply(this.getCircuit());
        ToRustVisitor visitor = new ToRustVisitor(
                this.compiler, builder, this.getCircuit().getMetadata(),
                new ProjectDeclarations(), new CircuitPostfix(this.compiler), multisets);
        visitor.apply(this.getCircuit());
        return builder.toString();
    }
}
