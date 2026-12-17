package org.dbsp.sqlCompiler.circuit.operator;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;

/** Interface implemented by operators that perform garbage collection.
 * A GC operator prunes the integral of the stream {@link #data}.  The runtime keeps one
 * integral for each stream, and each operator that integrates the stream reads that integral.
 * A GC operator may thus remove a row only when none of these operators reads the row again;
 * see the invariants in
 * {@link org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.WaterlineAnalyzer}. */
public interface IGCOperator extends IDBSPOuterNode {
    DBSPSimpleOperator asOperator();

    /** The input followed by the integral that the operator garbage collects. */
    OutputPort data();

    /** True if the operator garbage collects the integral after {@code source}. */
    default boolean garbageCollects(OutputPort source) {
        return this.data().equals(source);
    }
}
