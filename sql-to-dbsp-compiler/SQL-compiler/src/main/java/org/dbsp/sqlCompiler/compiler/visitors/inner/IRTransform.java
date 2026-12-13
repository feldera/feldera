package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.util.ICastable;

import java.util.function.Function;

/** A function that transforms an InnerNode into another one. */
public interface IRTransform extends Function<IDBSPInnerNode, IDBSPInnerNode>, ICastable {
    /** The top-level circuit, which holds all the declarations.  The visit of a circuit sets it
     * once, before the first node. */
    void setCircuitContext(DBSPCircuit circuit);
    /** The operator containing the inner node that is being transformed */
    void setOperatorContext(DBSPOperator operator);

    /** Drop the private state of the transform, including the circuit and operator contexts */
    default void drop() {}

    /** Name of the transformation */
    default String getName() {
        return this.getClass().getSimpleName();
    }
}
