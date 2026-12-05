package org.dbsp.sqlCompiler.circuit.operator;

/** Interface implemented by operators that integrate an input: the integrator is the first
 * operator on the input and holds the collection the operator reads there.  A GC operator on
 * the input stream prunes the integrator, and the operators that integrate the same stream
 * share it.  An operator may keep other integrators besides, as the rolling aggregate with a
 * waterline does for the tree it builds over its input. */
public interface IHasInputIntegrator extends IContainsIntegrator {
    /** True if the operator keeps an integrator of the collection it reads on this input.
     * @param inputIndex  Input of the operator. */
    default boolean hasInputIntegrator(int inputIndex) {
        return true;
    }

    /** True if the operator garbage collects the integrator of this input with a bound of its
     * own; i.e., the integrator is not a full copy of the input.
     * @param inputIndex  Input of the operator. */
    default boolean garbageCollectsInput(int inputIndex) {
        return false;
    }
}
