package org.dbsp.sqlCompiler.circuit.operator;

/** Interface implemented by all operators which contain one or more integrators.
 * {@link IHasInputIntegrator} and {@link IHasPostIntegrator} describe an integrator of an input
 * stream or of the output stream; an integrator of a stream inside the operator has only this
 * interface. */
public interface IContainsIntegrator extends IStateful {}
