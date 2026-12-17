package org.dbsp.sqlCompiler.circuit.annotation;

import com.fasterxml.jackson.databind.JsonNode;

/** This annotation indicates that a DBSPOperator has an output that always has a waterline.
 * This is intended to mark the part of the circuit that derives from the NOW table. */
public class AlwaysHasWaterline extends Annotation {
    private AlwaysHasWaterline() {}

    public static final AlwaysHasWaterline INSTANCE = new AlwaysHasWaterline();

    public static AlwaysHasWaterline fromJson(JsonNode unused) {
        return INSTANCE;
    }
}
