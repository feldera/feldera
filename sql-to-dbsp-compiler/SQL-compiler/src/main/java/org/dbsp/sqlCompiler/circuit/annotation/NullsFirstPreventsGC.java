package org.dbsp.sqlCompiler.circuit.annotation;

import com.fasterxml.jackson.databind.JsonNode;

/** Annotation on a LAG operator whose first ORDER BY column is ascending and has a waterline,
 * which would bound the state of the operator if the column did not sort NULL values first. */
public class NullsFirstPreventsGC extends Annotation {
    private NullsFirstPreventsGC() {}

    public static final NullsFirstPreventsGC INSTANCE = new NullsFirstPreventsGC();

    public static NullsFirstPreventsGC fromJson(JsonNode unused) {
        return INSTANCE;
    }
}
