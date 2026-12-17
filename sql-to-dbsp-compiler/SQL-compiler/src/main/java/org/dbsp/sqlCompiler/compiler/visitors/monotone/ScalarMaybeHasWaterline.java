package org.dbsp.sqlCompiler.compiler.visitors.monotone;

import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.util.Utilities;

/** Base class of the scalar types with waterline information */
public abstract class ScalarMaybeHasWaterline
        extends BaseMaybeHasWaterline {
    final DBSPType type;

    // "Scalar" types include Vec and Map.

    protected ScalarMaybeHasWaterline(DBSPType type) {
        super();
        Utilities.enforce(!type.is(DBSPTypeTupleBase.class), () -> "Type should have been scalar " + type);
        this.type = type;
    }

    @Override
    public DBSPType getType() {
        return this.type;
    }

    /** Copy the waterline information of the current type */
    public abstract IMaybeHasWaterline copyWaterline(DBSPType type);
}
