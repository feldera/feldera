package org.dbsp.sqlCompiler.compiler.ir;

import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeISize;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.junit.Assert;
import org.junit.Test;

/** Tests for {@link DBSPType#sameTypeIgnoringNullability}. */
public class SameTypeTests {
    @Test
    public void ignoringNullability() {
        DBSPType bigint = DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT64, true);
        Assert.assertTrue(bigint.sameTypeIgnoringNullability(bigint.withMayBeNull(false)));
        // isize has no nullable version
        Assert.assertFalse(DBSPTypeISize.INSTANCE.sameTypeIgnoringNullability(bigint));
        Assert.assertFalse(bigint.sameTypeIgnoringNullability(DBSPTypeISize.INSTANCE));
    }
}
