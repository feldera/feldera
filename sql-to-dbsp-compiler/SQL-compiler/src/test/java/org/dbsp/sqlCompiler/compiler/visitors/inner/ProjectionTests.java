package org.dbsp.sqlCompiler.compiler.visitors.inner;

import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.dbsp.sqlCompiler.compiler.sql.tools.ExpressionBuilder;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/** Tests for {@link Projection}. */
public class ProjectionTests extends BaseSQLTests {
    final ExpressionBuilder b = new ExpressionBuilder();

    Projection analyze(DBSPExpression body, DBSPVariablePath parameter) {
        Projection projection = new Projection(this.testCompiler());
        projection.apply(body.closure(parameter));
        return projection;
    }

    /** A function that copies its parameter is a projection on all the fields */
    @Test
    public void copyOfRow() {
        DBSPTypeTuple row = b.tup(b.i32(), b.i32n());
        DBSPVariablePath t = b.refVar(row);
        for (DBSPExpression body : List.of(t.deref(), t.deref().applyClone())) {
            Projection projection = this.analyze(body, t);
            Assert.assertTrue(projection.isProjection);
            Assert.assertTrue(projection.hasIoMap());
            Assert.assertEquals(List.of(0, 1), projection.getIoMap().getFieldsOfInput(0));
        }
    }

    /** A copy of a nullable row has no field map: a NULL row has no fields */
    @Test
    public void copyOfNullableRow() {
        DBSPVariablePath t = b.refVar(b.tup(b.i32(), b.i32n()).withMayBeNull(true));
        Assert.assertFalse(this.analyze(t.deref().applyClone(), t).hasIoMap());
    }
}
