package org.dbsp.sqlCompiler.circuit.operator;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDate;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.HashString;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

/** A copy of an operator that garbage-collects a trace keeps the operator's persistent id, which
 * the passes that run after the ids are assigned, such as the Gen-2 lowering, check. */
public class IntegrateTraceRetainOperatorTests {
    /** The operators under test do not check the type of their function. */
    private static final DBSPClosureExpression RETAIN = new DBSPBoolLiteral(true).closure();

    /** A stream of an indexed Z-set; the operators under test do not check the type of their control. */
    private static OutputPort stream() {
        DBSPTypeIndexedZSet type = new DBSPTypeIndexedZSet(
                CalciteObject.EMPTY, DBSPTypeDate.INSTANCE, DBSPTypeTuple.EMPTY);
        return new DBSPConstantOperator(CalciteEmptyRel.INSTANCE,
                new DBSPIndexedZSetExpression(CalciteObject.EMPTY, type)).outputPort();
    }

    /** Gives 'operator' a persistent id, copies it with a new data input, and checks that the
     * copy has the same persistent id.
     * @param operator An operator whose inputs are its data and its control. */
    private static void assertCopyKeepsPersistentId(DBSPSimpleOperator operator) {
        HashString id = new HashString("retain");
        operator.addAnnotation(new OperatorHash(id, true), DBSPSimpleOperator.class);
        DBSPOperator copy = operator.with(operator.function, operator.outputType,
                List.of(stream(), operator.inputs.get(1)), false);
        Assert.assertNotSame(operator, copy);
        Assert.assertEquals(id, OperatorHash.getHash(copy, true));
    }

    @Test
    public void retainKeysCopyKeepsPersistentId() {
        assertCopyKeepsPersistentId(new DBSPIntegrateTraceRetainKeysOperator(
                CalciteEmptyRel.INSTANCE, RETAIN, stream(), stream(), false));
    }

    @Test
    public void retainValuesCopyKeepsPersistentId() {
        assertCopyKeepsPersistentId(new DBSPIntegrateTraceRetainValuesOperator(
                CalciteEmptyRel.INSTANCE, RETAIN, stream(), stream()));
    }

    @Test
    public void retainNValuesCopyKeepsPersistentId() {
        assertCopyKeepsPersistentId(new DBSPIntegrateTraceRetainNValuesOperator(
                CalciteEmptyRel.INSTANCE, RETAIN, stream(), stream(), 1,
                DBSPIntegrateTraceRetainNValuesOperator.WhichN.LastN));
    }
}
