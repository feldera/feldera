package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinIndexOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;

public class StarJoinSnapshotTests {
    /** The changes of a constant collection */
    private static OutputPort input(DBSPCircuit circuit, DBSPTypeIndexedZSet type) {
        var value = new DBSPIndexedZSetExpression(CalciteObject.EMPTY, type);
        var op = new DBSPConstantOperator(CalciteEmptyRel.INSTANCE, value);
        circuit.addOperator(op);
        var changes = new DBSPDifferentiateOperator(CalciteEmptyRel.INSTANCE, op.outputPort());
        circuit.addOperator(changes);
        return changes.outputPort();
    }

    /** Keep the key and build a pair of the two input values. */
    private static OutputPort indexedJoin(DBSPCircuit circuit, OutputPort left, OutputPort right) {
        var keyType = left.getOutputIndexedZSetType().keyType;
        var key = keyType.ref().var();
        var l = left.getOutputIndexedZSetType().elementType.ref().var();
        var r = right.getOutputIndexedZSetType().elementType.ref().var();
        var value = new DBSPTupleExpression(l.deref(), r.deref());
        var function = new DBSPRawTupleExpression(key.deref(), value).closure(key, l, r);
        var type = new DBSPTypeIndexedZSet(CalciteObject.EMPTY, keyType, value.getType());
        var op = new DBSPJoinIndexOperator(CalciteEmptyRel.INSTANCE, type, function, left, right, false);
        circuit.addOperator(op);
        return op.outputPort();
    }

    @Test
    public void indexedJoinTreeReadsLeaves() {
        var compiler = new DBSPCompiler(new CompilerOptions());
        var circuit = new DBSPCircuit(new ProgramMetadata(), false);
        var integer = DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT32, false);
        var type = new DBSPTypeIndexedZSet(CalciteObject.EMPTY, integer, integer);
        var a = input(circuit, type);
        var b = input(circuit, type);
        var c = input(circuit, type);
        var root = indexedJoin(circuit, a, indexedJoin(circuit, b, c));
        var consumer = new DBSPIntegrateOperator(CalciteEmptyRel.INSTANCE, root);
        circuit.addOperator(consumer);

        var rewritten = new CreateStarJoins(compiler).apply(circuit);
        // The star join reads and produces changes, as the joins it replaces do
        var star = Utilities.last(rewritten.allOperators).to(DBSPIntegrateOperator.class).input()
                .to(DBSPStarJoinIndexOperator.class);
        Assert.assertTrue(root.outputType().sameType(star.outputType()));
        Assert.assertEquals(List.of(a, b, c), star.inputs);
    }
}
