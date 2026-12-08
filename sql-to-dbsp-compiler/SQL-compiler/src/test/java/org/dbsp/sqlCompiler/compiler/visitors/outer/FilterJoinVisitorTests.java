package org.dbsp.sqlCompiler.compiler.visitors.outer;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.visitors.inner.CanonicalForm;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIndexedZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPI32Literal;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.DBSPTypeCode;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeInteger;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

public class FilterJoinVisitorTests {
    private static final DBSPType INT = DBSPTypeInteger.getType(CalciteObject.EMPTY, DBSPTypeCode.INT32, false);

    /** The changes of a constant collection indexed by an integer */
    private static OutputPort input(DBSPCircuit circuit) {
        var type = new DBSPTypeIndexedZSet(CalciteObject.EMPTY, INT, INT);
        var constant = new DBSPConstantOperator(CalciteEmptyRel.INSTANCE,
                new DBSPIndexedZSetExpression(CalciteObject.EMPTY, type));
        circuit.addOperator(constant);
        var changes = new DBSPDifferentiateOperator(CalciteEmptyRel.INSTANCE, constant.outputPort());
        circuit.addOperator(changes);
        return changes.outputPort();
    }

    /** {@code |t| (*t).0 opcode value} */
    private static DBSPClosureExpression compareFirstField(DBSPType rowType, DBSPOpcode opcode, int value) {
        DBSPVariablePath t = rowType.ref().var();
        return new DBSPBinaryExpression(CalciteObject.EMPTY, DBSPTypeBool.create(false), opcode,
                t.deref().field(0), new DBSPI32Literal(value)).closure(t);
    }

    @Test
    public void filterAfterJoinFilterMap() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), false);
        OutputPort left = input(circuit);
        OutputPort right = input(circuit);
        DBSPVariablePath k = INT.ref().var();
        DBSPVariablePath l = INT.ref().var();
        DBSPVariablePath r = INT.ref().var();
        // |k, l, r| Tup2::new(*l, *r)
        DBSPClosureExpression function = new DBSPTupleExpression(l.deref(), r.deref()).closure(k, l, r);
        DBSPType row = function.getResultType();
        // |t| Tup1::new((*t).1)
        DBSPVariablePath t = row.ref().var();
        DBSPClosureExpression map = new DBSPTupleExpression(t.deref().field(1)).closure(t);
        DBSPType output = map.getResultType();
        var join = new DBSPJoinFilterMapOperator(CalciteEmptyRel.INSTANCE, new DBSPTypeZSet(output), function,
                compareFirstField(row, DBSPOpcode.GT, 0), map, left, right, false);
        circuit.addOperator(join);
        var filter = new DBSPFilterOperator(CalciteEmptyRel.INSTANCE,
                compareFirstField(output, DBSPOpcode.LT, 10), join.outputPort());
        circuit.addOperator(filter);
        circuit.addOperator(new DBSPIntegrateOperator(CalciteEmptyRel.INSTANCE, filter.outputPort()));

        Graph graph = new Graph(compiler);
        graph.apply(circuit);
        DBSPCircuit result = new FilterJoinVisitor(compiler, graph.getGraphs()).apply(circuit);
        // The filter after the join becomes part of the filter of the join, composed with the map
        var fused = Utilities.last(result.allOperators).to(DBSPIntegrateOperator.class).input().node()
                .to(DBSPJoinFilterMapOperator.class);
        Assert.assertSame(map, fused.map);
        Assert.assertEquals("""
                (|p0: &Tup2<i32, i32>|
                ((((*p0).0) > 0) && (((*p0).1) < 10)))""",
                new CanonicalForm(compiler).apply(fused.filter).toString());
    }
}
