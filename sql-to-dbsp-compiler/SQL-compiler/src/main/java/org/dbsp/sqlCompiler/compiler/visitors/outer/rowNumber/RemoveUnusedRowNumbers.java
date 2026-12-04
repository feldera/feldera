package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.unusedFields.FindUsedFields;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;

/** Replaces each row number operator whose output producer does not read the number by a
 * map_index operator that applies the output producer to each row.  Each row of the input gives
 * one row of the output, and the output rows do not depend on the order of the rows. */
public class RemoveUnusedRowNumbers extends CircuitCloneVisitor {
    public RemoveUnusedRowNumbers(DBSPCompiler compiler) {
        super(compiler, false);
    }

    /** A map_index operator that applies the output producer of a row number operator to each row
     * of its input, with {@code number} as the number of the row.
     * @param row    A variable for a row of the input: (index, value)
     * @param number The number of the row; an expression of {@code row}
     * @param input  The input of the map_index operator */
    static DBSPMapIndexOperator mapIndex(DBSPCompiler compiler, DBSPRowNumberOperator operator,
                                         DBSPVariablePath row, DBSPExpression number, OutputPort input) {
        // The output producer receives (number, input value) and returns the output value
        DBSPExpression value = operator.outputProducer.call(number, row.field(1));
        DBSPExpression index = row.field(0).deref().applyCloneIfNeeded();
        DBSPExpression function = new DBSPRawTupleExpression(index, value).closure(row).reduce(compiler);
        return new DBSPMapIndexOperator(operator.getRelNode(), function.to(DBSPClosureExpression.class), input);
    }

    @Override
    public void postorder(DBSPRowNumberOperator operator) {
        DBSPClosureExpression producer = operator.outputProducer;
        // The output producer receives (number, input value)
        DBSPParameter number = producer.parameters[0];
        boolean readsNumber = !new FindUsedFields(this.compiler()).findUsedFields(producer).get(number).isEmpty();
        if (readsNumber) {
            super.postorder(operator);
            return;
        }
        DBSPVariablePath row = operator.input().getOutputIndexedZSetType().getKVRefType().var();
        // The output producer does not read the number, so any value can stand for it
        this.map(operator, mapIndex(this.compiler(), operator, row,
                number.getType().defaultValue(), this.mapped(operator.input())));
    }
}
