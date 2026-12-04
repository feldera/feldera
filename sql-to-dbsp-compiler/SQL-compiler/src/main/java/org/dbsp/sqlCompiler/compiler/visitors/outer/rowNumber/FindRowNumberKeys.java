package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.KeyAnalysis;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.KeyColumns;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullColumns;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Column;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Part;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.HashMap;
import java.util.Map;

/** Finds the ROW_NUMBER() OVER () operators whose input collection has a column that is a key,
 * which cannot be NULL, and that has the type of the numbers (BIGINT).  The analysis does not
 * change the circuit. */
public class FindRowNumberKeys extends CircuitVisitor {
    private final KeyAnalysis keys;
    private final NonNullColumns nonNull;
    /** The result of the analysis is built here.
     * Key is a row number operator without partitions, value is a column of the input collection
     * of the operator that is a key, that never holds NULL, and with type BIGINT */
    public final Map<DBSPRowNumberOperator, Column> keyColumns = new HashMap<>();

    /** @param keys    The key analysis of the circuit
     *  @param nonNull The NonNullColumns analysis of the circuit */
    public FindRowNumberKeys(DBSPCompiler compiler, KeyAnalysis keys, NonNullColumns nonNull) {
        super(compiler);
        this.keys = keys;
        this.nonNull = nonNull;
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        this.keyColumns.clear();
        return super.startVisit(node);
    }

    /** A column of the input collection that is a key, that has the type of the number, and is
     * never NULL.  The collection has no partitions, so the key is a value column. */
    @Nullable
    private Column keyColumn(DBSPRowNumberOperator operator) {
        OutputPort input = operator.input();
        DBSPType numberType = operator.outputProducer.parameters[0].getType();
        DBSPTypeTupleBase values = input.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        for (KeyColumns key : this.keys.getKeys(input).keys) {
            if (key.size() != 1)
                continue;
            for (Column column : key.sets().first().columns()) {
                // The index of the input is empty, so a key column is a value column
                Utilities.enforce(column.part() == Part.VALUE && column.field() < values.size());
                boolean sameType = values.getFieldType(column.field()).sameTypeIgnoringNullability(numberType);
                if (sameType && this.nonNull.neverNull(input, column))
                    return column;
            }
        }
        return null;
    }

    /** {@link RowNumberTypes} does not analyze the operators of a recursive circuit. */
    @Override
    public VisitDecision preorder(DBSPNestedOperator operator) {
        return VisitDecision.STOP;
    }

    /** True if the operator numbers the rows without partitions: ROW_NUMBER() OVER (). */
    static boolean withoutPartitions(DBSPRowNumberOperator operator) {
        return operator.input().getOutputIndexedZSetType().getKeyTypeTuple().size() == 0;
    }

    @Override
    public void postorder(DBSPRowNumberOperator operator) {
        if (!withoutPartitions(operator))
            return;
        Column key = this.keyColumn(operator);
        if (key != null)
            this.keyColumns.put(operator, key);
    }
}
