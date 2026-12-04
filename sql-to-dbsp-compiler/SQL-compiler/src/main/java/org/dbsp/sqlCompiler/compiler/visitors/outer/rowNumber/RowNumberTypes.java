package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPositiveOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFlatmap;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Column;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utilities;
import org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber.RowTypeValue.AbstractRowType;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Finds the ROW_NUMBER() OVER () operators that produce row numbers which are used only
 * as abstract keys for the rows.  The analysis does not change the circuit.
 *
 * <p>The analysis gives a {@link RowTypeValue} to the rows of each port: for an indexed Z-set, the
 * rows are (index, value) pairs.  Each ROW_NUMBER operator has its own {@link AbstractRowType}
 * value.  A field that holds copies of the numbers of a row number operator has the abstract value
 * of that operator.  An operator may copy such a field, and may compare it for equality with a
 * field that has the same abstract value.  With any other operation, the numbers fail to
 * typecheck.  The result is the set of row number operators whose numbers typecheck.
 *
 * <p>The analysis is conservative: for an operator without a rule, the numbers in its inputs fail
 * to typecheck. */
public class RowNumberTypes extends CircuitVisitor {
    private final FindRowNumberKeys keys;
    /** Key is a port, value is the abstract value of its rows.  A port that is not in the map
     * holds no row numbers. */
    private final Map<OutputPort, RowTypeValue> values = new HashMap<>();
    /** The abstract values of the row number operators whose numbers fail to typecheck */
    private final Set<AbstractRowType> failed = new HashSet<>();
    /** Keys computed by FindRowNumberKeys. */
    public final Map<DBSPRowNumberOperator, Column> keyColumns = new HashMap<>();

    /** @param keys The row number operators with a key column; only these operators get an
     *             abstract value */
    public RowNumberTypes(DBSPCompiler compiler, FindRowNumberKeys keys) {
        super(compiler);
        this.keys = keys;
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        this.values.clear();
        this.failed.clear();
        this.keyColumns.clear();
        return super.startVisit(node);
    }

    /** The abstract value of the rows of a port. */
    private RowTypeValue value(OutputPort port) {
        return this.values.getOrDefault(port, RowTypeValue.DontCare.INSTANCE);
    }

    /** The abstract value of the index of the rows of an indexed Z-set port. */
    private RowTypeValue indexPart(OutputPort port) {
        return this.value(port).field(0);
    }

    /** The abstract value of the value of the rows of an indexed Z-set port. */
    private RowTypeValue valuePart(OutputPort port) {
        return this.value(port).field(1);
    }

    /** An operator does an operation that the numbers in a value do not support: they fail to
     * typecheck. */
    private void fail(RowTypeValue value) {
        this.failed.addAll(value.rowNumberValues());
    }

    /** The numbers in each input of an operator fail to typecheck. */
    private void failInputs(DBSPOperator operator) {
        for (OutputPort input : operator.inputs)
            this.fail(this.value(input));
    }

    /** Gives an abstract value to the rows of the output of an operator. */
    private void setValue(DBSPSimpleOperator operator, RowTypeValue value) {
        if (!value.rowNumberValues().isEmpty())
            Utilities.putNew(this.values, operator.outputPort(), value);
    }

    /** In a recursive circuit, the numbers in each
     * column that its operators read fail to typecheck.
     * Skips the operators of the recursive circuit. */
    @Override
    public VisitDecision preorder(DBSPNestedOperator operator) {
        this.failInputs(operator);
        for (DBSPOperator inner : operator.getAllOperators())
            this.failInputs(inner);
        return VisitDecision.STOP;
    }

    /** An operator without a rule. */
    @Override
    public void postorder(DBSPOperator operator) {
        this.failInputs(operator);
    }

    /** The value that several abstract values have in common, field by field.  The numbers that
     * one of the values holds and the common value does not hold fail to typecheck. */
    private RowTypeValue commonValue(List<RowTypeValue> values) {
        RowTypeValue result = values.get(0);
        for (RowTypeValue value : values)
            result = RowTypeValue.meet(result, value);
        Set<AbstractRowType> lost = new HashSet<>();
        for (RowTypeValue value : values)
            lost.addAll(value.rowNumberValues());
        lost.removeAll(result.rowNumberValues());
        this.failed.addAll(lost);
        return result;
    }

    /** The rows of the output are rows of the inputs: the output has the abstract value that the
     * inputs have in common. */
    private void copiesRows(DBSPSimpleOperator operator) {
        this.setValue(operator, this.commonValue(Linq.map(operator.inputs, this::value)));
    }

    @Override
    public void postorder(DBSPIntegrateOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPDifferentiateOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPNegateOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPSumOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPSubtractOperator operator) {
        this.copiesRows(operator);
    }

    /** distinct implicitly compares the rows of its input for equality. */
    @Override
    public void postorder(DBSPDistinctOperator operator) {
        this.copiesRows(operator);
    }

    @Override
    public void postorder(DBSPStreamDistinctOperator operator) {
        this.copiesRows(operator);
    }

    /** The rows of the output are the values of the input. */
    @Override
    public void postorder(DBSPDeindexOperator operator) {
        this.setValue(operator, this.valuePart(operator.input()));
    }

    /** The abstract value of the result of a closure of an operator.  Adds to {@link #failed} the
     * abstract values whose numbers fail to typecheck in the closure.
     * @param parameterValues The abstract value of each parameter of the closure */
    private RowTypeValue analyzeClosure(DBSPClosureExpression closure, List<RowTypeValue> parameterValues) {
        Set<AbstractRowType> read = new HashSet<>();
        for (RowTypeValue value : parameterValues)
            read.addAll(value.rowNumberValues());
        read.removeAll(this.failed);
        if (read.isEmpty())
            // The closure reads no numbers that may still typecheck
            return RowTypeValue.DontCare.INSTANCE;
        RowNumberTypeInnerVisitor interpreter = new RowNumberTypeInnerVisitor(this.compiler());
        RowTypeValue result = interpreter.analyze(closure, parameterValues);
        this.failed.addAll(interpreter.failed);
        return result;
    }

    /** The abstract value of the result of a function whose parameter is a row of the input of the
     * operator.
     * @param function The function; null if it is not a closure */
    private RowTypeValue unaryFunction(DBSPSimpleOperator operator, @Nullable DBSPClosureExpression function) {
        if (function == null) {
            this.failInputs(operator);
            return RowTypeValue.DontCare.INSTANCE;
        }
        return this.analyzeClosure(function, List.of(this.value(operator.inputs.get(0))));
    }

    /** The rows of the output are rows of the input; the predicate reads columns. */
    @Override
    public void postorder(DBSPFilterOperator operator) {
        // The filter uses the value of the predicate
        this.fail(this.unaryFunction(operator, operator.getFunction().as(DBSPClosureExpression.class)));
        this.copiesRows(operator);
    }

    private void project(DBSPSimpleOperator operator) {
        DBSPClosureExpression function = operator.getFunction().as(DBSPClosureExpression.class);
        this.setValue(operator, this.unaryFunction(operator, function));
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.project(operator);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        this.project(operator);
    }

    /** Checks that an operator compares the index of each input only with the indexes of the other
     * inputs, which have the same abstract value.
     * @return The abstract value of the index */
    private RowTypeValue comparesIndexes(DBSPSimpleOperator operator) {
        return this.commonValue(Linq.map(operator.inputs, this::indexPart));
    }

    /** A join compares the indexes of its inputs.  The parameters of the join function are the
     * index, followed by the value of each input. */
    private void join(DBSPSimpleOperator operator) {
        List<RowTypeValue> parameterValues = new ArrayList<>();
        parameterValues.add(this.comparesIndexes(operator));
        for (OutputPort input : operator.inputs)
            parameterValues.add(this.valuePart(input));
        this.setValue(operator, this.analyzeClosure(operator.getClosureFunction(), parameterValues));
    }

    @Override
    public void postorder(DBSPJoinOperator operator) {
        this.join(operator);
    }

    @Override
    public void postorder(DBSPJoinIndexOperator operator) {
        this.join(operator);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator operator) {
        this.join(operator);
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator operator) {
        this.join(operator);
    }

    @Override
    public void postorder(DBSPLeftJoinOperator operator) {
        this.join(operator);
    }

    @Override
    public void postorder(DBSPLeftJoinIndexOperator operator) {
        this.join(operator);
    }

    /** An anti-join compares the indexes of its inputs; the rows of the output are rows of the
     * left input. */
    private void antiJoin(DBSPSimpleOperator operator) {
        this.comparesIndexes(operator);
        this.setValue(operator, this.value(operator.inputs.get(0)));
    }

    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        this.antiJoin(operator);
    }

    @Override
    public void postorder(DBSPStreamAntiJoinOperator operator) {
        this.antiJoin(operator);
    }

    /** The output index is the input index, which groups the rows; the aggregate reads the values. */
    private void aggregate(DBSPSimpleOperator operator) {
        OutputPort input = operator.inputs.get(0);
        // The constructors of some aggregate operators do not check the key type of the output
        boolean sameIndex = input.getOutputIndexedZSetType().keyType.sameType(
                operator.getOutputIndexedZSetType().keyType);
        if (!sameIndex) {
            this.failInputs(operator);
            return;
        }
        this.fail(this.valuePart(input));
        this.setValue(operator, new RowTypeValue.Tuple(
                List.of(this.indexPart(input), RowTypeValue.DontCare.INSTANCE)));
    }

    @Override
    public void postorder(DBSPAggregateOperator operator) {
        this.aggregate(operator);
    }

    @Override
    public void postorder(DBSPStreamAggregateOperator operator) {
        this.aggregate(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        this.aggregate(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        this.aggregate(operator);
    }

    /** UNNEST: the collection expression reads columns; some fields of the input pass through. */
    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        DBSPFlatmap flatmap = operator.getFunction().as(DBSPFlatmap.class);
        // The fields that pass through are fields of the rows of a Z-set
        if (flatmap == null || operator.input().outputType().is(DBSPTypeIndexedZSet.class)) {
            this.failInputs(operator);
            return;
        }
        // The operator uses the value of the collection
        this.fail(this.unaryFunction(operator, flatmap.collectionExpression));
        RowTypeValue input = this.value(operator.input());
        List<Integer> unshuffled = new ArrayList<>();
        for (int i = 0; i < flatmap.shuffle.inputLength(); i++)
            unshuffled.add(i);
        List<RowTypeValue> fields = new ArrayList<>();
        for (int read : flatmap.shuffle.shuffle(unshuffled)) {
            // The first fields of the unshuffled row are the input fields that pass through
            if (read < flatmap.passthroughIndexes.size())
                fields.add(input.field(flatmap.passthroughIndexes.get(read)));
            else
                fields.add(RowTypeValue.DontCare.INSTANCE);
        }
        this.setValue(operator, new RowTypeValue.Tuple(fields));
    }

    /** The index holds the partitions.  The numbering sorts the rows by their values.  The output
     * producer receives (number, input value) and returns the output value.  The number of a row
     * number operator with a key column has the abstract value of the operator. */
    @Override
    public void postorder(DBSPRowNumberOperator operator) {
        RowTypeValue inputValue = this.valuePart(operator.input());
        this.fail(inputValue);
        RowTypeValue outputValue = RowTypeValue.DontCare.INSTANCE;
        if (this.keys.keyColumns.containsKey(operator))
            outputValue = this.analyzeClosure(
                    operator.outputProducer, List.of(new AbstractRowType(operator), inputValue));
        // The constructor gives the output the key type of the input
        this.setValue(operator, new RowTypeValue.Tuple(List.of(this.indexPart(operator.input()), outputValue)));
    }

    @Override
    public void endVisit() {
        for (var entry : this.keys.keyColumns.entrySet()) {
            DBSPRowNumberOperator operator = entry.getKey();
            if (this.failed.contains(new AbstractRowType(operator)))
                continue;
            Logger.INSTANCE.belowLevel(this, 1)
                    .appendSupplier(operator::getIdString)
                    .append(" numbers are abstract; column ")
                    .appendSupplier(() -> entry.getValue().toString())
                    .append(" of the input is a key")
                    .newline();
            this.keyColumns.put(operator, entry.getValue());
        }
        super.endVisit();
    }
}
