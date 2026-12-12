package org.dbsp.sqlCompiler.compiler.visitors.outer.keys;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessRetainKeysOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperatorBase;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConcreteAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFlatMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPHopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLagOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLeftJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPartitionedRollingAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPositiveOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPPrimitiveAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRankOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStarJoinFilterMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullExpressions.Tuple;
import org.dbsp.sqlCompiler.compiler.visitors.outer.keys.NonNullExpressions.Value;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.IDBSPOuterNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFlatmap;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Column;
import org.dbsp.sqlCompiler.ir.type.CollectionShape.Part;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Finds, for each output port, the columns of nullable type that never hold NULL.
 * The analysis is conservative: "may be NULL" is always a safe answer. */
public class NonNullColumns extends CircuitVisitor {
    /** Key is a port, value is the abstract value of its rows */
    final Map<OutputPort, Value> rows = new HashMap<>();
    /** Key is a closure of an operator, value is the abstract values of its parameters */
    final Map<DBSPClosureExpression, List<Value>> parameters = new HashMap<>();

    public NonNullColumns(DBSPCompiler compiler) {
        super(compiler);
    }

    @Override
    public Token startVisit(IDBSPOuterNode node) {
        this.rows.clear();
        this.parameters.clear();
        return super.startVisit(node);
    }

    /** The abstract value of an (index, value) pair. */
    private static Tuple pair(Value index, Value value) {
        return new Tuple(true, List.of(index, value));
    }

    /** The abstract value of the rows of a port, from its type: an (index, value) pair for an indexed Z-set. */
    private static Value typeValue(OutputPort port) {
        DBSPType type = port.outputType();
        if (type.is(DBSPTypeZSet.class))
            return NonNullExpressions.fromType(type.to(DBSPTypeZSet.class).elementType);
        if (type.is(DBSPTypeIndexedZSet.class)) {
            DBSPTypeIndexedZSet indexed = type.to(DBSPTypeIndexedZSet.class);
            return pair(NonNullExpressions.fromType(indexed.keyType), NonNullExpressions.fromType(indexed.elementType));
        }
        return NonNullExpressions.fromType(type);
    }

    /** The abstract value of the rows of a port: an (index, value) pair for an indexed Z-set. */
    public Value rowValue(OutputPort port) {
        Value value = this.rows.get(port);
        return value != null ? value : typeValue(port);
    }

    /** True if {@code column} of the collection that {@code port} produces never holds NULL. */
    public boolean neverNull(OutputPort port, Column column) {
        boolean indexed = port.outputType().is(DBSPTypeIndexedZSet.class);
        if (indexed == (column.part() == Part.NONE))
            return false;
        Value part = this.rowValue(port);
        if (indexed)
            part = ((Tuple) part).fields().get(column.part() == Part.INDEX ? 0 : 1);
        if (!(part instanceof Tuple tuple) || column.field() >= tuple.fields().size())
            return false;
        return tuple.fields().get(column.field()).nonNull();
    }

    /** The abstract values of the parameters of {@code closure}, or null if the analysis did not interpret it. */
    @Nullable
    public List<Value> parameterValues(DBSPClosureExpression closure) {
        return this.parameters.get(closure);
    }

    /** Record the abstract value of the rows of an operator's output. */
    private void set(DBSPSimpleOperator operator, Value row) {
        OutputPort port = operator.outputPort();
        // The type and the analysis describe the same rows
        this.rows.put(port, NonNullExpressions.union(row, typeValue(port)));
    }

    /** One half of the rows of an indexed Z-set.
     * @param half 0 for the index, 1 for the value */
    private Value half(OutputPort port, int half) {
        Value row = this.rowValue(port);
        Utilities.enforce(port.outputType().is(DBSPTypeIndexedZSet.class) && row instanceof Tuple);
        return ((Tuple) row).fields().get(half);
    }

    private Value index(OutputPort port) {
        return this.half(port, 0);
    }

    private Value value(OutputPort port) {
        return this.half(port, 1);
    }

    /** The analysis of the expressions of a closure, given the abstract values of its parameters. */
    static NonNullExpressions interpreter(DBSPCompiler compiler, DBSPClosureExpression closure, List<Value> parameters) {
        Utilities.enforce(closure.parameters.length == parameters.size());
        Map<DBSPParameter, Value> known = new HashMap<>();
        for (int i = 0; i < closure.parameters.length; i++)
            known.put(closure.parameters[i], parameters.get(i));
        return new NonNullExpressions(compiler, known);
    }

    /** The intersection of the abstract values of two lists of parameters, element by element. */
    private static List<Value> intersect(List<Value> left, List<Value> right) {
        Utilities.enforce(left.size() == right.size());
        List<Value> result = new ArrayList<>();
        for (int i = 0; i < left.size(); i++)
            result.add(NonNullExpressions.intersect(left.get(i), right.get(i)));
        return result;
    }

    /** Record the abstract values of the parameters of a closure of an operator. */
    private void setParameters(DBSPClosureExpression closure, List<Value> parameters) {
        // Operators that share a closure call it with the rows of all their inputs
        this.parameters.merge(closure, parameters, NonNullColumns::intersect);
    }

    /** The analysis of the expressions of a closure of an operator, given the abstract values of its parameters. */
    private NonNullExpressions expressions(DBSPClosureExpression closure, List<Value> parameters) {
        this.setParameters(closure, parameters);
        return interpreter(this.compiler(), closure, parameters);
    }

    /** The abstract value of a closure's result, given the abstract values of its parameters. */
    private Value analyze(DBSPClosureExpression closure, List<Value> parameters) {
        return this.expressions(closure, parameters).analyze(closure);
    }

    /////////////////////// Operators that keep the rows of their input

    /** The output has the rows of the only input. */
    private void copy(DBSPUnaryOperator operator) {
        this.set(operator, this.rowValue(operator.input()));
    }

    @Override
    public void postorder(DBSPIntegrateOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPDifferentiateOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPDistinctOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPStreamDistinctOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPNegateOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        this.copy(operator);
    }

    @Override
    public void postorder(DBSPViewBaseOperator operator) {
        this.copy(operator);
    }

    /** The output rows are rows of the left input. */
    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        this.set(operator, this.rowValue(operator.left()));
    }

    @Override
    public void postorder(DBSPStreamAntiJoinOperator operator) {
        this.set(operator, this.rowValue(operator.left()));
    }

    /** The output rows are rows of the data input. */
    @Override
    public void postorder(DBSPWindowOperator operator) {
        this.set(operator, this.rowValue(operator.left()));
    }

    /** HOP copies the input fields and appends the window bounds. */
    @Override
    public void postorder(DBSPHopOperator operator) {
        if (!(this.rowValue(operator.input()) instanceof Tuple input))
            return;
        List<Value> fields = new ArrayList<>(input.fields());
        // HOP emits no rows for a NULL timestamp
        fields.set(operator.timestampIndex, fields.get(operator.timestampIndex).withNonNull(true));
        DBSPTypeTupleBase outputType = operator.getOutputZSetElementType().to(DBSPTypeTupleBase.class);
        for (int i = fields.size(); i < outputType.size(); i++)
            fields.add(NonNullExpressions.fromType(outputType.getFieldType(i)));
        this.set(operator, new Tuple(true, fields));
    }

    /** Every row of a sum or a difference is a row of one of its inputs. */
    private void rowUnion(DBSPSimpleOperator operator) {
        Value result = this.rowValue(operator.inputs.get(0));
        for (OutputPort input : operator.inputs)
            result = NonNullExpressions.intersect(result, this.rowValue(input));
        this.set(operator, result);
    }

    @Override
    public void postorder(DBSPSumOperator operator) {
        this.rowUnion(operator);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        this.rowUnion(operator);
    }

    @Override
    public void postorder(DBSPSubtractOperator operator) {
        this.rowUnion(operator);
    }

    /** The output rows are the rows of a Z-set literal. */
    @Override
    public void postorder(DBSPConstantOperator operator) {
        DBSPZSetExpression zset = operator.getFunction().as(DBSPZSetExpression.class);
        if (zset == null)
            return;
        // An empty collection holds no NULL
        Value rows = NonNullExpressions.fromType(zset.elementType, true);
        for (DBSPExpression row : zset.data.keySet()) {
            DBSPClosureExpression closure = row.closure();
            Value value = interpreter(this.compiler(), closure, List.of()).analyze(closure);
            rows = NonNullExpressions.intersect(rows, value);
        }
        this.set(operator, rows);
    }

    /** The output rows are the values of the input. */
    @Override
    public void postorder(DBSPDeindexOperator operator) {
        this.set(operator, this.value(operator.input()));
    }

    /** The output index is the input index; the output value is the aggregate. */
    private void aggregate(DBSPSimpleOperator operator) {
        OutputPort input = operator.inputs.get(0);
        DBSPTypeIndexedZSet inputType = input.outputType().as(DBSPTypeIndexedZSet.class);
        DBSPTypeIndexedZSet outputType = operator.outputType().as(DBSPTypeIndexedZSet.class);
        if (inputType == null || outputType == null || !inputType.keyType.sameType(outputType.keyType))
            return;
        this.set(operator, pair(this.index(input), NonNullExpressions.fromType(outputType.elementType)));
    }

    @Override
    public void postorder(DBSPAggregateOperatorBase operator) {
        this.aggregate(operator);
    }

    /** A linear aggregate; its map function reads the value of each row of the first input. */
    private void linearAggregate(DBSPSimpleOperator operator) {
        OutputPort input = operator.inputs.get(0);
        DBSPTypeIndexedZSet inputType = input.outputType().as(DBSPTypeIndexedZSet.class);
        DBSPClosureExpression map = operator.functionAsClosure();
        if (inputType != null && map != null && map.parameters.length == 1 &&
                map.parameters[0].getType().derefIfNeeded().sameType(inputType.elementType))
            this.setParameters(map, List.of(this.value(input)));
        this.aggregate(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator operator) {
        this.linearAggregate(operator);
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessRetainKeysOperator operator) {
        this.linearAggregate(operator);
    }

    @Override
    public void postorder(DBSPPrimitiveAggregateOperator operator) {
        this.aggregate(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        this.aggregate(operator);
    }

    /////////////////////// Operators with closures

    /** The rows of the input for which the condition is true. */
    @Override
    public void postorder(DBSPFilterOperator operator) {
        Value row = this.rowValue(operator.input());
        DBSPClosureExpression closure = operator.functionAsClosure();
        if (closure != null && closure.parameters.length == 1)
            row = this.expressions(closure, List.of(row)).whenTrue(closure);
        this.set(operator, row);
    }

    private void project(DBSPUnaryOperator operator) {
        DBSPClosureExpression closure = operator.functionAsClosure();
        if (closure == null || closure.parameters.length != 1)
            return;
        this.set(operator, this.analyze(closure, List.of(this.rowValue(operator.input()))));
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.project(operator);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        this.project(operator);
    }

    /** UNNEST: the fields of the input that pass through keep their abstract values. */
    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        DBSPFlatmap flatmap = operator.getFunction().as(DBSPFlatmap.class);
        if (flatmap == null || !(this.rowValue(operator.input()) instanceof Tuple input))
            return;
        List<Integer> unshuffled = new ArrayList<>();
        for (int i = 0; i < flatmap.shuffle.inputLength(); i++)
            unshuffled.add(i);
        List<Integer> outputs = flatmap.shuffle.shuffle(unshuffled);
        DBSPTypeTupleBase outputType = operator.getOutputZSetElementType().to(DBSPTypeTupleBase.class);
        List<Value> fields = new ArrayList<>();
        for (int position = 0; position < outputs.size(); position++) {
            int read = outputs.get(position);
            boolean passthrough = read < flatmap.passthroughIndexes.size();
            fields.add(passthrough ?
                    input.fields().get(flatmap.passthroughIndexes.get(read)) :
                    NonNullExpressions.fromType(outputType.getFieldType(position)));
        }
        this.set(operator, new Tuple(true, fields));
    }

    /** The index is the input index; the producer computes the value from (rank, input value). */
    private void ranked(DBSPUnaryOperator operator, DBSPClosureExpression producer) {
        OutputPort input = operator.input();
        Value rank = NonNullExpressions.fromType(producer.parameters[0].getType());
        Value value = this.analyze(producer, List.of(rank, this.value(input)));
        this.set(operator, pair(this.index(input), value));
    }

    @Override
    public void postorder(DBSPIndexedTopKOperator operator) {
        this.ranked(operator, operator.outputProducer);
    }

    @Override
    public void postorder(DBSPRowNumberOperator operator) {
        this.ranked(operator, operator.outputProducer);
    }

    @Override
    public void postorder(DBSPRankOperator operator) {
        this.ranked(operator, operator.outputProducer);
    }

    /** The index is the input index; the function computes the value from the input value and the
     * projection of the row at the offset, which is NULL when there is no such row. */
    @Override
    public void postorder(DBSPLagOperator operator) {
        DBSPClosureExpression projection = operator.projection.as(DBSPClosureExpression.class);
        DBSPClosureExpression function = operator.functionAsClosure();
        if (projection == null || projection.parameters.length != 1 ||
                function == null || function.parameters.length != 2)
            return;
        OutputPort input = operator.input();
        Value value = this.value(input);
        Value delayed = this.analyze(projection, List.of(value.withNonNull(false)));
        this.set(operator, pair(this.index(input), this.analyze(function, List.of(value, delayed))));
    }

    /** The index is the partition that the partitioning function computes from the input value;
     * the value comes from the type. */
    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator operator) {
        DBSPTypeIndexedZSet outputType = operator.getOutputIndexedZSetType();
        // The partitioning function returns (partition, row)
        DBSPClosureExpression partitioning = operator.partitioningFunction;
        DBSPType partitionType = partitioning.getResultType().to(DBSPTypeRawTuple.class).getFieldType(0);
        Utilities.enforce(partitionType.sameType(outputType.keyType),
                () -> "Partition type " + partitionType + " differs from the output key type " + outputType.keyType);
        Value split = this.analyze(partitioning, List.of(this.value(operator.input())));
        Utilities.enforce(split instanceof Tuple);
        Value partition = ((Tuple) split).fields().get(0);
        this.set(operator, pair(partition, NonNullExpressions.fromType(outputType.elementType)));
    }

    /** The output of a join whose function receives (index, left value, {@code right}).
     * @param leftJoin True if the join also outputs the left rows without a match */
    private void join(DBSPJoinBaseOperator operator, boolean leftJoin, Value right) {
        DBSPClosureExpression closure = operator.functionAsClosure();
        if (closure == null || closure.parameters.length != 3)
            return;
        // Matched rows have equal indexes in both inputs
        Value index = this.index(operator.left());
        if (!leftJoin)
            index = NonNullExpressions.union(index, this.index(operator.right()));
        this.set(operator, this.analyze(closure, List.of(index, this.value(operator.left()), right)));
    }

    @Override
    public void postorder(DBSPJoinBaseOperator operator) {
        // The outputs of these joins get facts from their types only: a filter-map join filters and maps
        // the results of its function, or drops the rows where the function returns None, and the
        // function of a concrete asof join receives values wrapped with their comparators
        if (operator.is(DBSPConcreteAsofJoinOperator.class) ||
                operator.is(DBSPJoinFilterMapOperator.class) || operator.is(DBSPLeftJoinFilterMapOperator.class))
            return;
        boolean leftJoin = operator.is(DBSPLeftJoinOperator.class) || operator.is(DBSPLeftJoinIndexOperator.class);
        Value right = this.value(operator.right());
        // The right value of a left join is NULL in the rows without a match
        this.join(operator, leftJoin, leftJoin ? right.withNonNull(false) : right);
    }

    /** A left asof join outputs every left row; its function receives the fields of the matching right row,
     * which are all NULL when no right row matches. */
    @Override
    public void postorder(DBSPAsofJoinOperator operator) {
        // The output of other asof joins gets facts from its type only
        if (!operator.isLeft)
            return;
        Value right = this.value(operator.right());
        Utilities.enforce(right instanceof Tuple);
        List<Value> fields = Linq.map(((Tuple) right).fields(), field -> field.withNonNull(false));
        this.join(operator, true, new Tuple(true, fields));
    }

    @Override
    public void postorder(DBSPStarJoinBaseOperator operator) {
        if (operator.is(DBSPStarJoinFilterMapOperator.class))
            return;
        DBSPClosureExpression closure = operator.functionAsClosure();
        if (closure == null || closure.parameters.length != operator.inputs.size() + 1)
            return;
        // Matched rows have equal indexes in all inputs
        Value index = this.index(operator.inputs.get(0));
        for (int i = 1; i < operator.inputs.size(); i++)
            index = NonNullExpressions.union(index, this.index(operator.inputs.get(i)));
        // The join function receives (index, value of each input)
        List<Value> parameters = new ArrayList<>();
        parameters.add(index);
        for (OutputPort input: operator.inputs)
            parameters.add(this.value(input));
        this.set(operator, this.analyze(closure, parameters));
    }
}
