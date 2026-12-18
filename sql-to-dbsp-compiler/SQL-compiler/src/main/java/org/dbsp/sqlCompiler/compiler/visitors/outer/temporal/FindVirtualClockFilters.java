package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.AlwaysHasWaterline;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateZeroOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConstantOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNoopOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNowOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPViewOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.IsStrict;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ReadsParameter;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ReferenceMap;
import org.dbsp.sqlCompiler.compiler.visitors.inner.ResolveReferences;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.IMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.ClosureMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineTransferFunctions;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.HasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.NoWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.TupleMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitWithGraphsVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitGraphs;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPAggregateList;
import org.dbsp.sqlCompiler.ir.aggregate.IAggregate;
import org.dbsp.sqlCompiler.ir.aggregate.MinMaxAggregate;
import org.dbsp.sqlCompiler.ir.expression.DBSPBaseTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.IsBoundedType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Maybe;
import org.dbsp.util.graph.Port;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Finds the filters over the join of a stream with a virtual clock that window operators can implement.
 *
 * <p>A virtual clock is a stream that holds exactly one row, with columns that never decrease:
 * the value of NOW(), the MAX of columns of an append-only stream, with an empty GROUP BY key,
 * or a monotone function of virtual clocks.  A virtual clock from a MAX may be NULL for empty
 * inputs.  The virtual clock of NOW() has no row until NOW() has its first value.
 *
 * <p>Windows can implement a filter that reads the join when the predicate of the filter has
 * the form of a temporal filter, with the virtual clock in the place of NOW().
 */
public class FindVirtualClockFilters extends CircuitWithGraphsVisitor {
    /** Indicates whether a stream is append-only */
    final Predicate<OutputPort> isAppendOnly;
    /** key: output port of an aggregate with an empty GROUP BY key over an append-only stream;
     * value: the type of the row, where a column has a waterline only if the column never
     * decreases. */
    final Map<OutputPort, IMaybeHasWaterline> atMostOneRow = new HashMap<>();
    /** key: a virtual clock: the row with the value of NOW(), the result of such an aggregate with
     * the row for the empty input, a constant with one row, or a stream computed row by row from
     * virtual clocks; a virtual clock holds exactly one row, and the virtual clock of NOW() has
     * no row until NOW() has its first value;
     * value: the type of the row, where a column has a waterline only if the column never
     * decreases; such a column is its own waterline. */
    final Map<OutputPort, IMaybeHasWaterline> virtualClocks = new HashMap<>();
    /** key: a join (with an empty key) of a stream with a virtual clock;
     * value: the filters that read the join and that windows can implement. */
    final Map<DBSPStreamJoinOperator, VirtualClockJoin> joins = new HashMap<>();

    /** A filter that reads a join with a virtual clock.
     * @param filter     The filter.
     * @param rows       Function that computes a row of the filter from the inputs of the join.
     * @param data       Parameter that holds the data row in {@code conditions}.
     * @param clock      Parameter that holds the row of the virtual clock in {@code conditions}.
     * @param conditions Conjuncts of the predicate of the filter; none is a {@link NonTemporalFilter}.
     * @param readers    key: an operator that reads the rows that the filter keeps, and not the
     *                   virtual clock; value: its function, applied to a data row. */
    record VirtualClockFilter(DBSPFilterOperator filter, 
                              DBSPClosureExpression rows,
                              DBSPParameter data, 
                              DBSPParameter clock,
                              List<BooleanExpression> conditions,
                              Map<DBSPSimpleOperator, DBSPClosureExpression> readers) {}

    /** A join with an empty key of a stream with a virtual clock.
     * @param clockIsLeft True if the virtual clock is the left input of the join.
     * @param filters     The filters that read the join and that windows can implement; not empty. */
    record VirtualClockJoin(boolean clockIsLeft, List<VirtualClockFilter> filters) {}

    public FindVirtualClockFilters(DBSPCompiler compiler, CircuitGraphs graphs, Predicate<OutputPort> isAppendOnly) {
        super(compiler, graphs);
        this.isAppendOnly = isAppendOnly;
    }

    /** True if at least one window can be implemented. */
    public boolean found() {
        return !this.joins.isEmpty();
    }

    static boolean isMax(IAggregate aggregate) {
        MinMaxAggregate minMax = aggregate.as(MinMaxAggregate.class);
        return minMax != null && minMax.operation == MinMaxAggregate.Operation.Max;
    }

    @Override
    public void postorder(DBSPStreamAggregateOperator operator) {
        DBSPAggregateList aggregates = operator.aggregateList;
        DBSPTypeIndexedZSet type = operator.getOutputIndexedZSetType();
        DBSPTypeTupleBase key = type.keyType.as(DBSPTypeTupleBase.class);
        // The value of the aggregate of an ORDER BY is an array
        DBSPTypeTupleBase value = type.elementType.as(DBSPTypeTupleBase.class);
        if (aggregates == null || key == null || value == null || key.size() != 0 ||
                value.size() != aggregates.size() || !this.isAppendOnly.test(operator.input()))
            return;
        // The MAX of an append-only stream never decreases
        List<IMaybeHasWaterline> fields = new ArrayList<>();
        for (int i = 0; i < value.size(); i++) {
            DBSPType field = value.getFieldType(i);
            boolean neverDecreases = isMax(aggregates.aggregates.get(i)) &&
                    WaterlineTransferFunctions.typeCanHaveWaterline(field);
            fields.add(neverDecreases ? new HasWaterline(field) : NoWaterline.noWaterline(field));
        }
        this.atMostOneRow.put(operator.outputPort(), new TupleMaybeHasWaterline(
                List.of(NoWaterline.noWaterline(key), new TupleMaybeHasWaterline(fields, false, false)),
                true, false));
    }

    static boolean isNullLiteral(DBSPExpression expression) {
        DBSPLiteral literal = expression.as(DBSPLiteral.class);
        return literal != null && literal.isNull();
    }

    @Override
    public void postorder(DBSPAggregateZeroOperator operator) {
        IMaybeHasWaterline input = this.atMostOneRow.get(operator.input());
        DBSPBaseTupleExpression zero = operator.getFunction().as(DBSPBaseTupleExpression.class);
        if (input == null || zero == null || zero.fields == null)
            return;
        // A column never decreases if the row for the empty input has NULL there:
        // the runtime orders NULL before all values
        TupleMaybeHasWaterline row = input.to(TupleMaybeHasWaterline.class);
        List<IMaybeHasWaterline> fields = new ArrayList<>();
        for (int i = 0; i < row.size(); i++) {
            IMaybeHasWaterline field = row.getFieldType(i);
            fields.add(isNullLiteral(zero.fields[i]) ? field : NoWaterline.noWaterline(field.getType()));
        }
        this.virtualClocks.put(operator.outputPort(), new TupleMaybeHasWaterline(fields, false, false));
    }

    /** The type of a row of type {@code row} where every column has a waterline. */
    static TupleMaybeHasWaterline allColumns(DBSPType row) {
        DBSPTypeTupleBase tuple = row.to(DBSPTypeTupleBase.class);
        List<IMaybeHasWaterline> fields = Linq.map(Linq.list(tuple.tupFields), HasWaterline::new);
        return new TupleMaybeHasWaterline(fields, tuple.isRaw(), tuple.mayBeNull);
    }

    /** The row with the value of NOW, when NOW is an input table: RewriteNow marks the stream. */
    @Override
    public void postorder(DBSPChainAggregateOperator operator) {
        if (!operator.hasAnnotation(a -> a.is(AlwaysHasWaterline.class)))
            return;
        DBSPTypeIndexedZSet type = operator.getOutputIndexedZSetType();
        this.virtualClocks.put(operator.outputPort(), new TupleMaybeHasWaterline(
                List.of(NoWaterline.noWaterline(type.keyType), allColumns(type.elementType)), true, false));
    }

    /** The row with the value of NOW. */
    @Override
    public void postorder(DBSPNowOperator operator) {
        this.virtualClocks.put(operator.outputPort(), allColumns(operator.getOutputZSetElementType()));
    }

    /** A constant with one row always holds one row. */
    @Override
    public void postorder(DBSPConstantOperator operator) {
        DBSPZSetExpression rows = operator.getFunction().as(DBSPZSetExpression.class);
        if (rows == null || rows.size() != 1 || !rows.data.containsValue(1L))
            return;
        this.virtualClocks.put(operator.outputPort(), NoWaterline.noWaterline(rows.getElementType()));
    }

    /** The type of the value of {@code expression}, where a column has a waterline only if it
     * can be a column of a virtual clock: the value of the column never decreases, also when a column
     * that it reads changes from NULL to a value.
     * @param expression Body of a function, or a field of a tuple in the body.
     * @param type       Type of {@code expression} in {@code mono}, with its waterlines.
     * @param mono       The waterline analysis of the function. */
    IMaybeHasWaterline virtualClockColumns(DBSPExpression expression, IMaybeHasWaterline type,
                                           WaterlineTransferFunctions mono) {
        DBSPBaseTupleExpression tuple = expression.as(DBSPBaseTupleExpression.class);
        if (tuple != null && tuple.fields != null) {
            TupleMaybeHasWaterline tupleType = type.to(TupleMaybeHasWaterline.class);
            List<IMaybeHasWaterline> fields = new ArrayList<>();
            for (int i = 0; i < tuple.fields.length; i++)
                fields.add(this.virtualClockColumns(tuple.fields[i], tupleType.getFieldType(i), mono));
            return new TupleMaybeHasWaterline(fields, tupleType.raw, tupleType.mayBeNull);
        }
        // A result that is NULL while an input is NULL is below all its later values
        if (IsOwnWaterline.check(mono, expression) && IsStrict.check(this.compiler, expression))
            return type;
        return NoWaterline.noWaterline(type.getType());
    }

    /** The type of the result of {@code function}, where a column has a waterline only if it
     * can be a column of a virtual clock.
     * @param function A function of rows of virtual clocks.
     * @param mono     The waterline analysis for the function, not yet applied. */
    IMaybeHasWaterline resultColumns(DBSPClosureExpression function, WaterlineTransferFunctions mono) {
        WaterlineExpression result = mono.applyAnalysis(function);
        if (result == null)
            return NoWaterline.noWaterline(function.getResultType());
        IMaybeHasWaterline output = result.getWaterlineType().to(ClosureMaybeHasWaterline.class).getBodyType();
        return this.virtualClockColumns(function.body, output, mono);
    }

    /** If the input of {@code operator} is a key of {@code streams}, add the output of the
     * operator to {@code streams} too, with the type that the function of the operator gives
     * to its result.
     * @param operator An operator that applies its function to each row.
     * @param streams  {@link #atMostOneRow} or {@link #virtualClocks}. */
    void propagate(DBSPUnaryOperator operator, Map<OutputPort, IMaybeHasWaterline> streams) {
        IMaybeHasWaterline input = streams.get(operator.input());
        if (input == null)
            return;
        DBSPClosureExpression function = operator.getClosureFunction()
                .ensureTree(this.compiler).to(DBSPClosureExpression.class);
        // The analysis of a function needs an input with a waterline
        if (!input.mayHaveWaterline()) {
            streams.put(operator.outputPort(), NoWaterline.noWaterline(function.getResultType()));
            return;
        }
        WaterlineTransferFunctions mono = new WaterlineTransferFunctions(
                this.compiler, operator,
                WaterlineTransferFunctions.ArgumentKind.fromType(operator.input().outputType()), input);
        streams.put(operator.outputPort(), this.resultColumns(function, mono));
    }

    /** An operator that applies its function to each row keeps the number of rows. */
    void propagate(DBSPUnaryOperator operator) {
        this.propagate(operator, this.atMostOneRow);
        this.propagate(operator, this.virtualClocks);
    }

    /** True if {@code operator} emits the rows of its input: a Noop, or a view without LATENESS. */
    boolean emitsInput(DBSPOperator operator) {
        if (operator.is(DBSPNoopOperator.class))
            return true;
        DBSPViewOperator view = operator.as(DBSPViewOperator.class);
        // The readers of a view with LATENESS do not receive the late rows
        return view != null && !view.hasLateness();
    }

    /** If the input of {@code operator} is a key of {@link #atMostOneRow} or of
     * {@link #virtualClocks}, add the output of the operator too, with the type of the input.
     * @param operator An operator that emits the rows of its input. */
    void propagateUnchanged(DBSPUnaryOperator operator) {
        for (Map<OutputPort, IMaybeHasWaterline> streams : List.of(this.atMostOneRow, this.virtualClocks)) {
            IMaybeHasWaterline input = streams.get(operator.input());
            if (input != null)
                streams.put(operator.outputPort(), input);
        }
    }

    /** True if windows can implement {@code conditions}: each condition reads only the data,
     * or compares the data with bounds that windows can use. */
    boolean implementable(List<BooleanExpression> conditions) {
        boolean windows = false;
        for (BooleanExpression condition : conditions) {
            if (condition.is(NonTemporalFilter.class))
                return false;
            TemporalFilterList list = condition.as(TemporalFilterList.class);
            if (list == null)
                continue;
            windows = true;
            // The windows use the least and the greatest value of the type of the key
            DBSPType key = list.comparisons().get(0).noNow().getType().withMayBeNull(false);
            if (!key.is(IsBoundedType.class))
                return false;
            // A bound must be NULL while a column of the virtual clock that it reads is NULL:
            // then no later value of the bound is smaller
            if (!Linq.all(list.comparisons(), c -> IsStrict.check(this.compiler, c.withNow())))
                return false;
        }
        return windows;
    }

    /** The declaration of each variable of {@code closure}. */
    ReferenceMap references(DBSPClosureExpression closure) {
        ResolveReferences resolver = new ResolveReferences(this.compiler, false);
        resolver.apply(closure);
        return resolver.reference;
    }

    /** Find the operators that read the rows of {@code stream} and not the virtual clock, directly or
     * through Noops, views, and maps that read the virtual clock.
     * @param stream      The output of the filter, or of a map, a Noop or a view on a path from the filter.
     * @param rows        Function that computes a row of {@code stream} from the inputs of the join.
     * @param clockIsLeft True if the virtual clock is the left input of the join.
     * @param readers     key: an operator found; value: its function, applied to a data row. */
    void findReaders(OutputPort stream, DBSPClosureExpression rows, boolean clockIsLeft,
                     Map<DBSPSimpleOperator, DBSPClosureExpression> readers) {
        for (Port<DBSPOperator> port : this.getGraph().getSuccessors(stream.node())) {
            DBSPSimpleOperator reader = port.node().as(DBSPSimpleOperator.class);
            if (reader == null)
                continue;
            if (this.emitsInput(reader)) {
                this.findReaders(reader.outputPort(), rows, clockIsLeft, readers);
                continue;
            }
            if (!reader.is(DBSPMapOperator.class) && !reader.is(DBSPMapIndexOperator.class))
                continue;
            // The function of the reader, applied to the inputs of the join
            DBSPClosureExpression function = reader.getClosureFunction()
                    .applyAfter(this.compiler, rows, Maybe.YES);
            DBSPParameter key = function.parameters[0];
            DBSPParameter clock = function.parameters[clockIsLeft ? 1 : 2];
            DBSPParameter data = function.parameters[clockIsLeft ? 2 : 1];
            ReferenceMap references = this.references(function);
            if (references.count(key) == 0 && references.count(clock) == 0)
                readers.put(reader, function.body.closure(data));
            else if (reader.is(DBSPMapOperator.class))
                this.findReaders(reader.outputPort(), function, clockIsLeft, readers);
        }
    }

    /** Analyze a filter that reads {@code join}, directly or through maps, Noops and views.
     * @param join        A join with an empty key of a stream with a virtual clock.
     * @param filter      The filter.
     * @param rows        Function that computes a row of the input of the filter from the
     *                    inputs of the join.
     * @param clockIsLeft True if the virtual clock is the left input of the join.
     * @return The description of the filter, or null if windows cannot implement the filter. */
    @Nullable
    VirtualClockFilter analyze(DBSPStreamJoinOperator join, DBSPFilterOperator filter,
                               DBSPClosureExpression rows, boolean clockIsLeft) {
        // The predicate, applied to the inputs of the join
        DBSPClosureExpression predicate = filter.getClosureFunction()
                .applyAfter(this.compiler, rows, Maybe.YES)
                .ensureTree(this.compiler).to(DBSPClosureExpression.class);
        DBSPParameter key = predicate.parameters[0];
        DBSPParameter clock = predicate.parameters[clockIsLeft ? 1 : 2];
        DBSPParameter data = predicate.parameters[clockIsLeft ? 2 : 1];
        ReferenceMap references = this.references(predicate);
        if (references.count(key) != 0)
            return null;

        OutputPort clockPort = clockIsLeft ? join.left() : join.right();
        IMaybeHasWaterline clockType = this.virtualClocks.get(clockPort)
                .to(TupleMaybeHasWaterline.class).getFieldType(1);
        IMaybeHasWaterline dataType = NoWaterline.noWaterline(data.getType().deref());
        WaterlineTransferFunctions mono = new WaterlineTransferFunctions(
                this.compiler, filter, WaterlineTransferFunctions.ArgumentKind.Join,
                NoWaterline.noWaterline(key.getType().deref()),
                clockIsLeft ? clockType : dataType,
                clockIsLeft ? dataType : clockType);
        mono.apply(predicate);
        ReadsParameter readsClock = new ReadsParameter(this.compiler, references, clock);
        FindComparisons finder = new FindComparisons(data, predicate.body, readsClock::check, mono);
        List<BooleanExpression> conditions = TemporalFilterWindows.combineExpressions(finder.comparisons);
        if (!this.implementable(conditions))
            return null;

        Map<DBSPSimpleOperator, DBSPClosureExpression> readers = new HashMap<>();
        this.findReaders(filter.outputPort(), rows, clockIsLeft, readers);
        return new VirtualClockFilter(filter, rows, data, clock, conditions, readers);
    }

    /** Find the filters that read the rows of {@code stream}, directly or through maps, Noops
     * and views, and that windows can implement.
     * @param join        A join with an empty key of a stream with a virtual clock.
     * @param stream      The output of the join, or of a map, a Noop or a view on a path from the join.
     * @param rows        Function that computes a row of {@code stream} from the inputs of the join.
     * @param clockIsLeft True if the virtual clock is the left input of the join.
     * @param filters     The filters found. */
    void findFilters(DBSPStreamJoinOperator join, OutputPort stream, DBSPClosureExpression rows,
                     boolean clockIsLeft, List<VirtualClockFilter> filters) {
        for (Port<DBSPOperator> port : this.getGraph().getSuccessors(stream.node())) {
            DBSPSimpleOperator reader = port.node().as(DBSPSimpleOperator.class);
            if (reader == null)
                continue;
            if (reader.is(DBSPFilterOperator.class)) {
                VirtualClockFilter filter = this.analyze(
                        join, reader.to(DBSPFilterOperator.class), rows, clockIsLeft);
                if (filter != null)
                    filters.add(filter);
            } else if (reader.is(DBSPMapOperator.class)) {
                DBSPClosureExpression mapped = reader.getClosureFunction()
                        .applyAfter(this.compiler, rows, Maybe.YES);
                this.findFilters(join, reader.outputPort(), mapped, clockIsLeft, filters);
            } else if (this.emitsInput(reader)) {
                this.findFilters(join, reader.outputPort(), rows, clockIsLeft, filters);
            }
        }
    }

    /** If {@code join} has an empty key and both its inputs are virtual clocks, its output is
     * a virtual clock: a row computed from the row of each input. */
    void propagateJoin(DBSPJoinBaseOperator join) {
        IMaybeHasWaterline left = this.virtualClocks.get(join.left());
        IMaybeHasWaterline right = this.virtualClocks.get(join.right());
        DBSPTypeTupleBase key = join.getKeyType().as(DBSPTypeTupleBase.class);
        if (left == null || right == null || key == null || key.size() != 0)
            return;
        DBSPClosureExpression function = join.getClosureFunction()
                .ensureTree(this.compiler).to(DBSPClosureExpression.class);
        WaterlineTransferFunctions mono = new WaterlineTransferFunctions(
                this.compiler, join, WaterlineTransferFunctions.ArgumentKind.Join,
                NoWaterline.noWaterline(key),
                left.to(TupleMaybeHasWaterline.class).getFieldType(1),
                right.to(TupleMaybeHasWaterline.class).getFieldType(1));
        this.virtualClocks.put(join.outputPort(), this.resultColumns(function, mono));
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator join) {
        this.propagateJoin(join);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator join) {
        if (this.virtualClocks.containsKey(join.left()) && this.virtualClocks.containsKey(join.right())) {
            this.propagateJoin(join);
            return;
        }
        // The runtime does not support windows in recursive components
        if (this.getParent().is(DBSPNestedOperator.class))
            return;
        boolean clockIsLeft = this.virtualClocks.containsKey(join.left());
        if (clockIsLeft == this.virtualClocks.containsKey(join.right()))
            return;
        // The only row of the virtual clock joins with all rows of the data only if the key is empty
        DBSPTypeTupleBase key = join.getKeyType().as(DBSPTypeTupleBase.class);
        if (key == null || key.size() != 0)
            return;

        List<VirtualClockFilter> filters = new ArrayList<>();
        this.findFilters(join, join.outputPort(), join.getClosureFunction(), clockIsLeft, filters);
        if (!filters.isEmpty())
            this.joins.put(join, new VirtualClockJoin(clockIsLeft, filters));
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.propagate(operator);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        this.propagate(operator);
    }

    @Override
    public void postorder(DBSPDeindexOperator operator) {
        this.propagate(operator);
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        this.propagateUnchanged(operator);
    }

    @Override
    public void postorder(DBSPViewOperator operator) {
        if (this.emitsInput(operator))
            this.propagateUnchanged(operator);
    }
}
