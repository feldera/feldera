package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApplyOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWindowOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.outer.FindSourcePositions;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/** The window operators that implement the filters that compare an expression over the data row
 * with an expression over a clock: a value that never decreases.  A subclass gives the clock. */
abstract class TemporalFilterWindows {
    final DBSPCompiler compiler;
    /** Adds an operator to the circuit under construction */
    final Consumer<DBSPOperator> addOperator;

    TemporalFilterWindows(DBSPCompiler compiler, Consumer<DBSPOperator> addOperator) {
        this.compiler = compiler;
        this.addOperator = addOperator;
    }

    /** The type of the keys of a window that filters an expression of type {@code type}. */
    abstract DBSPType windowKeyType(DBSPType type);

    /** Adds the operators that compute the bounds of a window from the clock.
     * @param relNode       Node of the filter that the window implements.
     * @param bounds        Bounds of the window, as expressions over the clock.
     * @param windowKeyType Type of the keys of the window.
     * @return An operator that produces a pair of bounds in TypedBox values. */
    abstract DBSPApplyOperator windowBounds(CalciteRelNode relNode, WindowBounds bounds, DBSPType windowKeyType);

    /** Combine consecutive compatible expressions in the decomposition */
    static List<BooleanExpression> combineExpressions(List<BooleanExpression> decomposition) {
        List<BooleanExpression> combined = new ArrayList<>();
        BooleanExpression current = null;
        for (BooleanExpression expression : decomposition) {
            if (current == null) {
                current = expression;
            } else {
                if (current.compatible(expression)) {
                    current = current.combine(expression);
                } else {
                    combined.add(current.seal());
                    current = expression;
                }
            }
        }
        if (current != null)
            combined.add(current.seal());
        return combined;
    }

    /**
     * Implement a temporal comparison described as a list of comparisons.
     *
     * @param relNode     Node of the original filter operator.
     * @param source      Result of filtering from previous comparisons.
     * @param comparisons A list of compatible comparisons that can be compiled into a window.
     * @return An operator whose output is the result of the filtering.
     */
    DBSPSimpleOperator implementTemporalFilter(CalciteRelNode relNode,
                                               DBSPSimpleOperator source,
                                               TemporalFilterList comparisons) {
        WindowBounds filterBounds = comparisons.getWindowBounds(this.compiler);
        // A window frees its state only below its lower bound.  A filter with an upper bound
        // only keeps the rows that are not in the window of the opposite comparison:
        //
        //                                              +---------------------------------------------+
        //                                              |                                             v
        // source -> rows with a key that is not NULL --+-> map_index -> D -> window -> I -> map -> minus
        //                                                                      ^
        //                                                          clock -> bounds
        //
        // A filter with a lower bound is this circuit without the minus.
        boolean subtract = filterBounds.lower() == null;
        WindowBounds bounds = subtract ? filterBounds.complementBounds() : filterBounds;
        DBSPExpression common = bounds.common();
        // This exact type is shared by the indexed stream and both window bounds.
        DBSPType windowKeyType = this.windowKeyType(common.getType());
        DBSPApplyOperator windowBounds = this.windowBounds(relNode, bounds, windowKeyType);

        // Filter null keys away; they would not be selected anyway
        DBSPTypeTupleBase inputType = source.getOutputZSetElementType().to(DBSPTypeTupleBase.class);
        DBSPParameter param = comparisons.getParameter();
        if (common.getType().mayBeNull) {
            DBSPClosureExpression nonNull =
                    common.is_null().not().closure(param);
            DBSPFilterOperator filter = new DBSPFilterOperator(relNode, nonNull, source.outputPort());
            this.addOperator.accept(filter);
            source = filter;
        }

        // Index input by the temporal key.  When the key is a column, the value omits
        // that column, and the map after the window puts it back from the key.
        int keyColumn = bounds.keyColumn(param);
        DBSPExpression value;
        if (keyColumn < 0) {
            value = param.asVariable().deref().applyClone();
        } else {
            List<DBSPExpression> valueFields = new ArrayList<>();
            for (int i = 0; i < inputType.size(); i++)
                if (i != keyColumn)
                    valueFields.add(param.asVariable().deref().field(i).applyCloneIfNeeded());
            value = new DBSPTupleExpression(valueFields, false);
        }
        DBSPClosureExpression indexFunction =
                new DBSPRawTupleExpression(
                        common.cast(common.getNode(), windowKeyType,
                                DBSPCastExpression.CastType.SqlUnsafe),
                        value).closure(param);
        DBSPTypeIndexedZSet ix = new DBSPTypeIndexedZSet(relNode,
                windowKeyType,
                value.getType());
        DBSPMapIndexOperator index = new DBSPMapIndexOperator(relNode,
                indexFunction, ix, source.outputPort());
        this.addOperator.accept(index);

        // Apply window function.  Operator is incremental, so add D & I around it
        DBSPDifferentiateOperator diffIndex = new DBSPDifferentiateOperator(relNode, index.outputPort());
        this.addOperator.accept(diffIndex);
        boolean lowerInclusive = Objects.requireNonNull(bounds.lower()).inclusive();
        boolean upperInclusive = bounds.upper() == null || bounds.upper().inclusive();
        CalciteRelNode windowNode = relNode.copy();
        FindSourcePositions finder = new FindSourcePositions(this.compiler, false);
        finder.apply(windowBounds.getClosureFunction());
        windowNode.addSourcePositions(finder.positions);
        DBSPSimpleOperator window = new DBSPWindowOperator(
                windowNode, lowerInclusive, upperInclusive,
                false, diffIndex.outputPort(), windowBounds.outputPort());
        this.addOperator.accept(window);
        DBSPSimpleOperator winInt = new DBSPIntegrateOperator(relNode, window.outputPort());
        this.addOperator.accept(winInt);

        DBSPSimpleOperator deindex;
        if (keyColumn < 0) {
            // Deindex result of window
            deindex = new DBSPDeindexOperator(relNode, window.getFunctionNode(), winInt.outputPort());
        } else {
            // Restore the columns and drop the key
            DBSPVariablePath var = ix.getKVRefType().var();
            DBSPExpression[] fields = new DBSPExpression[inputType.size()];
            for (int i = 0; i < inputType.size(); i++) {
                if (i == keyColumn) {
                    // The key has the column's type, except for its nullability
                    fields[i] = var.field(0).deref().applyCloneIfNeeded()
                            .cast(common.getNode(), inputType.getFieldType(i),
                                    DBSPCastExpression.CastType.SqlUnsafe);
                } else {
                    int valueField = i < keyColumn ? i : i - 1;
                    fields[i] = var.field(1).deref().field(valueField).applyCloneIfNeeded();
                }
            }
            DBSPClosureExpression rebuild = inputType.makeTuple(fields).closure(var);
            deindex = new DBSPMapOperator(relNode, rebuild, new DBSPTypeZSet(inputType), winInt.outputPort());
        }
        this.addOperator.accept(deindex);
        if (!subtract)
            return deindex;
        DBSPSubtractOperator result = new DBSPSubtractOperator(
                relNode, source.outputPort(), deindex.outputPort());
        this.addOperator.accept(result);
        return result;
    }

    /**
     * Implement a list of filters, some of which may be temporal filters
     *
     * @param relNode  Node of the original filter operator.
     * @param source   Stream to filter.
     * @param param    Parameter that holds the data row in the expressions that do not
     *                 read the clock.
     * @param filters  A decomposition of the filter's condition into a sequence
     *                 of Boolean expressions, some of which may be suitable for
     *                 temporal filters.
     * @return The result of all filters except a final {@link NonTemporalFilter}.
     */
    DBSPSimpleOperator implementTemporalFilters(CalciteRelNode relNode, OutputPort source,
                                                DBSPParameter param, List<BooleanExpression> filters) {
        int nonTemporal = Linq.where(filters, f -> f.is(NonTemporalFilter.class)).size();
        Utilities.enforce(nonTemporal <= 1);
        if (nonTemporal == 1) {
            // Only the last element may be a non-temporal filter
            Utilities.enforce(Utilities.last(filters).is(NonTemporalFilter.class));
        }
        OutputPort current = source;
        for (BooleanExpression expression : filters) {
            if (expression.is(NonTemporalFilter.class)) {
                // must be the last in the list
                return current.simpleNode();
            } else if (expression.is(TemporalFilterList.class)) {
                current = this.implementTemporalFilter(
                        relNode, current.simpleNode(), expression.to(TemporalFilterList.class)).outputPort();
            } else {
                // NowComparison expressions have been eliminated by combineExpressions
                DBSPExpression body = expression.to(NoNow.class).noNow().wrapBoolIfNeeded();
                DBSPClosureExpression closure = body.closure(param);
                DBSPFilterOperator filter = new DBSPFilterOperator(relNode, closure, current);
                this.addOperator.accept(filter);
                current = filter.outputPort();
            }
        }
        return current.simpleNode();
    }
}
