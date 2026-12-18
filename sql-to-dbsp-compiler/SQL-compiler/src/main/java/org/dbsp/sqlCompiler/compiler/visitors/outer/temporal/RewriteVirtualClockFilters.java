package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPApplyOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPStreamJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPWaterlineOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity.InsertLimiters;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.IsBoundedType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeTypedBox;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Implements with window operators the filters that {@link FindVirtualClockFilters} found.  The
 * operators that read the result of such a filter and not the virtual clock then read the windows.
 * The join and the filter have no reader left when no operator reads the virtual clock.
 * <pre>
 * virtual clock ---+
 *                  join -> filter -> map
 * data ------------+
 * </pre>
 * becomes
 * <pre>
 * virtual clock -> bounds ---+
 *                            window -> map
 * data ----------------------+
 * </pre>
 */
public class RewriteVirtualClockFilters extends CircuitCloneVisitor {
    final FindVirtualClockFilters analysis;
    /** key: an operator that reads a filter whose result windows compute;
     * value: the stream and the function that replace the input and the function of the operator. */
    final Map<DBSPOperator, Reader> readers = new HashMap<>();

    /** Replacement for the input and the function of an operator that reads a filter.
     * @param source   Stream with the data rows that the filter keeps.
     * @param function Function of the operator, applied to a data row. */
    record Reader(OutputPort source, DBSPClosureExpression function) {}

    public RewriteVirtualClockFilters(DBSPCompiler compiler, FindVirtualClockFilters analysis) {
        super(compiler, false);
        this.analysis = analysis;
    }

    /** The windows whose bounds are expressions over a virtual clock. */
    class VirtualClockWindows extends TemporalFilterWindows {
        /** Stream that holds the row of the virtual clock */
        final OutputPort clockRow;
        /** Parameter that holds the row of the virtual clock in the bounds */
        final DBSPParameter clock;

        VirtualClockWindows(OutputPort clockRow, DBSPParameter clock) {
            super(RewriteVirtualClockFilters.this.compiler, RewriteVirtualClockFilters.this::addOperator);
            this.clockRow = clockRow;
            this.clock = clock;
        }

        @Override
        DBSPType windowKeyType(DBSPType type) {
            // A bound is NULL while the virtual clock is NULL;
            // the runtime orders NULL before all keys
            return type.withMayBeNull(true);
        }

        @Override
        DBSPApplyOperator windowBounds(CalciteRelNode relNode, WindowBounds bounds, DBSPType windowKeyType) {
            WindowBound lower = bounds.lower();
            WindowBound upper = bounds.upper();
            CalciteObject node = lower != null ? lower.expression().getNode() : upper.expression().getNode();
            DBSPExpression none = windowKeyType.none();
            DBSPExpression max = windowKeyType.withMayBeNull(false).to(IsBoundedType.class).getMaxValue().some();
            DBSPCastExpression.CastType unsafe = DBSPCastExpression.CastType.SqlUnsafe;

            // A stream with one row that holds the two bounds
            DBSPTupleExpression row = new DBSPTupleExpression(
                    lower != null ? lower.expression().cast(node, windowKeyType, unsafe) : none,
                    upper != null ? upper.expression().cast(node, windowKeyType, unsafe) : max);
            DBSPTypeTupleBase rowType = row.getTypeAsTupleBase();
            DBSPMapOperator boundsRow = new DBSPMapOperator(
                    relNode, row.closure(this.clock), new DBSPTypeZSet(rowType), this.clockRow);
            this.addOperator.accept(boundsRow);

            // The bounds never decrease, so their maximum over time is their current value
            DBSPDifferentiateOperator diff = new DBSPDifferentiateOperator(relNode, boundsRow.outputPort());
            this.addOperator.accept(diff);
            DBSPVariablePath t = rowType.ref().var();
            DBSPExpression copy = new DBSPTupleExpression(
                    t.deref().field(0).applyCloneIfNeeded(), t.deref().field(1).applyCloneIfNeeded());
            DBSPExpression initial = new DBSPTupleExpression(none.deepCopy(), none.deepCopy());
            DBSPWaterlineOperator current = new DBSPWaterlineOperator(
                    relNode, initial.closure(), copy.closure(t, DBSPTypeRawTuple.EMPTY.ref().var()),
                    InsertLimiters.timestampMax(node, rowType), diff.outputPort());
            this.addOperator.accept(current);

            // A comparison with a NULL bound is not true for any row; a window with
            // two NULL bounds is empty, since the keys are never NULL
            DBSPVariablePath b = rowType.ref().var();
            List<DBSPExpression> unknown = new ArrayList<>();
            if (lower != null)
                unknown.add(b.deref().field(0).is_null());
            if (upper != null)
                unknown.add(b.deref().field(1).is_null());
            DBSPExpression anyUnknown = unknown.get(0);
            for (DBSPExpression u : unknown.subList(1, unknown.size()))
                anyUnknown = ExpressionCompiler.makeBinaryExpression(
                        node, DBSPTypeBool.create(false), DBSPOpcode.OR, anyUnknown, u);
            DBSPExpression lowerBound = new DBSPIfExpression(
                    node, anyUnknown, none.deepCopy(), b.deref().field(0).applyCloneIfNeeded());
            DBSPExpression upperBound = new DBSPIfExpression(
                    node, anyUnknown.deepCopy(), none.deepCopy(), b.deref().field(1).applyCloneIfNeeded());
            DBSPClosureExpression pair = new DBSPRawTupleExpression(node,
                    DBSPTypeTypedBox.wrapTypedBox(lowerBound, false),
                    DBSPTypeTypedBox.wrapTypedBox(upperBound, false))
                    .closure(node, b);
            DBSPApplyOperator result = new DBSPApplyOperator(relNode, pair, current.outputPort(), null);
            this.addOperator.accept(result);
            return result;
        }
    }

    /** If {@code join} is a join with a virtual clock, implement with windows the filters that read it,
     * for the readers of the filters that do not read the virtual clock. */
    @Override
    public void postorder(DBSPStreamJoinOperator join) {
        super.postorder(join);
        FindVirtualClockFilters.VirtualClockJoin clockJoin = this.analysis.joins.get(join);
        if (clockJoin == null)
            return;
        CalciteRelNode node = join.getRelNode();
        OutputPort clock = this.mapped(clockJoin.clockIsLeft() ? join.left() : join.right());
        OutputPort data = this.mapped(clockJoin.clockIsLeft() ? join.right() : join.left());
        DBSPDeindexOperator clockRow = new DBSPDeindexOperator(node, join.getNode(), clock);
        this.addOperator(clockRow);
        DBSPDeindexOperator dataRows = new DBSPDeindexOperator(node, join.getNode(), data);
        this.addOperator(dataRows);
        for (FindVirtualClockFilters.VirtualClockFilter filter : clockJoin.filters()) {
            VirtualClockWindows windows = new VirtualClockWindows(clockRow.outputPort(), filter.clock());
            DBSPSimpleOperator result = windows.implementTemporalFilters(
                    filter.filter().getRelNode(), dataRows.outputPort(), filter.data(), filter.conditions());
            for (Map.Entry<DBSPSimpleOperator, DBSPClosureExpression> reader : filter.readers().entrySet())
                this.readers.put(reader.getKey(), new Reader(result.outputPort(), reader.getValue()));
        }
    }

    /** Replace {@code operator} if it can read windows in place of a filter.
     * @return True if the operator was replaced. */
    boolean replaceReader(DBSPSimpleOperator operator) {
        Reader reader = this.readers.get(operator);
        if (reader == null)
            return false;
        DBSPSimpleOperator result = operator.with(
                reader.function(), operator.outputType, List.of(reader.source()), true)
                .to(DBSPSimpleOperator.class);
        this.map(operator, result);
        return true;
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        if (!this.replaceReader(operator))
            super.postorder(operator);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        if (!this.replaceReader(operator))
            super.postorder(operator);
    }
}
