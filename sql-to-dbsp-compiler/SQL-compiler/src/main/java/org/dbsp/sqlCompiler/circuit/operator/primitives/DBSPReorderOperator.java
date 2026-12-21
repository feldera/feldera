package org.dbsp.sqlCompiler.circuit.operator.primitives;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPUnaryOperator;
import org.dbsp.sqlCompiler.circuit.operator.IPrimitive;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPNoComparatorExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** Orders the values of each key of an indexed Z-set by a comparator, the function of this
 * operator: the output holds each value with the columns that the comparator reads first, then
 * the other columns, and the runtime sorts the first ones in the directions of the comparator.
 * The output type can make some value columns nullable.  The changes pass through with the same
 * weights. */
public final class DBSPReorderOperator extends DBSPUnaryOperator implements IPrimitive {
    /** One column of the order: a column of the input value, its direction, and the place of
     * NULL. */
    public record SortKey(int column, boolean descending, boolean nullsFirst) {}

    /** The output value columns that the output type makes nullable. */
    public final List<Integer> nullable;

    /** The columns of 'comparator', the most significant first.  A column that the comparator
     * compares twice keeps its first place: its second comparison never decides. */
    private static List<SortKey> sortKeys(DBSPComparatorExpression comparator) {
        List<SortKey> leastSignificantFirst = new ArrayList<>();
        DBSPComparatorExpression current = comparator;
        while (current.is(DBSPFieldComparatorExpression.class)) {
            DBSPFieldComparatorExpression field = current.to(DBSPFieldComparatorExpression.class);
            leastSignificantFirst.add(new SortKey(field.fieldNo, !field.ascending, field.nullsFirst));
            // The source compares first
            current = field.source;
        }
        DBSPComparatorExpression last = current;
        Utilities.enforce(last.is(DBSPNoComparatorExpression.class),
                () -> "Reorder comparator " + comparator + " is not a chain of columns: " + last);
        Collections.reverse(leastSignificantFirst);
        List<SortKey> result = new ArrayList<>();
        Set<Integer> columns = new HashSet<>();
        for (SortKey key : leastSignificantFirst)
            if (columns.add(key.column))
                result.add(key);
        return result;
    }

    /** For each value column of the output, the value column of 'input' that it holds: the
     * columns of 'comparator' first, then the other columns in input order. */
    private static List<Integer> columns(DBSPTypeIndexedZSet input, DBSPComparatorExpression comparator) {
        List<Integer> result = new ArrayList<>(Linq.map(DBSPReorderOperator.sortKeys(comparator), SortKey::column));
        int size = input.elementType.to(DBSPTypeTupleBase.class).size();
        for (int column = 0; column < size; column++)
            if (!result.contains(column))
                result.add(column);
        return result;
    }

    /** 'input' with the value columns in the order of
     * {@link #columns(DBSPTypeIndexedZSet, DBSPComparatorExpression)}, and the output value
     * columns in 'nullable' nullable. */
    private static DBSPTypeIndexedZSet collate(
            DBSPTypeIndexedZSet input, DBSPComparatorExpression comparator, List<Integer> nullable) {
        DBSPTypeTupleBase value = input.elementType.to(DBSPTypeTupleBase.class);
        List<Integer> columns = DBSPReorderOperator.columns(input, comparator);
        List<DBSPType> fields = new ArrayList<>(Linq.map(columns, value::getFieldType));
        Utilities.enforce(new HashSet<>(nullable).size() == nullable.size(),
                () -> "Reorder makes a column nullable twice: " + nullable);
        for (int column : nullable) {
            Utilities.enforce(0 <= column && column < fields.size(),
                    () -> "Reorder makes column " + column + " of " + fields.size() + " nullable");
            fields.set(column, fields.get(column).withMayBeNull(true));
        }
        return new DBSPTypeIndexedZSet(input.getNode(), input.keyType, value.makeRelatedTupleType(fields));
    }

    public DBSPReorderOperator(CalciteRelNode node, DBSPComparatorExpression comparator,
                               List<Integer> nullable, OutputPort input) {
        super(node, "reorder", comparator,
                DBSPReorderOperator.collate(input.getOutputIndexedZSetType(), comparator, nullable), input);
        this.nullable = List.copyOf(nullable);
    }

    public List<SortKey> sortKeys() {
        return DBSPReorderOperator.sortKeys(this.getFunction().to(DBSPComparatorExpression.class));
    }

    public List<Integer> columns() {
        DBSPComparatorExpression comparator = this.getFunction().to(DBSPComparatorExpression.class);
        return DBSPReorderOperator.columns(this.input().getOutputIndexedZSetType(), comparator);
    }

    @Override
    protected StreamKind computeOutputKind() {
        this.requireInputAmong(0, StreamKind.DELTA);
        return StreamKind.DELTA;
    }

    /** Reorders that make different columns nullable have different output types. */
    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPReorderOperator reorder = other.as(DBSPReorderOperator.class);
        return reorder != null && this.outputType.sameType(reorder.outputType);
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType)) {
            DBSPComparatorExpression comparator = Objects.requireNonNull(function).to(DBSPComparatorExpression.class);
            return new DBSPReorderOperator(this.getRelNode(), comparator, this.nullable, newInputs.get(0))
                    .copyAnnotations(this);
        }
        return this;
    }

    @Override
    public void accept(CircuitVisitor visitor) {
        visitor.push(this);
        VisitDecision decision = visitor.preorder(this);
        if (!decision.stop())
            visitor.postorder(this);
        visitor.pop(this);
    }

    @SuppressWarnings("unused")
    public static DBSPReorderOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = commonInfoFromJson(node, decoder);
        DBSPComparatorExpression comparator = info.getFunction().to(DBSPComparatorExpression.class);
        OutputPort input = info.getInput(0);
        // The columns that the output type makes nullable and the input does not
        DBSPTypeIndexedZSet inputType = input.getOutputIndexedZSetType();
        DBSPTypeTupleBase reordered = DBSPReorderOperator.collate(inputType, comparator, List.of())
                .elementType.to(DBSPTypeTupleBase.class);
        DBSPTypeIndexedZSet outputType = info.outputType().to(DBSPTypeIndexedZSet.class);
        DBSPTypeTupleBase output = outputType.elementType.to(DBSPTypeTupleBase.class);
        List<Integer> nullable = new ArrayList<>();
        for (int column = 0; column < output.size(); column++)
            if (output.getFieldType(column).mayBeNull && !reordered.getFieldType(column).mayBeNull)
                nullable.add(column);
        return new DBSPReorderOperator(CalciteEmptyRel.INSTANCE, comparator, nullable, input)
                .addAnnotations(info.annotations(), DBSPReorderOperator.class);
    }
}
