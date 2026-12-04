package org.dbsp.sqlCompiler.compiler.visitors.outer.rowNumber;

import org.dbsp.sqlCompiler.circuit.operator.DBSPRowNumberOperator;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** The abstract value of an expression in {@link RowNumberTypeInnerVisitor}, or of the rows of a
 * port in {@link RowNumberTypes}: an {@link AbstractRowType}, a tuple of abstract values, or
 * {@link DontCare}. */
sealed interface RowTypeValue
        permits RowTypeValue.AbstractRowType, RowTypeValue.Tuple, RowTypeValue.DontCare {
    /** Adds to {@code result} the {@link AbstractRowType} values that this abstract value holds. */
    void addRowNumberValues(Set<AbstractRowType> result);

    /** The abstract value of a field of a tuple that has this abstract value. */
    RowTypeValue field(int index);

    /** The {@link AbstractRowType} values that this abstract value holds. */
    default Set<AbstractRowType> rowNumberValues() {
        Set<AbstractRowType> result = new HashSet<>();
        this.addRowNumberValues(result);
        return result;
    }

    /** The value that two abstract values have in common, field by field. */
    static RowTypeValue meet(RowTypeValue left, RowTypeValue right) {
        if (left.equals(right))
            return left;
        if (left instanceof Tuple l && right instanceof Tuple r && l.fields().size() == r.fields().size()) {
            List<RowTypeValue> fields = new ArrayList<>();
            for (int i = 0; i < l.fields().size(); i++)
                fields.add(meet(l.fields().get(i), r.fields().get(i)));
            return new Tuple(fields);
        }
        return DontCare.INSTANCE;
    }

    /** The abstract value of the numbers of a row number operator.  Each row number operator has
     * its own abstract value. */
    record AbstractRowType(DBSPRowNumberOperator operator) implements RowTypeValue {
        @Override
        public void addRowNumberValues(Set<AbstractRowType> result) {
            result.add(this);
        }

        @Override
        public RowTypeValue field(int index) {
            throw new InternalCompilerError("Field " + index + " of a row number");
        }
    }

    /** The abstract value of an expression that the analysis does not track: it holds no
     * {@link AbstractRowType} values. */
    record DontCare() implements RowTypeValue {
        static final DontCare INSTANCE = new DontCare();

        @Override
        public void addRowNumberValues(Set<AbstractRowType> result) {}

        @Override
        public RowTypeValue field(int index) {
            return this;
        }
    }

    /** A tuple, with the abstract value of each field */
    record Tuple(List<RowTypeValue> fields) implements RowTypeValue {
        @Override
        public void addRowNumberValues(Set<AbstractRowType> result) {
            for (RowTypeValue field : this.fields)
                field.addRowNumberValues(result);
        }

        @Override
        public RowTypeValue field(int index) {
            return this.fields.get(index);
        }
    }
}
