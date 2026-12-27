package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlHopTableFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.SqlSessionTableFunction;
import org.apache.calcite.sql.SqlTumbleTableFunction;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.validate.SqlNameMatcher;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.util.Utilities;

import java.util.Objects;

/** The TUMBLE, HOP, and SESSION table functions.  Calcite accepts a time DESCRIPTOR with any number
 * of columns; these functions accept only one column.  In Calcite the type of the columns
 * window_start and window_end is always TIMESTAMP; TUMBLE and HOP give them the type of the time
 * column. */
public class WindowTableFunctions {
    private WindowTableFunctions() {}

    /** Type of the result: the columns of the input table, window_start, and window_end */
    static RelDataType rowType(SqlOperatorBinding binding) {
        RelDataTypeFactory factory = binding.getTypeFactory();
        RelDataType input = binding.getOperandType(0);
        // The second operand is DESCRIPTOR(timecol)
        SqlCallBinding callBinding = (SqlCallBinding) binding;
        SqlCall descriptor = (SqlCall) callBinding.operand(1);
        String timeColumn = ((SqlIdentifier) descriptor.operand(0)).getSimple();
        SqlNameMatcher matcher = callBinding.getValidator().getCatalogReader().nameMatcher();
        RelDataTypeField timeField = Objects.requireNonNull(matcher.field(input, timeColumn));
        RelDataType timeType = factory.createTypeWithNullability(timeField.getType(), false);
        return factory.builder()
                .kind(input.getStructKind())
                .addAll(input.getFieldList())
                .add("window_start", timeType)
                .add("window_end", timeType)
                .build();
    }

    /** True if the DESCRIPTOR of the time column has exactly one column */
    static boolean hasOneTimeColumn(SqlCallBinding binding, boolean throwOnFailure) {
        SqlNode descriptor = binding.operand(1);
        if (descriptor.getKind() != SqlKind.DESCRIPTOR || ((SqlCall) descriptor).operandCount() == 1)
            // Calcite reports an operand that is not a DESCRIPTOR
            return true;
        if (throwOnFailure)
            throw new CompilationError("The time DESCRIPTOR of " +
                    Utilities.singleQuote(binding.getOperator().getName()) + " must have exactly one column",
                    CalciteObject.create(descriptor));
        return false;
    }

    public static final SqlTumbleTableFunction TUMBLE = new SqlTumbleTableFunction() {
        @Override
        public SqlReturnTypeInference getRowTypeInference() {
            return WindowTableFunctions::rowType;
        }

        @Override
        public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
            return hasOneTimeColumn(binding, throwOnFailure) &&
                    super.checkOperandTypes(binding, throwOnFailure);
        }
    };

    public static final SqlHopTableFunction HOP = new SqlHopTableFunction() {
        @Override
        public SqlReturnTypeInference getRowTypeInference() {
            return WindowTableFunctions::rowType;
        }

        @Override
        public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
            return hasOneTimeColumn(binding, throwOnFailure) &&
                    super.checkOperandTypes(binding, throwOnFailure);
        }
    };

    public static final SqlSessionTableFunction SESSION = new SqlSessionTableFunction() {
        @Override
        public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
            return hasOneTimeColumn(binding, throwOnFailure) &&
                    super.checkOperandTypes(binding, throwOnFailure);
        }
    };
}
