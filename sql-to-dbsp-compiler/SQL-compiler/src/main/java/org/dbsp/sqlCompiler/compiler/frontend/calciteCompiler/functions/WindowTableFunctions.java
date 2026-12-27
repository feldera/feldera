package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlHopTableFunction;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.SqlTumbleTableFunction;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.validate.SqlNameMatcher;

import java.util.Objects;

/** The TUMBLE and HOP table functions.  In Calcite the type of the columns window_start and
 * window_end is always TIMESTAMP; these functions give them the type of the time column. */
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

    public static final SqlTumbleTableFunction TUMBLE = new SqlTumbleTableFunction() {
        @Override
        public SqlReturnTypeInference getRowTypeInference() {
            return WindowTableFunctions::rowType;
        }
    };

    public static final SqlHopTableFunction HOP = new SqlHopTableFunction() {
        @Override
        public SqlReturnTypeInference getRowTypeInference() {
            return WindowTableFunctions::rowType;
        }
    };
}
