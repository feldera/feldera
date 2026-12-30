package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlTypeTransforms;

/** Returns its argument, an interval.  Fails at runtime if the argument is NULL or not positive.
 * SQL programs cannot call this function. */
public class AssertPositiveIntervalFunction extends SqlFunction {
    public static final String NAME = "assert_positive_interval";
    public static final AssertPositiveIntervalFunction INSTANCE = new AssertPositiveIntervalFunction();

    private AssertPositiveIntervalFunction() {
        super(NAME, SqlKind.OTHER_FUNCTION,
                ReturnTypes.ARG0.andThen(SqlTypeTransforms.TO_NOT_NULLABLE), null,
                OperandTypes.INTERVAL, SqlFunctionCategory.SYSTEM);
    }
}
