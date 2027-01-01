package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlBitOpAggFunction;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlTypeFamily;

/** The BIT_AND, BIT_OR, and BIT_XOR aggregate functions.  Differ from Calcite, which does not accept
 * unsigned integers. */
// TODO: use the Calcite functions when https://issues.apache.org/jira/browse/CALCITE-8141 is fixed
public class SqlBitAggregateFunction extends SqlBitOpAggFunction {
    private static final SqlOperandTypeChecker OPERAND_TYPES = OperandTypes.INTEGER
            .or(OperandTypes.family(SqlTypeFamily.UNSIGNED_NUMERIC))
            .or(OperandTypes.BINARY);

    public static final SqlBitAggregateFunction BIT_AND = new SqlBitAggregateFunction(SqlKind.BIT_AND);
    public static final SqlBitAggregateFunction BIT_OR = new SqlBitAggregateFunction(SqlKind.BIT_OR);
    public static final SqlBitAggregateFunction BIT_XOR = new SqlBitAggregateFunction(SqlKind.BIT_XOR);

    private SqlBitAggregateFunction(SqlKind kind) {
        super(kind);
    }

    @Override
    public SqlOperandTypeChecker getOperandTypeChecker() {
        return OPERAND_TYPES;
    }

    @Override
    public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
        return OPERAND_TYPES.checkOperandTypes(binding, throwOnFailure);
    }

    @Override
    public String getAllowedSignatures(String name) {
        return OPERAND_TYPES.getAllowedSignatures(this, name).trim();
    }
}
