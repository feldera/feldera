package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.SqlUnnestOperator;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.Locale;

/** The UNNEST operator.  Same as Calcite's {@link SqlUnnestOperator}, except that the names of the
 * columns KEY, VALUE, and ORDINALITY are in lower case, like the unquoted identifiers of a program. */
public class SqlLowercaseUnnestOperator extends SqlUnnestOperator {
    public static final SqlLowercaseUnnestOperator UNNEST = new SqlLowercaseUnnestOperator(false);
    public static final SqlLowercaseUnnestOperator UNNEST_WITH_ORDINALITY = new SqlLowercaseUnnestOperator(true);

    private SqlLowercaseUnnestOperator(boolean withOrdinality) {
        super(withOrdinality);
    }

    @Override
    public RelDataType inferReturnType(SqlOperatorBinding binding) {
        RelDataType type = super.inferReturnType(binding);
        boolean isMap = unwrapOperandType(binding.getOperandType(0)).getSqlTypeName() == SqlTypeName.MAP;
        int ordinality = this.withOrdinality ? type.getFieldCount() - 1 : -1;
        RelDataTypeFactory.Builder builder = binding.getTypeFactory().builder();
        for (RelDataTypeField field : type.getFieldList()) {
            String name = field.getName();
            // The other columns can be fields of a ROW, with names from the program
            if (isMap || field.getIndex() == ordinality)
                name = name.toLowerCase(Locale.ROOT);
            builder.add(name, field.getType());
        }
        return builder.build();
    }
}
