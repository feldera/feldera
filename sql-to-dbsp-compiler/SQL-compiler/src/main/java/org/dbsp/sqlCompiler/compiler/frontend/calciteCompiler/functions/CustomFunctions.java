package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions;

import org.apache.calcite.avatica.util.TimeUnitRange;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.SqlBinaryOperator;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCallBinding;
import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlOperandCountRange;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorBinding;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.type.SqlOperandCountRanges;
import org.apache.calcite.sql.type.SqlOperandTypeChecker;
import org.apache.calcite.sql.type.SqlReturnTypeInference;
import org.apache.calcite.sql.type.SqlSingleOperandTypeChecker;
import org.apache.calcite.sql.type.SqlTypeFamily;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeTransforms;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.util.Util;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeDecimal;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import org.apache.calcite.avatica.util.TimeUnit;

import static java.util.Objects.requireNonNull;
import static org.apache.calcite.sql.type.OperandTypes.*;
import static org.apache.calcite.util.Static.RESOURCE;

/** Several functions that we define and add to the existing ones.
 * A function that replaces one from the Calcite {@link SqlStdOperatorTable} with the same name
 * needs the Calcite function hidden in {@link CalciteFunctions#getFunctions}. */
public class CustomFunctions {
    private final List<NonOptimizedFunction> functions;
    private final HashMap<ProgramIdentifier, ExternalFunction> udf;
    private final HashMap<ProgramIdentifier, SqlUserDefinedAggregationFunction> aggregates;

    public CustomFunctions() {
        this.functions = new ArrayList<>();
        // keep this sorted for faster search
        this.functions.add(AbsFunction.INSTANCE);
        this.functions.add(ArrayContainsFunction.INSTANCE);
        this.functions.add(ArrayExcept.INSTANCE);
        this.functions.add(ArrayExistsFunction.INSTANCE);
        this.functions.add(ArrayFilterFunction.INSTANCE);
        this.functions.add(ArrayFlattenFunction.INSTANCE);
        this.functions.add(ArrayInsertFunction.INSTANCE);
        this.functions.add(ArrayIntersect.INSTANCE);
        this.functions.add(ArrayPositionFunction.INSTANCE);
        this.functions.add(ArrayRemoveFunction.INSTANCE);
        this.functions.add(ArraySliceFunction.INSTANCE);
        this.functions.add(ArrayTransformFunction.INSTANCE);
        this.functions.add(ArrayUnion.INSTANCE);
        this.functions.add(ArraysOverlapFunction.INSTANCE);
        this.functions.add(Bin2Utf8Function.INSTANCE);
        this.functions.add(BlackboxFunction.INSTANCE);
        this.functions.add(BroundFunction.INSTANCE);
        this.functions.add(ChrFunction.INSTANCE);
        this.functions.add(ConnectorMetadataFunction.INSTANCE);
        this.functions.add(ConvertTimezoneFunction.INSTANCE);
        this.functions.add(DateDiffFunction.INSTANCE);
        this.functions.add(DivNullFunction.INSTANCE);
        this.functions.add(FiniteOrNullFunction.INSTANCE);
        this.functions.add(FormatDateFunction.INSTANCE);
        this.functions.add(FormatTimestampFunction.INSTANCE);
        this.functions.add(FormatTimeFunction.INSTANCE);
        this.functions.add(GreatestNonNullsFunction.INSTANCE);
        this.functions.add(GunzipFunction.INSTANCE);
        this.functions.add(HaversineKmFunction.INSTANCE);
        this.functions.add(InitcapSpacesFunction.INSTANCE);
        this.functions.add(JsonEachFunction.BIGINT);
        this.functions.add(JsonEachFunction.BOOLEAN);
        this.functions.add(JsonEachFunction.DATE);
        this.functions.add(JsonEachFunction.STRING);
        this.functions.add(JsonEachFunction.TIME);
        this.functions.add(JsonEachFunction.TIMESTAMP);
        this.functions.add(JsonKeysFunction.KEYS);
        this.functions.add(JsonKeysFunction.OBJECT_KEYS);
        this.functions.add(LeastNonNullsFunction.INSTANCE);
        this.functions.add(PadFunction.LPAD);
        this.functions.add(MakeDateFunction.INSTANCE);
        this.functions.add(MakeTimeFunction.INSTANCE);
        this.functions.add(MakeTimestampFunction.INSTANCE);
        this.functions.add(MapKeysFunction.INSTANCE);
        this.functions.add(MapValuesFunction.INSTANCE);
        this.functions.add(ModFunction.INSTANCE);
        this.functions.add(NowFunction.INSTANCE);
        this.functions.add(ParseDateFunction.INSTANCE);
        this.functions.add(ParseJsonFunction.INSTANCE);
        this.functions.add(ParseTimeFunction.INSTANCE);
        this.functions.add(ParseTimestampFunction.INSTANCE);
        this.functions.add(RegexpReplaceFunction.INSTANCE);
        this.functions.add(RlikeFunction.INSTANCE);
        this.functions.add(RoundFunction.INSTANCE);
        this.functions.add(PadFunction.RPAD);
        this.functions.add(SqlSafeCastFunction.INSTANCE);
        this.functions.add(SequenceFunction.INSTANCE);
        this.functions.add(SignFunction.INSTANCE);
        this.functions.add(SplitPartFunction.INSTANCE);
        this.functions.add(TimestampAddFunction.INSTANCE);
        this.functions.add(ToIntFunction.INSTANCE);
        this.functions.add(ToJsonFunction.INSTANCE);
        this.functions.add(TruncFunction.INSTANCE);
        this.functions.add(TryParseJsonFunction.INSTANCE);
        this.functions.add(VariantFilterFunction.DEEP);
        this.functions.add(VariantFilterFunction.INSTANCE);
        this.functions.add(VariantMapFunction.DEEP);
        this.functions.add(VariantMapFunction.INSTANCE);
        this.functions.add(VariantMergeFunction.INSTANCE);
        this.functions.add(XxHashFunction.INSTANCE);
        this.udf = new HashMap<>();
        this.aggregates = new HashMap<>();
    }

    /** Make a copy of the other object */
    public CustomFunctions(CustomFunctions other) {
        this.functions = new ArrayList<>(other.functions);
        this.udf = new HashMap<>(other.udf);
        this.aggregates = new HashMap<>(other.aggregates);
    }

    public Collection<? extends FunctionDocumentation.FunctionDescription> getDescriptions() {
        return this.functions;
    }

    /** Function that has no implementation for the optimizer */
    static abstract class NonOptimizedFunction extends SqlFunction
        implements FunctionDocumentation.FunctionDescription
    {
        final String documentationFile;
        final String testedBy;

        public NonOptimizedFunction(
                String name, SqlKind kind,
                @org.checkerframework.checker.nullness.qual.Nullable SqlReturnTypeInference returnTypeInference,
                @org.checkerframework.checker.nullness.qual.Nullable SqlOperandTypeChecker operandTypeChecker,
                SqlFunctionCategory category,
                String documentationFile,
                String testedBy) {
            // The lowerCase here should match the parserConfig.unquotedCasing
            super(name.toLowerCase(), kind, returnTypeInference, null, operandTypeChecker, category);
            this.documentationFile = documentationFile;
            this.testedBy = testedBy;
        }

        public NonOptimizedFunction(
                String name,
                @org.checkerframework.checker.nullness.qual.Nullable SqlReturnTypeInference returnTypeInference,
                @org.checkerframework.checker.nullness.qual.Nullable SqlOperandTypeChecker operandTypeChecker,
                SqlFunctionCategory category,
                String documentationFile,
                String testedBy) {
            this(name, SqlKind.OTHER_FUNCTION, returnTypeInference,
                    operandTypeChecker, category, documentationFile, testedBy);
        }

        @Override
        public boolean isDeterministic() {
            // Pretend that the function is not deterministic, so that the constant
            // folding code never tries to optimize it.
            return false;
        }

        @Override
        public String functionName() {
            return this.getName();
        }

        @Override
        public String documentation() {
            return this.documentationFile;
        }

        @Override
        public boolean aggregate() {
            return false;
        }

        @Override
        public String testedBy() {
            return this.testedBy;
        }
    }

    public static final SqlSingleOperandTypeChecker ALL_INTEGERS =
            family(SqlTypeFamily.INTEGER).or(family(SqlTypeFamily.UNSIGNED_NUMERIC));

    /** A clone of a Calcite SqlLibraryOperator function, but which is non-optimized */
    static abstract class CalciteFunctionClone extends NonOptimizedFunction {
        public CalciteFunctionClone(String name, SqlFunction calciteFunction, String documentationFile, String testedBy) {
            super(name, calciteFunction.kind,
                    calciteFunction.getReturnTypeInference(), calciteFunction.getOperandTypeChecker(),
                    calciteFunction.getFunctionType(), documentationFile, testedBy);
        }

        public CalciteFunctionClone(SqlFunction calciteFunction, String documentationFile, String testedBy) {
            this(calciteFunction.getName(), calciteFunction, documentationFile, testedBy);
        }
    }

    static class AbsFunction extends CalciteFunctionClone {
        static final AbsFunction INSTANCE = new AbsFunction();

        // Cannot be folded by Calcite, which computes the ABS of the minimum integer as the minimum integer
        private AbsFunction() {
            super(SqlStdOperatorTable.ABS, "decimal#abs,float#abs,integer#abs,datetime#abs", """
                    runtime_aggtest/illarg_tests2/test_numeric_type_fn.py|
                    runtime_aggtest/unsigned_int_tests/test_un_int_arith_fn.py""");
        }
    }

    static class ChrFunction extends CalciteFunctionClone {
        static final ChrFunction INSTANCE = new ChrFunction();

        // Cannot be folded by Calcite, which builds a character outside the
        // Basic Multilingual Plane as two UTF-16 code units
        private ChrFunction() {
            super(SqlLibraryOperators.CHR, "string#chr", FunctionDocumentation.NO_FILE);
        }
    }

    static class MapKeysFunction extends CalciteFunctionClone {
        static final MapKeysFunction INSTANCE = new MapKeysFunction();

        // Cannot be folded by Calcite since the result order is not deterministic in Calcite
        private MapKeysFunction() {
            super(SqlLibraryOperators.MAP_KEYS, "map#map_keys", "runtime_aggtest/illarg_tests/test_arr_map_type_fn.py");
        }
    }

    static class MapValuesFunction extends CalciteFunctionClone {
        static final MapValuesFunction INSTANCE = new MapValuesFunction();

        // Cannot be folded by Calcite since the result order is not deterministic in Calcite
        private MapValuesFunction() {
            super(SqlLibraryOperators.MAP_VALUES, "map#map_values", FunctionDocumentation.NO_FILE);
        }
    }

    static class FormatDateFunction extends CalciteFunctionClone {
        static final FormatDateFunction INSTANCE = new FormatDateFunction();

        private FormatDateFunction() {
            super(SqlLibraryOperators.FORMAT_DATE, "datetime#format_date", FunctionDocumentation.NO_FILE);
        }
    }

    static class FormatTimestampFunction extends NonOptimizedFunction {
        static final FormatTimestampFunction INSTANCE = new FormatTimestampFunction();

        private FormatTimestampFunction() {
            super("FORMAT_TIMESTAMP",
                    ReturnTypes.VARCHAR.andThen(SqlTypeTransforms.TO_NULLABLE),
                    OperandTypes.sequence("FORMAT_TIMESTAMP(<CHARACTER>, <TIMESTAMP>)",
                            OperandTypes.CHARACTER, OperandTypes.TIMESTAMP),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "datetime#format_timestamp",
                    FunctionDocumentation.NO_FILE
            );
        }
    }

    static class MakeDateFunction extends NonOptimizedFunction {
        static final MakeDateFunction INSTANCE = new MakeDateFunction();

        private MakeDateFunction() {
            super("MAKE_DATE",
                    ReturnTypes.DATE.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.sequence("MAKE_DATE(<INTEGER>, <INTEGER>, <INTEGER>)",
                            ALL_INTEGERS, ALL_INTEGERS, ALL_INTEGERS),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "datetime#make_date",
                    FunctionDocumentation.NO_FILE
            );
        }
    }

    static class MakeTimeFunction extends NonOptimizedFunction {
        static final MakeTimeFunction INSTANCE = new MakeTimeFunction();

        private MakeTimeFunction() {
            super("MAKE_TIME",
                    ReturnTypes.TIME.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.sequence("MAKE_TIME(<INTEGER>, <INTEGER>, <NUMERIC>)",
                            ALL_INTEGERS, ALL_INTEGERS, NUMERIC),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "datetime#make_time",
                    FunctionDocumentation.NO_FILE
            );
        }
    }

    static class MakeTimestampFunction extends NonOptimizedFunction {
        static final MakeTimestampFunction INSTANCE = new MakeTimestampFunction();

        private MakeTimestampFunction() {
            super("MAKE_TIMESTAMP",
                    ReturnTypes.TIMESTAMP.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.sequence("MAKE_TIMESTAMP(<INTEGER>, <INTEGER>, <INTEGER>, <INTEGER>, <INTEGER>, <NUMERIC>)",
                            ALL_INTEGERS, ALL_INTEGERS, ALL_INTEGERS, ALL_INTEGERS, ALL_INTEGERS, NUMERIC),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "datetime#make_timestamp",
                    FunctionDocumentation.NO_FILE
            );
        }
    }

    /** The MOD function of Calcite, extended to REAL and DOUBLE operands */
    public static class ModFunction extends NonOptimizedFunction {
        public static final ModFunction INSTANCE = new ModFunction();

        private ModFunction() {
            super("MOD", SqlKind.MOD, ModFunction::returnType, new ModOperandTypes(),
                    SqlFunctionCategory.NUMERIC, "integer#mod",
                    """
                    runtime_aggtest/negative_tests/test_neg_arithmetic.py|
                    runtime_aggtest/illarg_tests2/test_numeric_type_fn.py|
                    runtime_aggtest/unsigned_int_tests/test_un_int_arith_fn.py""");
        }

        /** True if the result is a floating point value */
        public static boolean isApproximate(List<RelDataType> operandTypes) {
            return Linq.any(operandTypes, SqlTypeUtil::isApproximateNumeric);
        }

        static RelDataType returnType(SqlOperatorBinding binding) {
            SqlReturnTypeInference inference = isApproximate(binding.collectOperandTypes()) ?
                    ReturnTypes.LEAST_RESTRICTIVE : ReturnTypes.NULLABLE_MOD;
            return Objects.requireNonNull(inference.inferReturnType(binding));
        }
    }

    /** Checks the operands of {@link DateDiffFunction} */
    static class DateDiffOperandTypes implements SqlOperandTypeChecker {
        static final SqlOperandTypeChecker DATES =
                family(SqlTypeFamily.ANY, SqlTypeFamily.DATE, SqlTypeFamily.DATE);

        @Override
        public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
            // The implicit cast of a TIMESTAMP to DATE loses the hours
            if (binding.operand(0) instanceof SqlIntervalQualifier unit
                    && unit.timeUnitRange == TimeUnitRange.HOUR
                    && (SqlTypeUtil.isTimestamp(binding.getOperandType(1)) ||
                        SqlTypeUtil.isTimestamp(binding.getOperandType(2)))) {
                if (throwOnFailure)
                    throw binding.newValidationSignatureError();
                return false;
            }
            return DATES.checkOperandTypes(binding, throwOnFailure);
        }

        @Override
        public SqlOperandCountRange getOperandCountRange() {
            return SqlOperandCountRanges.of(3);
        }

        @Override
        public String getAllowedSignatures(SqlOperator op, String opName) {
            return "DATEDIFF(<unit>, <DATE>, <DATE>)\nTIMESTAMPDIFF(<unit>, <TIMESTAMP>, <TIMESTAMP>)";
        }
    }

    /** Calcite's DATEDIFF accepts TIMESTAMP values for HOUR, but ignores their time */
    static class DateDiffFunction extends NonOptimizedFunction {
        static final DateDiffFunction INSTANCE = new DateDiffFunction();

        private DateDiffFunction() {
            super("DATEDIFF", SqlKind.TIMESTAMP_DIFF, SqlLibraryOperators.DATEDIFF.getReturnTypeInference(),
                    new DateDiffOperandTypes(), SqlFunctionCategory.TIMEDATE,
                    "datetime#date_timestampdiff,datetime#timestamp_timestampdiff", FunctionDocumentation.NO_FILE);
        }

        // Copied from Calcite's DATEDIFF
        @Override
        public void validateCall(SqlCall call, SqlValidator validator,
                                 SqlValidatorScope scope, SqlValidatorScope operandScope) {
            super.validateCall(call, validator, scope, operandScope);
            SqlIntervalQualifier unit = call.operand(0);
            validator.validateTimeFrame(unit);
            if (unit.timeFrameName == null && unit.timeUnitRange.startUnit.multiplier == null)
                // Some units, such as DOW, cannot be used in date arithmetic
                throw validator.newValidationError(unit, RESOURCE.invalidTimeFrameInOperation(
                        unit.timeUnitRange.toString(), this.getName()));
        }
    }

    /** Checks the operands of {@link ModFunction} and {@link PercentRemainderOperator} */
    static class ModOperandTypes implements SqlOperandTypeChecker {
        @Override
        public boolean checkOperandTypes(SqlCallBinding binding, boolean throwOnFailure) {
            SqlOperandTypeChecker checker = ModFunction.isApproximate(binding.collectOperandTypes()) ?
                    OperandTypes.NUMERIC_NUMERIC : OperandTypes.EXACT_NUMERIC_EXACT_NUMERIC;
            return checker.checkOperandTypes(binding, throwOnFailure);
        }

        @Override
        public SqlOperandCountRange getOperandCountRange() {
            return SqlOperandCountRanges.of(2);
        }

        @Override
        public String getAllowedSignatures(SqlOperator op, String opName) {
            return OperandTypes.NUMERIC_NUMERIC.getAllowedSignatures(op, opName);
        }
    }

    /** The % operator: another syntax for {@link ModFunction} */
    public static class PercentRemainderOperator extends SqlBinaryOperator {
        public static final PercentRemainderOperator INSTANCE = new PercentRemainderOperator();

        private PercentRemainderOperator() {
            // Same precedence as the Calcite operator
            super("%", SqlKind.MOD, 60, true, ModFunction::returnType, null, new ModOperandTypes());
        }
    }

    /** Calcite gives ROUND the type of its argument, which may be one digit too short: ROUND(9.9) is 10 */
    static class RoundFunction extends NonOptimizedFunction {
        static final RoundFunction INSTANCE = new RoundFunction();

        private RoundFunction() {
            super("ROUND", RoundFunction::returnType, OperandTypes.NUMERIC.or(OperandTypes.NUMERIC_INT32),
                    SqlFunctionCategory.NUMERIC,
                    "float#round,float#round2,decimal#round,decimal#round2",
                    """
                    runtime_aggtest/illarg_tests2/test_numeric_type_fn.py|
                    runtime_aggtest/unsigned_int_tests/test_un_int_arith_fn.py""");
        }

        static RelDataType returnType(SqlOperatorBinding binding) {
            if (binding.getOperandCount() == 1)
                // A DECIMAL result has no fraction, so it has space for the additional digit
                return requireNonNull(ReturnTypes.ARG0_OR_EXACT_NO_SCALE.inferReturnType(binding));
            RelDataType type = requireNonNull(ReturnTypes.ARG0_NULLABLE.inferReturnType(binding));
            return SqlTypeUtil.isDecimal(type) ? addDigit(binding.getTypeFactory(), type) : type;
        }

        /** The DECIMAL type with the scale of {@code type} and one more digit, if there is such a type */
        static RelDataType addDigit(RelDataTypeFactory factory, RelDataType type) {
            int precision = Math.min(type.getPrecision() + 1, DBSPTypeDecimal.MAX_PRECISION);
            RelDataType result = factory.createSqlType(SqlTypeName.DECIMAL, precision, type.getScale());
            return factory.createTypeWithNullability(result, type.isNullable());
        }
    }

    /** Another name for TRUNCATE.  Calcite's TRUNC converts integers to DOUBLE. */
    static class TruncFunction extends CalciteFunctionClone {
        static final TruncFunction INSTANCE = new TruncFunction();

        private TruncFunction() {
            super("TRUNC", SqlStdOperatorTable.TRUNCATE, "decimal#trunc,float#trunc",
                    """
                    runtime_aggtest/illarg_tests2/test_{date_time_fn,numeric_type_fn}.py|
                    runtime_aggtest/unsigned_int_tests/test_un_int_arith_fn.py""");
        }
    }

    /** Calcite gives TIMESTAMPADD of milliseconds, microseconds, or nanoseconds to a DATE the type DATE,
     * which loses the time */
    // TODO: use the Calcite function when https://issues.apache.org/jira/browse/CALCITE-8129 is fixed
    public static class TimestampAddFunction extends NonOptimizedFunction {
        public static final TimestampAddFunction INSTANCE = new TimestampAddFunction();

        private TimestampAddFunction() {
            super("TIMESTAMPADD", SqlKind.TIMESTAMP_ADD, TimestampAddFunction::returnType,
                    SqlStdOperatorTable.TIMESTAMP_ADD.getOperandTypeChecker(), SqlFunctionCategory.TIMEDATE,
                    "datetime#timestampadd", "runtime_aggtest/illarg_tests2/test_date_time_fn.py");
        }

        public static boolean isSubsecond(@Nullable TimeUnit unit) {
            return unit == TimeUnit.MILLISECOND || unit == TimeUnit.MICROSECOND || unit == TimeUnit.NANOSECOND;
        }

        static RelDataType returnType(SqlOperatorBinding binding) {
            RelDataType type = SqlStdOperatorTable.TIMESTAMP_ADD.inferReturnType(binding);
            if (type.getSqlTypeName() != SqlTypeName.DATE
                    || !isSubsecond(binding.getOperandLiteralValue(0, TimeUnit.class)))
                return type;
            RelDataTypeFactory factory = binding.getTypeFactory();
            return factory.createTypeWithNullability(
                    factory.createSqlType(SqlTypeName.TIMESTAMP), type.isNullable());
        }

        @Override
        public void validateCall(SqlCall call, SqlValidator validator,
                                 SqlValidatorScope scope, SqlValidatorScope operandScope) {
            SqlCall calciteCall = SqlStdOperatorTable.TIMESTAMP_ADD.createCall(
                    call.getParserPosition(), call.getOperandList());
            SqlStdOperatorTable.TIMESTAMP_ADD.validateCall(calciteCall, validator, scope, operandScope);
        }
    }

    /** Calcite gives SIGN the type of its argument, which may not hold 1 or -1, e.g. DECIMAL(4, 4) */
    static class SignFunction extends NonOptimizedFunction {
        static final SignFunction INSTANCE = new SignFunction();

        private SignFunction() {
            super("SIGN", SignFunction::returnType, OperandTypes.NUMERIC, SqlFunctionCategory.NUMERIC,
                    "decimal#sign",
                    """
                    runtime_aggtest/illarg_tests2/test_numeric_type_fn.py|
                    runtime_aggtest/unsigned_int_tests/test_un_int_arith_fn.py""");
        }

        static RelDataType returnType(SqlOperatorBinding binding) {
            RelDataType type = binding.getOperandType(0);
            if (!SqlTypeUtil.isDecimal(type))
                return type;
            RelDataTypeFactory factory = binding.getTypeFactory();
            RelDataType result = factory.createSqlType(SqlTypeName.DECIMAL, 1, 0);
            return factory.createTypeWithNullability(result, type.isNullable());
        }
    }

    static class SplitPartFunction extends CalciteFunctionClone {
        static final SplitPartFunction INSTANCE = new SplitPartFunction();

        private SplitPartFunction() {
            super(SqlLibraryOperators.SPLIT_PART, "string#split_part", FunctionDocumentation.NO_FILE);
        }
    }

    /** LPAD(string, length [, fill]) and RPAD(string, length [, fill]).
     * Lengths count Unicode characters; Calcite's functions count UTF-16 code units. */
    static class PadFunction extends NonOptimizedFunction {
        static final PadFunction LPAD = new PadFunction("LPAD");
        static final PadFunction RPAD = new PadFunction("RPAD");

        private PadFunction(String name) {
            super(name,
                    ReturnTypes.VARCHAR_NULLABLE,
                    OperandTypes.family(List.of(SqlTypeFamily.CHARACTER, SqlTypeFamily.INTEGER, SqlTypeFamily.CHARACTER),
                            i -> i == 2),
                    SqlFunctionCategory.STRING, "string#" + name.toLowerCase(Locale.ENGLISH),
                    FunctionDocumentation.NO_FILE);
        }
    }

    static class FormatTimeFunction extends CalciteFunctionClone {
        static final FormatTimeFunction INSTANCE = new FormatTimeFunction();

        private FormatTimeFunction() {
            super(SqlLibraryOperators.FORMAT_TIME, "datetime#format_time", FunctionDocumentation.NO_FILE);
        }
    }

    static class GreatestNonNullsFunction extends CalciteFunctionClone {
        static final GreatestNonNullsFunction INSTANCE = new GreatestNonNullsFunction();

        private GreatestNonNullsFunction() {
            super("GREATEST_IGNORE_NULLS", SqlLibraryOperators.GREATEST_PG,
                    "comparisons#greatest_ignore_nulls", FunctionDocumentation.NO_FILE);
        }
    }

    static class LeastNonNullsFunction extends CalciteFunctionClone {
        static final LeastNonNullsFunction INSTANCE = new LeastNonNullsFunction();

        private LeastNonNullsFunction() {
            super("LEAST_IGNORE_NULLS", SqlLibraryOperators.LEAST_PG,
                    "comparisons#least_ignore_nulls", FunctionDocumentation.NO_FILE);
        }
    }

    // The existing EXISTS Calcite function clashes with the SQL keyword EXISTS, so it's difficult to use
    // correctly; we rename the function to ARRAY_EXISTS
    public static class ArrayExistsFunction extends CalciteFunctionClone {
        public static final ArrayExistsFunction INSTANCE = new ArrayExistsFunction();

        private ArrayExistsFunction() {
            super("ARRAY_EXISTS", SqlLibraryOperators.EXISTS,
                    "array#array_exists", FunctionDocumentation.NO_FILE);
        }
    }

    static class ArrayContainsFunction extends CalciteFunctionClone {
        static final ArrayContainsFunction INSTANCE = new ArrayContainsFunction();

        private ArrayContainsFunction() { super(SqlLibraryOperators.ARRAY_CONTAINS,
                "array#contains", FunctionDocumentation.NO_FILE); }
    }

    static class InitcapSpacesFunction extends CalciteFunctionClone {
        static final InitcapSpacesFunction INSTANCE = new InitcapSpacesFunction();

        private InitcapSpacesFunction() {
            super("INITCAP_SPACES", SqlStdOperatorTable.INITCAP,
                    "string#initcap_spaces", FunctionDocumentation.NO_FILE);
        }
    }

    /** ARRAY_SLICE(array, start, length) with Spark semantics: `start` is 1-based and
     * counts from the end of the array when negative, and the slice stops at the end of
     * the array.  Calcite's SqlLibraryOperators.ARRAY_SLICE is a different function. */
    static class ArraySliceFunction extends NonOptimizedFunction {
        static final ArraySliceFunction INSTANCE = new ArraySliceFunction();

        private ArraySliceFunction() {
            super("ARRAY_SLICE",
                    // The result is NULL if any argument is NULL
                    ReturnTypes.ARG0_NULLABLE,
                    OperandTypes.sequence("ARRAY_SLICE(<ARRAY>, <INTEGER>, <INTEGER>)",
                            OperandTypes.ARRAY, OperandTypes.INTEGER, OperandTypes.INTEGER),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "array#array_slice", FunctionDocumentation.NO_FILE);
        }
    }

    static class ArrayRemoveFunction extends NonOptimizedFunction {
        static final ArrayRemoveFunction INSTANCE = new ArrayRemoveFunction();

        private ArrayRemoveFunction() {
            super("ARRAY_REMOVE",
                ReturnTypes.ARG0,
                ARRAY_ELEMENT_NONNULL,
                SqlFunctionCategory.USER_DEFINED_FUNCTION,
                "array#remove", FunctionDocumentation.NO_FILE); }
    }

    static class ArrayPositionFunction extends CalciteFunctionClone {
        static final ArrayPositionFunction INSTANCE = new ArrayPositionFunction();

        private ArrayPositionFunction() { super(SqlLibraryOperators.ARRAY_POSITION,
                "array#position", FunctionDocumentation.NO_FILE); }
    }

    static class ParseJsonFunction extends NonOptimizedFunction {
        static final ParseJsonFunction INSTANCE = new ParseJsonFunction();

        private ParseJsonFunction() {
            super("PARSE_JSON",
                    ReturnTypes.VARIANT.andThen(SqlTypeTransforms.TO_NULLABLE),
                    OperandTypes.STRING,
                    SqlFunctionCategory.STRING, "json#parse_json", FunctionDocumentation.NO_FILE);
        }
    }

    /** Like PARSE_JSON, but returns NULL on invalid input, so the result is always nullable. */
    static class TryParseJsonFunction extends NonOptimizedFunction {
        static final TryParseJsonFunction INSTANCE = new TryParseJsonFunction();

        private TryParseJsonFunction() {
            super("TRY_PARSE_JSON",
                    ReturnTypes.VARIANT.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.STRING,
                    SqlFunctionCategory.STRING, "json#try_parse_json", FunctionDocumentation.NO_FILE);
        }
    }

    static class ConvertTimezoneFunction extends NonOptimizedFunction {
        static final ConvertTimezoneFunction INSTANCE = new ConvertTimezoneFunction();

        private ConvertTimezoneFunction() {
            super("CONVERT_TIMEZONE",
                    ReturnTypes.TIMESTAMP.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    family(SqlTypeFamily.CHARACTER, SqlTypeFamily.CHARACTER, SqlTypeFamily.TIMESTAMP),
                    SqlFunctionCategory.TIMEDATE, "datetime#convert_timezone",
                    FunctionDocumentation.NO_FILE);
        }
    }

    static class DivNullFunction extends NonOptimizedFunction {
        static final DivNullFunction INSTANCE = new DivNullFunction();

        private DivNullFunction() {
            super("DIV_NULL",
                    ReturnTypes.QUOTIENT_NULLABLE.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    DIVISION_OPERATOR,
                    SqlFunctionCategory.NUMERIC, "integer#div_null,decimal#div_null,float#div_null",
                    FunctionDocumentation.NO_FILE);
        }
    }

    static class FiniteOrNullFunction extends NonOptimizedFunction {
        static final FiniteOrNullFunction INSTANCE = new FiniteOrNullFunction();

        private FiniteOrNullFunction() {
            super("FINITE_OR_NULL",
                    ReturnTypes.ARG0.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.typeName(SqlTypeName.DOUBLE).or(OperandTypes.typeName(SqlTypeName.REAL)),
                    SqlFunctionCategory.NUMERIC, "float#finite_or_null",
                    FunctionDocumentation.NO_FILE);
        }
    }

    /** HAVERSINE_KM(lat1, lon1, lat2, lon2): great-circle distance in km; arguments in degrees */
    static class HaversineKmFunction extends NonOptimizedFunction {
        static final HaversineKmFunction INSTANCE = new HaversineKmFunction();

        private HaversineKmFunction() {
            super("HAVERSINE_KM",
                    ReturnTypes.DOUBLE_NULLABLE,
                    OperandTypes.family(SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC,
                            SqlTypeFamily.NUMERIC, SqlTypeFamily.NUMERIC),
                    SqlFunctionCategory.NUMERIC, "float#haversine_km",
                    FunctionDocumentation.NO_FILE);
        }
    }


    static class BroundFunction extends NonOptimizedFunction {
        static final BroundFunction INSTANCE = new BroundFunction();

        private BroundFunction() {
            super("BROUND",
                    BroundFunction::broundReturnType,
                    // REAL and DOUBLE cannot represent most ties exactly
                    sequence("DECIMAL, INTEGER", OperandTypes.family(SqlTypeFamily.EXACT_NUMERIC),
                            typeName(SqlTypeName.INTEGER)
                                    .or(typeName(SqlTypeName.BIGINT))
                                    .or(typeName(SqlTypeName.SMALLINT)
                                    .or(typeName(SqlTypeName.TINYINT)))),
                    SqlFunctionCategory.NUMERIC,
                    "decimal#bround", FunctionDocumentation.NO_FILE);
        }

        private static RelDataType broundReturnType(SqlOperatorBinding opBinding) {
            List<RelDataType> operandTypes = opBinding.collectOperandTypes();
            Utilities.enforce(operandTypes.size() == 2);
            RelDataType type0 = operandTypes.get(0);
            boolean anyNull = type0.isNullable() || operandTypes.get(1).isNullable();
            if (type0.getSqlTypeName() == SqlTypeName.DECIMAL)
                return RoundFunction.addDigit(opBinding.getTypeFactory(),
                        opBinding.getTypeFactory().createTypeWithNullability(type0, anyNull));
            RelDataType resultType = opBinding.getTypeFactory().createSqlType(
                    SqlTypeName.DECIMAL, DBSPTypeDecimal.MAX_PRECISION, 0);
            return opBinding.getTypeFactory().createTypeWithNullability(resultType, anyNull);
        }
    }

    static class ArrayInsertFunction extends NonOptimizedFunction {
        static final ArrayInsertFunction INSTANCE = new ArrayInsertFunction();

        // Due to https://issues.apache.org/jira/browse/CALCITE-6743 we cannot use
        // the Calcite ARRAY_INSERT function
        private ArrayInsertFunction() {
            super("ARRAY_INSERT",
                    ArrayInsertFunction::arrayInsertReturnType,
                    OperandTypes.ARRAY_INSERT,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "array#insert", FunctionDocumentation.NO_FILE);
        }

        private static RelDataType arrayInsertReturnType(SqlOperatorBinding opBinding) {
            List<RelDataType> operandTypes = opBinding.collectOperandTypes();
            Utilities.enforce( operandTypes.size() == 3);
            final RelDataType arrayType = operandTypes.get(0);
            RelDataType elementType = arrayType.getComponentType();
            Utilities.enforce( elementType != null);
            // Result element type always nullable
            elementType = opBinding.getTypeFactory().createTypeWithNullability(elementType, true);
            return SqlTypeUtil.createArrayType(opBinding.getTypeFactory(), elementType,
                    arrayType.isNullable() || operandTypes.get(1).isNullable());
        }
    }

    /** Checks that two operands have the "same" type.
     * Two string types are considered "same". */
    public static class OperandsHaveSameType implements SqlSingleOperandTypeChecker {
        @Override
        public boolean checkSingleOperandType(
                SqlCallBinding callBinding, SqlNode operand,
                int iFormalOperand, boolean throwOnFailure) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SqlOperandCountRange getOperandCountRange() {
            return SqlOperandCountRanges.of(2);
        }

        boolean sameType(RelDataType first, RelDataType second) {
            SqlTypeName firstName = first.getSqlTypeName();
            SqlTypeName secondName = second.getSqlTypeName();
            if (SqlTypeName.CHAR_TYPES.contains(firstName)) {
                return SqlTypeName.CHAR_TYPES.contains(secondName);
            } else if (firstName == SqlTypeName.ARRAY) {
                if (secondName != SqlTypeName.ARRAY)
                    return false;
                return this.sameType(
                        Objects.requireNonNull(first.getComponentType()),
                        Objects.requireNonNull(second.getComponentType()));
            } else if (firstName == SqlTypeName.MAP) {
                if (secondName != SqlTypeName.MAP)
                    return false;
                return this.sameType(
                        Objects.requireNonNull(first.getKeyType()),
                        Objects.requireNonNull(second.getKeyType())) &&
                    this.sameType(
                            Objects.requireNonNull(first.getValueType()),
                            Objects.requireNonNull(second.getValueType()));
            } else if (first.isStruct()) {
                if (!second.isStruct()) {
                    return false;
                }
                if (first.getFieldCount() != second.getFieldCount()) {
                    return false;
                }
                List<RelDataTypeField> fields1 = first.getFieldList();
                List<RelDataTypeField> fields2 = second.getFieldList();
                for (int i = 0; i < fields1.size(); ++i) {
                    if (!this.sameType(
                            fields1.get(i).getType(),
                            fields2.get(i).getType())) {
                        return false;
                    }
                }
                return true;
            } else {
                return SqlTypeUtil.sameNamedType(first, second);
            }
        }

        @Override
        public boolean checkOperandTypes(SqlCallBinding callBinding, boolean throwOnFailure) {
            int operands = callBinding.getOperandCount();
            final List<Integer> operandList = Util.range(operands);
            RelDataType firstType = null;
            for (int i : operandList) {
                RelDataType type = callBinding.getOperandType(i);
                if (firstType != null) {
                    boolean same = this.sameType(firstType, type);
                    if (!same) {
                        if (!throwOnFailure) {
                            return false;
                        }
                        throw requireNonNull(callBinding, "callBinding").newValidationError(
                                RESOURCE.needSameTypeParameter());
                    }
                } else {
                    firstType = type;
                }
            }
            return true;
        }

        @Override
        public String getAllowedSignatures(SqlOperator op, String opName) {
            return "<T>, <T>";
        }
    }

    public static final SqlSingleOperandTypeChecker SAME_TYPE = new OperandsHaveSameType();

    private static class ArraysOverlapFunction extends NonOptimizedFunction {
        static final ArraysOverlapFunction INSTANCE = new ArraysOverlapFunction();

        private ArraysOverlapFunction() {
            super("ARRAYS_OVERLAP",
                    ReturnTypes.BOOLEAN_NULLABLE,
                    SAME_TYPE.and(OperandTypes.family(SqlTypeFamily.ARRAY, SqlTypeFamily.ARRAY)),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "array#overlap", FunctionDocumentation.NO_FILE);
        }
    }

    static class ToJsonFunction extends NonOptimizedFunction {
        static final ToJsonFunction INSTANCE = new ToJsonFunction();

        private ToJsonFunction() {
            super("TO_JSON",
                    ReturnTypes.VARCHAR.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.VARIANT,
                    SqlFunctionCategory.STRING, "json#to_json", FunctionDocumentation.NO_FILE);
        }
    }

    /** Similar to PARSE_TIME in Calcite, but always nullable */
    static class ParseTimeFunction extends NonOptimizedFunction {
        static final ParseTimeFunction INSTANCE = new ParseTimeFunction();

        private ParseTimeFunction() {
            super("PARSE_TIME", ReturnTypes.TIME.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.STRING_STRING, SqlFunctionCategory.TIMEDATE,
                    "datetime#date-parsing-and-formatting", FunctionDocumentation.NO_FILE);
        }
    }

    /** Similar to PARSE_DATE in Calcite, but always nullable */
    static class ParseDateFunction extends NonOptimizedFunction {
        static final ParseDateFunction INSTANCE = new ParseDateFunction();

        private ParseDateFunction() {
            super("PARSE_DATE", ReturnTypes.DATE.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.STRING_STRING, SqlFunctionCategory.TIMEDATE,
                    "datetime#date-parsing-and-formatting", FunctionDocumentation.NO_FILE);
        }
    }

    /* Similar to PARSE_TIMESTAMP in Calcite, but always nullable */
    static class ParseTimestampFunction extends NonOptimizedFunction {
        static final ParseTimestampFunction INSTANCE = new ParseTimestampFunction();

        private ParseTimestampFunction() {
            super("PARSE_TIMESTAMP", ReturnTypes.TIMESTAMP.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.STRING_STRING, SqlFunctionCategory.TIMEDATE,
                    "datetime#date-parsing-and-formatting", FunctionDocumentation.NO_FILE);
        }
    }

    /** JSON_EACH_&lt;T&gt;(variant) returns a MAP&lt;VARCHAR, T&gt; holding all fields of
     * a variant object whose values have the runtime type T.  Fields with values
     * of other types are not present in the result.  Since JSON has no date or
     * time types, the DATE, TIME, and TIMESTAMP functions also accept strings,
     * parsed using the grammar of the corresponding SQL literal.  A variant
     * that does not hold an object produces an empty map. */
    static class JsonEachFunction extends NonOptimizedFunction {
        static final JsonEachFunction BIGINT = new JsonEachFunction("JSON_EACH_BIGINT", SqlTypeName.BIGINT);
        static final JsonEachFunction STRING = new JsonEachFunction("JSON_EACH_STRING", SqlTypeName.VARCHAR);
        static final JsonEachFunction BOOLEAN = new JsonEachFunction("JSON_EACH_BOOLEAN", SqlTypeName.BOOLEAN);
        static final JsonEachFunction DATE = new JsonEachFunction("JSON_EACH_DATE", SqlTypeName.DATE);
        static final JsonEachFunction TIME = new JsonEachFunction("JSON_EACH_TIME", SqlTypeName.TIME);
        static final JsonEachFunction TIMESTAMP = new JsonEachFunction("JSON_EACH_TIMESTAMP", SqlTypeName.TIMESTAMP);

        private JsonEachFunction(String name, SqlTypeName valueTypeName) {
            super(name,
                    opBinding -> mapReturnType(opBinding, valueTypeName),
                    OperandTypes.VARIANT,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "json#json_each", FunctionDocumentation.NO_FILE);
        }

        /** MAP&lt;VARCHAR, valueTypeName&gt; with nullable values;
         * the map itself is nullable iff the argument is. */
        private static RelDataType mapReturnType(SqlOperatorBinding opBinding, SqlTypeName valueTypeName) {
            RelDataTypeFactory typeFactory = opBinding.getTypeFactory();
            RelDataType keyType = typeFactory.createSqlType(SqlTypeName.VARCHAR);
            RelDataType valueType = typeFactory.createTypeWithNullability(
                    typeFactory.createSqlType(valueTypeName), true);
            RelDataType mapType = typeFactory.createMapType(keyType, valueType);
            return typeFactory.createTypeWithNullability(
                    mapType, opBinding.getOperandType(0).isNullable());
        }
    }

    /** Functions returning the keys of a variant object as ARRAY&lt;VARCHAR&gt;.
     * A variant that does not hold an object produces an empty array. */
    static class JsonKeysFunction extends NonOptimizedFunction {
        static final JsonKeysFunction OBJECT_KEYS =
                new JsonKeysFunction("JSON_OBJECT_KEYS", "json#json_object_keys");
        static final JsonKeysFunction KEYS =
                new JsonKeysFunction("JSON_KEYS", "json#json_keys");

        private JsonKeysFunction(String name, String documentation) {
            super(name,
                    JsonKeysFunction::arrayReturnType,
                    OperandTypes.VARIANT,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    documentation, FunctionDocumentation.NO_FILE);
        }

        /** ARRAY&lt;VARCHAR&gt; with non-null elements;
         * the array itself is nullable iff the argument is. */
        private static RelDataType arrayReturnType(SqlOperatorBinding opBinding) {
            RelDataTypeFactory typeFactory = opBinding.getTypeFactory();
            RelDataType elementType = typeFactory.createSqlType(SqlTypeName.VARCHAR);
            RelDataType arrayType = typeFactory.createArrayType(elementType, -1);
            return typeFactory.createTypeWithNullability(
                    arrayType, opBinding.getOperandType(0).isNullable());
        }
    }

    static class VariantMergeFunction extends NonOptimizedFunction {
        static final VariantMergeFunction INSTANCE = new VariantMergeFunction();

        private VariantMergeFunction() {
            super("VARIANT_MERGE",
                    ReturnTypes.VARIANT.andThen(SqlTypeTransforms.TO_NULLABLE),
                    OperandTypes.sequence("VARIANT_MERGE(<VARIANT>, <VARIANT>)",
                            OperandTypes.VARIANT, OperandTypes.VARIANT),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION,
                    "json#variant_merge", FunctionDocumentation.NO_FILE);
        }
    }

    /** RLIKE used as a function.  RLIKE in SQL uses infix notation */
    public static class RlikeFunction extends NonOptimizedFunction {
        public static final RlikeFunction INSTANCE = new RlikeFunction();

        private RlikeFunction() {
            super("RLIKE",
                    SqlKind.RLIKE,
                    ReturnTypes.BOOLEAN_NULLABLE,
                    OperandTypes.STRING_STRING,
                    SqlFunctionCategory.STRING, "string#rlike-function", FunctionDocumentation.NO_FILE);
        }
    }

    static class RegexpReplaceFunction extends NonOptimizedFunction {
        static final RegexpReplaceFunction INSTANCE = new RegexpReplaceFunction();

        private RegexpReplaceFunction() {
            super("REGEXP_REPLACE",
                    ReturnTypes.VARCHAR_NULLABLE,
                    OperandTypes.STRING_STRING.or(OperandTypes.STRING_STRING_STRING),
                    SqlFunctionCategory.STRING, "string#regexp_replace",
                    "runtime_aggtest/illarg_tests/test_{str_bin_type_fn,str_unicode_fn}.py");
        }
    }

    static class XxHashFunction extends NonOptimizedFunction {
        static final XxHashFunction INSTANCE = new XxHashFunction();

        private XxHashFunction() {
            super("XXHASH",
                    ReturnTypes.BIGINT_NULLABLE,
                    STRING_INTEGER,
                    SqlFunctionCategory.STRING, "string#xxhash,binary#xxhash", FunctionDocumentation.NO_FILE);
        }
    }

    /** Convert a BINARY to a VARCHAR by reinterpreting the bytes as UTF8 characters. */
    static class Bin2Utf8Function extends NonOptimizedFunction {
        static final Bin2Utf8Function INSTANCE = new Bin2Utf8Function();

        private Bin2Utf8Function() {
            super("BIN2UTF8",
                    ReturnTypes.VARCHAR_FORCE_NULLABLE,
                    OperandTypes.BINARY,
                    SqlFunctionCategory.STRING, "binary#bin2utf8", FunctionDocumentation.NO_FILE);
        }
    }

    static class NowFunction extends NonOptimizedFunction {
        static final NowFunction INSTANCE = new NowFunction();

        private NowFunction() {
            super("NOW",
                    ReturnTypes.TIMESTAMP,
                    OperandTypes.NILADIC,
                    SqlFunctionCategory.TIMEDATE, "datetime#now", FunctionDocumentation.NO_FILE);
        }
    }

    /** GUNZIP(binary) returns the string that results from decompressing the
     * input binary using the GZIP algorithm.  The input binary must be a
     * valid GZIP binary string. */
    static class GunzipFunction extends NonOptimizedFunction {
        static final GunzipFunction INSTANCE = new GunzipFunction();

        private GunzipFunction() {
            super("GUNZIP",
                    ReturnTypes.VARCHAR
                            .andThen(SqlTypeTransforms.TO_NULLABLE),
                    OperandTypes.BINARY,
                    SqlFunctionCategory.STRING, "binary#gunzip", FunctionDocumentation.NO_FILE);
        }
    }

    /** CONNECTOR_METADATA() returns a VARIANT which depends on the connector
     * currently attached to a table.  Can only be used in DEFAULT value
     * initializers for table columns */
    public static class ConnectorMetadataFunction extends NonOptimizedFunction {
        public static final String NAME = "CONNECTOR_METADATA";
        public static final ConnectorMetadataFunction INSTANCE = new ConnectorMetadataFunction();

        private ConnectorMetadataFunction() {
            super(NAME, ReturnTypes.VARIANT.andThen(SqlTypeTransforms.FORCE_NULLABLE),
                    OperandTypes.NILADIC,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION, "grammar#connector_metadata",
                    FunctionDocumentation.NO_FILE);
        }
    }

    /** SEQUENCE(start, end) returns an array of integers from start to end (inclusive).
     * The array is empty if start > end. */
    static class SequenceFunction extends NonOptimizedFunction {
        static final SequenceFunction INSTANCE = new SequenceFunction();

        private SequenceFunction() {
            super("SEQUENCE",
                    ReturnTypes.INTEGER
                            .andThen(SqlTypeTransforms.TO_ARRAY)
                            .andThen(SqlTypeTransforms.TO_NULLABLE),
                    family(SqlTypeFamily.INTEGER, SqlTypeFamily.INTEGER),
                    SqlFunctionCategory.USER_DEFINED_FUNCTION, "integer#sequence", FunctionDocumentation.NO_FILE);
        }
    }

    /** TO_INT(BINARY) returns an integers from a BINARY object which has less than 4 bytes.
     * For VARBINARY objects it converts only the first 4 bytes. */
    static class ToIntFunction extends NonOptimizedFunction {
        static final ToIntFunction INSTANCE = new ToIntFunction();

        private ToIntFunction() {
            super("TO_INT",
                    ReturnTypes.INTEGER
                            .andThen(SqlTypeTransforms.TO_NULLABLE),
                    OperandTypes.BINARY,
                    SqlFunctionCategory.NUMERIC, "binary#to_int", FunctionDocumentation.NO_FILE);
        }
    }

    static class BlackboxFunction extends NonOptimizedFunction {
        static final BlackboxFunction INSTANCE = new BlackboxFunction();

        private BlackboxFunction() {
            super("BLACKBOX",
                    ReturnTypes.ARG0,
                    OperandTypes.ANY,
                    SqlFunctionCategory.USER_DEFINED_FUNCTION, "", FunctionDocumentation.NO_FILE);
        }
    }

    // This function is non-deterministic in Calcite, since it does not
    // establish the order of elements in the result.
    static class ArrayExcept extends CalciteFunctionClone {
        static final ArrayExcept INSTANCE = new ArrayExcept();

        private ArrayExcept() {
            super(SqlLibraryOperators.ARRAY_EXCEPT, "array#except", FunctionDocumentation.NO_FILE);
        }
    }

    // This function is non-deterministic in Calcite, since it does not
    // establish the order of elements in the result.
    static class ArrayUnion extends CalciteFunctionClone {
        static final ArrayUnion INSTANCE = new ArrayUnion();

        private ArrayUnion() {
            super(SqlLibraryOperators.ARRAY_UNION, "array#union", FunctionDocumentation.NO_FILE);
        }
    }

    // This function is non-deterministic in Calcite, since it does not
    // establish the order of elements in the result.
    static class ArrayIntersect extends CalciteFunctionClone {
        static final ArrayIntersect INSTANCE = new ArrayIntersect();

        private ArrayIntersect() {
            super(SqlLibraryOperators.ARRAY_INTERSECT, "array#intersect", FunctionDocumentation.NO_FILE);
        }
    }

    /**
     * Create a new user-defined function.
     * @param name       Function name.
     * @param signature  Description of arguments as a struct.
     * @param returnType Return type of function.
     * @param body       Optional body of the function.  If missing,
     *                   the function is defined in Rust.
     */
    public ExternalFunction createUDF(
            CalciteObject node, SqlIdentifier name,
            RelDataType signature, RelDataType returnType, @Nullable RexNode body) {
        List<RelDataTypeField> parameterList = signature.getFieldList();
        ProgramIdentifier functionName = ProgramIdentifier.fromSqlId(name);
        boolean generated = functionName.name().toLowerCase(Locale.ENGLISH).startsWith("jsonstring_as_") || body != null;
        ExternalFunction result = new ExternalFunction(name, returnType, parameterList, body, generated);
        if (this.udf.containsKey(functionName)) {
            throw new CompilationError("Function with name " +
                    functionName.singleQuote() + " already exists", node);
        }
        Utilities.putNew(this.udf, functionName, result);
        return result;
    }

    /**
     * Create a new user-defined aggregate function.
     * @param node         Calcite node.
     * @param name         Function name.
     * @param linear       True if this is a linear aggregate.
     * @param signature    Description of arguments as a struct.
     * @param returnType   Return type.
     */
    public SqlUserDefinedAggregationFunction createAggregate(
            CalciteObject node, SqlIdentifier name, boolean linear,
            RelDataType signature, RelDataType returnType) {
        ProgramIdentifier functionName = ProgramIdentifier.fromSqlId(name);
        AggregateFunctionDescription description = new AggregateFunctionDescription(name, returnType, signature.getFieldList(), linear);
        if (this.aggregates.containsKey(functionName)) {
            throw new CompilationError("Aggregate with name " +
                    functionName.singleQuote() + " already exists", node);
        }
        var result = new SqlUserDefinedAggregationFunction(description);
        Utilities.putNew(this.aggregates, functionName, result);
        return result;
    }

    @Nullable
    public ExternalFunction getUDF(ProgramIdentifier function) {
        return this.udf.get(function);
    }

    @Nullable
    public SqlUserDefinedAggregationFunction getAggregate(ProgramIdentifier function) {
        return this.aggregates.get(function);
    }

    /** Return the list custom functions we added to the library. */
    public List<? extends SqlFunction> getInitialFunctions() {
        return this.functions;
    }
}
