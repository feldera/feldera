package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.DataContexts;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexExecutorImpl;
import org.apache.calcite.rex.RexFieldAccess;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlSafeCastFunction;
import org.dbsp.util.Linq;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;

import static java.util.Objects.requireNonNull;

/** Extension of the Calcite executor which evaluates some expressions using the Feldera SQL semantics.
 * It evaluates an expression as Calcite does only if the Calcite and Feldera semantics coincide;
 * otherwise it leaves the expression unevaluated. */
public class FelderaRexExecutor extends RexExecutorImpl {
    public static final FelderaRexExecutor INSTANCE = new FelderaRexExecutor();

    // Calcite's evaluation of TIME and TIMESTAMP values is broken: it does not support
    // TIMESTAMP with precisions above 3, and it converts a TIMESTAMP WITH TIME ZONE to a
    // string as epoch milliseconds.
    // The evaluation rules of VARIANT values are different.
    // Calcite drops the fractional seconds when converting an INTERVAL to a string.
    private static final EnumSet<SqlTypeName> NOT_EVALUATED = EnumSet.of(
            SqlTypeName.TIME,
            SqlTypeName.TIME_WITH_LOCAL_TIME_ZONE,
            SqlTypeName.TIME_TZ,
            SqlTypeName.TIMESTAMP,
            SqlTypeName.TIMESTAMP_WITH_LOCAL_TIME_ZONE,
            SqlTypeName.TIMESTAMP_TZ,
            SqlTypeName.VARIANT);

    // Calcite does not evaluate operations on these types.  It compares the values in a
    // container as Java objects, where numbers of different types are different: e.g.,
    // Calcite evaluates MAP[1, 10][1.0] to NULL, and Feldera to 10.
    private static final EnumSet<SqlTypeName> CONTAINERS = EnumSet.of(
            SqlTypeName.ARRAY,
            SqlTypeName.MAP,
            SqlTypeName.MULTISET,
            SqlTypeName.ROW);

    FelderaRexExecutor() {
        super(DataContexts.EMPTY);
    }

    /** True for the types whose values the Calcite executor does not compute as Feldera does */
    static boolean notEvaluated(SqlTypeName type) {
        return NOT_EVALUATED.contains(type) || SqlTypeName.INTERVAL_TYPES.contains(type);
    }

    /** True for the casts that Calcite evaluates differently from Feldera:
     * <ul>
     *   <li>a cast of a DECIMAL or floating point value to a string: Calcite and Feldera
     *       format these numbers differently, e.g., 1.50 and 1.5, or 1.0E-7 and 1e-7</li>
     *   <li>a cast of a string to DECIMAL: Calcite truncates, e.g., '1.239' to the
     *       DECIMAL(5, 2) 1.23, where Feldera rounds to 1.24</li>
     * </ul> */
    static boolean castNotEvaluated(RexCall call) {
        if (call.getKind() != SqlKind.CAST)
            return false;
        SqlTypeName from = call.getOperands().get(0).getType().getSqlTypeName();
        SqlTypeName to = call.getType().getSqlTypeName();
        if (to == SqlTypeName.DECIMAL && SqlTypeName.CHAR_TYPES.contains(from))
            return true;
        return SqlTypeName.CHAR_TYPES.contains(to)
                && (from == SqlTypeName.DECIMAL || SqlTypeName.APPROX_TYPES.contains(from));
    }

    /** True if the result or an operand of the call is a DECIMAL */
    static boolean hasDecimal(RexCall call) {
        return call.getType().getSqlTypeName() == SqlTypeName.DECIMAL
                || Linq.any(call.getOperands(), o -> o.getType().getSqlTypeName() == SqlTypeName.DECIMAL);
    }

    /** True if Calcite evaluates the call differently from Feldera, given the values of its operands */
    static boolean callNotEvaluated(RexCall call) {
        if (notEvaluated(call.getType().getSqlTypeName()))
            return true;
        SqlOperator operator = call.getOperator();
        // Calcite has no implementation of this function
        if (operator == SqlSafeCastFunction.INSTANCE)
            return true;
        // In Calcite '_' does not match a line terminator
        // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8122 is fixed
        if (operator == SqlStdOperatorTable.LIKE)
            return true;
        // MySQL skips the NULL arguments of this function, but Calcite adds a separator at the end
        // if the last argument is NULL
        // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8124 is fixed
        if (operator == SqlLibraryOperators.CONCAT_WS)
            return true;
        // Calcite ignores the case only for ASCII letters, and Feldera for all letters:
        // e.g., Calcite evaluates 'É' ILIKE 'é' to FALSE, and Feldera to TRUE
        if (operator == SqlLibraryOperators.ILIKE)
            return true;
        // Calcite ends a word at each letter that is not ASCII, and Feldera does not:
        // e.g., Calcite evaluates INITCAP('crème') to 'CrèMe', and Feldera to 'Crème'
        if (operator == SqlStdOperatorTable.INITCAP)
            return true;
        // Calcite evaluates Java regular expressions, and Feldera Rust regular expressions:
        // e.g., the digit '٣' matches '\d' only in Rust
        if (operator == SqlLibraryOperators.RLIKE)
            return true;
        // Calcite checks for an empty source string before an empty delimiter, and Feldera
        // the other way around: e.g., Calcite evaluates SPLIT('', '') to [], and Feldera to ['']
        if (operator == SqlLibraryOperators.SPLIT)
            return true;
        for (RexNode operand : call.getOperands()) {
            SqlTypeName operandType = operand.getType().getSqlTypeName();
            if (notEvaluated(operandType) || CONTAINERS.contains(operandType))
                return true;
            // Calcite computes on REAL and DOUBLE operands with the IEEE 754 rules,
            // and Feldera stores -0 as +0 and treats all NaNs as equal: e.g., Calcite
            // evaluates 1e0 / -0e0 to -Infinity, and Feldera to Infinity
            if (SqlTypeName.APPROX_TYPES.contains(operandType))
                return true;
            // Calcite converts a BIGINT UNSIGNED to DOUBLE and then to DECIMAL: e.g., it
            // converts 9007199254740993 to 9007199254740992
            // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8125 is fixed
            if (operandType == SqlTypeName.UBIGINT && hasDecimal(call))
                return true;
        }
        return castNotEvaluated(call);
    }

    static boolean isDecimalDivision(RexCall call) {
        return call.getKind() == SqlKind.DIVIDE && call.getType().getSqlTypeName() == SqlTypeName.DECIMAL;
    }

    /** Replaces the DECIMAL divisions in a constant expression with their values, computed like the
     * Feldera runtime: the exact quotient, rounded toward zero.  Calcite computes only 16 digits.
     * A division that fails at runtime does not change. */
    class DecimalDivisionEvaluator extends RexShuttle {
        final RexBuilder rexBuilder;

        DecimalDivisionEvaluator(RexBuilder rexBuilder) {
            this.rexBuilder = rexBuilder;
        }

        @Override
        public RexNode visitCall(RexCall call) {
            if (!isDecimalDivision(call))
                return super.visitCall(call);
            List<RexNode> operands = new ArrayList<>();
            FelderaRexExecutor.this.reduce(this.rexBuilder, call.getOperands(), operands);
            if (!(operands.get(0) instanceof RexLiteral left) || !(operands.get(1) instanceof RexLiteral right))
                return call;
            RelDataType type = call.getType();
            if (left.isNull() || right.isNull())
                return this.rexBuilder.makeNullLiteral(type);
            BigDecimal divisor = requireNonNull(right.getValueAs(BigDecimal.class));
            if (divisor.signum() == 0)
                return call;
            BigDecimal quotient = requireNonNull(left.getValueAs(BigDecimal.class))
                    .divide(divisor, type.getScale(), RoundingMode.DOWN);
            if (quotient.precision() > type.getPrecision())
                return call;
            return this.rexBuilder.makeLiteral(quotient, type, true);
        }
    }

    /** True if Calcite evaluates the expression and all its sub-expressions as Feldera does */
    static boolean evaluatedAsFeldera(RexNode expression) {
        if (notEvaluated(expression.getType().getSqlTypeName()))
            return false;
        if (expression instanceof RexFieldAccess)
            // Reads a field of a ROW
            return false;
        if (expression instanceof RexCall call) {
            if (callNotEvaluated(call) || isDecimalDivision(call))
                return false;
            for (RexNode operand : call.getOperands())
                if (!evaluatedAsFeldera(operand))
                    return false;
        }
        return true;
    }

    @Override
    public void reduce(RexBuilder rexBuilder, List<RexNode> constExps, List<RexNode> reducedValues) {
        List<Boolean> evaluate = new ArrayList<>();
        List<RexNode> evaluated = new ArrayList<>();
        DecimalDivisionEvaluator divisions = new DecimalDivisionEvaluator(rexBuilder);
        for (RexNode constant : constExps) {
            RexNode expression = constant.accept(divisions);
            boolean e = evaluatedAsFeldera(expression);
            evaluate.add(e);
            if (e)
                evaluated.add(expression);
        }

        List<RexNode> values = new ArrayList<>();
        super.reduce(rexBuilder, evaluated, values);
        int next = 0;
        for (int i = 0; i < constExps.size(); i++) {
            if (evaluate.get(i)) {
                reducedValues.add(values.get(next));
                next++;
            } else {
                reducedValues.add(constExps.get(i));
            }
        }
    }
}
