package org.dbsp.sqlCompiler.compiler.visitors.outer.temporal;

import org.dbsp.sqlCompiler.circuit.operator.DBSPFilterOperator;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.IMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineTransferFunctions;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.NoWaterline;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Break a Boolean expression into a series of conjunctions, some of which
 * may be implemented as temporal filters.  A temporal filter compares an expression
 * over the data row with an expression over a clock: a value that never decreases.
 */
class FindComparisons {
    /** Parameter of the predicate that holds the data row */
    final DBSPParameter parameter;
    /**
     * List of Boolean expressions; a NonTemporalComparison may appear in the last position only
     */
    final List<BooleanExpression> comparisons;
    final WaterlineTransferFunctions mono;
    /** True for an expression that reads the clock */
    final Predicate<DBSPExpression> readsClock;
    final Set<DBSPOpcode> compOpcodes;

    /** Decomposes a predicate.
     * @param parameter  Parameter of the predicate that holds the data row.
     * @param predicate  Predicate to decompose; a tree.
     * @param readsClock True for an expression that reads the clock.
     * @param mono       The waterline analysis of the subexpressions of {@code predicate}. */
    FindComparisons(DBSPParameter parameter, DBSPExpression predicate,
                    Predicate<DBSPExpression> readsClock, WaterlineTransferFunctions mono) {
        this.parameter = parameter;
        this.mono = mono;
        this.comparisons = new ArrayList<>();
        this.readsClock = readsClock;
        this.compOpcodes = new HashSet<>() {{
            add(DBSPOpcode.LT);
            add(DBSPOpcode.LTE);
            add(DBSPOpcode.GTE);
            add(DBSPOpcode.GT);
            // EQ is desugared by DesugarNowEquality
        }};

        // If the filter is wrap_bool(expression), analyze expression
        this.analyzeConjunction(predicate.stripWrapBool());
    }

    /** Analyze a filter expression from a filter operator.
     * @param function A function to decompose.  May not be exactly
     *                 the closure of the operator -- it may be rewritten as a tree.
     * @return A decomposition of the function into a list of comparisons */
    public static List<BooleanExpression> decomposeIntoTemporalFilters(
            DBSPCompiler compiler, DBSPFilterOperator operator, DBSPClosureExpression function) {
        Utilities.enforce(function.parameters.length == 1);
        DBSPParameter param = function.parameters[0];
        IMaybeHasWaterline noWaterline = NoWaterline.noWaterline(param.getType().deref());
        WaterlineTransferFunctions mono = new WaterlineTransferFunctions(
                compiler, operator, WaterlineTransferFunctions.ArgumentKind.ZSet, noWaterline);
        mono.apply(function);

        FindComparisons analyzer = new FindComparisons(
                param, function.body, e -> ContainsNow.find(compiler, e), mono);
        return analyzer.comparisons;
    }

    BooleanExpression nonTemporal(DBSPExpression expression) {
        if (this.readsClock.test(expression))
            return new NonTemporalFilter(expression);
        return new NoNow(expression);
    }

    /**
     * Analyze a conjunction; return 'false' if some NonTemporalFilters were found.
     * When this function returns, this.comparisons contains a full
     * decomposition of 'expression'.
     */
    boolean analyzeConjunction(DBSPExpression expression) {
        DBSPBinaryExpression binary = expression.as(DBSPBinaryExpression.class);
        if (binary == null) {
            this.comparisons.add(this.nonTemporal(expression));
            return false;
        }
        if (binary.opcode == DBSPOpcode.AND) {
            boolean foundLeft = this.analyzeConjunction(binary.left);
            if (!foundLeft) {
                BooleanExpression last = Utilities.removeLast(this.comparisons);
                BooleanExpression right = this.nonTemporal(binary.right);
                if (last.is(NonTemporalFilter.class) ||
                        (last.is(NoNow.class) && right.is(NoNow.class)))
                    this.comparisons.add(last.combine(right));
                else {
                    this.comparisons.add(last);
                    this.comparisons.add(right);
                }
                return false;
            }
            return this.analyzeConjunction(binary.right);
        } else {
            boolean decomposed = this.findComparison(binary);
            if (!decomposed) {
                BooleanExpression be = this.nonTemporal(expression);
                this.comparisons.add(be);
            }
            return decomposed;
        }
    }

    /**
     * See if a binary expression can be implemented as a temporal filter.
     * Return 'false' if the expression contains now() but is not a temporal filter.
     * If it returns 'true', the expression is added to this.comparisons.
     */
    boolean findComparison(DBSPBinaryExpression binary) {
        if (!this.readsClock.test(binary)) {
            NoNow expression = new NoNow(binary);
            this.comparisons.add(expression);
            return true;
        }

        if (!this.compOpcodes.contains(binary.opcode))
            return false;
        boolean leftHasNow = this.readsClock.test(binary.left);
        boolean rightHasNow = this.readsClock.test(binary.right);
        if (leftHasNow == rightHasNow) {
            // Both true or both false
            return false;
        }

        DBSPExpression withNow = leftHasNow ? binary.left : binary.right;
        DBSPExpression withoutNow = leftHasNow ? binary.right : binary.left;

        // The expression that reads the clock must be monotone
        WaterlineExpression me = this.mono.maybeGet(withNow);
        if (me == null || !me.mayHaveWaterline())
            return false;

        DBSPOpcode opcode = leftHasNow ? RewriteNow.swappedOpcode(binary.opcode) : binary.opcode;
        TemporalFilter comp = new TemporalFilter(this.parameter, withoutNow, withNow, opcode);
        this.comparisons.add(comp);
        return true;
    }
}
