package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler;

import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlDataTypeSpec;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlIntervalQualifier;
import org.apache.calcite.sql.SqlJdbcFunctionCall;
import org.apache.calcite.sql.SqlJoin;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlDatePartFunction;
import org.apache.calcite.sql.fun.SqlInOperator;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.validate.SelectScope;
import org.apache.calcite.sql.validate.SqlNameMatcher;
import org.apache.calcite.sql.validate.SqlValidatorCatalogReader;
import org.apache.calcite.sql.validate.SqlValidatorImpl;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.Optionality;
import org.dbsp.sqlCompiler.compiler.Documentation;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.TypeCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.CustomFunctions.TimestampAddFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.functions.SqlSafeCastFunction;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer.RejectUnsupportedPlans;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

import static org.apache.calcite.util.Static.RESOURCE;

/** Extension of Calcite's validator. 
 * Rejects these comparisons with a ROW value:
 * <ul>
 *   <li>{@code IN}, {@code NOT IN}, and the comparisons with {@code SOME}, {@code ANY},
 *   or {@code ALL} whose left operand is a ROW value, such as {@code (a, b)};</li>
 *   <li>comparisons between a ROW value and a scalar sub-query.</li>
 * </ul>
 *
 * <p>Rejects {@code CAST} with a {@code FORMAT}.
 *
 * <p>Also rejects {@code SIMILAR TO}, {@code MODE(DISTINCT ...)}, {@code WITHIN DISTINCT},
 * window functions with {@code DISTINCT}, {@code ORDER BY}, or {@code FILTER} where a window does
 * not support them, ROWS window frames with an offset that is not an integer, data types with a
 * charset other than UTF-8, and operations that need the date of a TIME value. */
public class FelderaSqlValidator extends SqlValidatorImpl {
    public static final Documentation.Link CAST_FORMAT_DOCUMENTATION =
            new Documentation.Link("sql/unsupported-operations", "cast-with-format");
    public static final Documentation.Link DISTINCT_WINDOW_DOCUMENTATION =
            new Documentation.Link("sql/unsupported-operations", "distinct-in-window-aggregates");
    public static final Documentation.Link WINDOW_CLAUSES_DOCUMENTATION =
            new Documentation.Link("sql/unsupported-operations", "order-by-and-filter-in-window-functions");
    public static final Documentation.Link WITHIN_DISTINCT_DOCUMENTATION =
            new Documentation.Link("sql/unsupported-operations", "within-distinct-not-supported");

    /** Index of the EXCLUDE clause in the operands of a {@link SqlWindow} */
    private static final int WINDOW_EXCLUDE_OPERAND = 8;

    /** The functions that extract a part of a TIME value */
    private static final Set<SqlOperator> TIME_PARTS = Set.of(
            SqlStdOperatorTable.HOUR, SqlStdOperatorTable.MINUTE, SqlStdOperatorTable.SECOND);

    /** Maps a position in the statement to the position reported to the user */
    private final UnaryOperator<SqlParserPos> sourcePositionRemap;
    /** False if the program sets FELDERA_ALLOW_DUPLICATE_COLUMNS to OFF */
    private final BooleanSupplier allowDuplicateColumns;

    public FelderaSqlValidator(
            SqlOperatorTable operatorTable, SqlValidatorCatalogReader catalogReader,
            RelDataTypeFactory typeFactory, Config config,
            UnaryOperator<SqlParserPos> sourcePositionRemap, BooleanSupplier allowDuplicateColumns) {
        super(operatorTable, catalogReader, typeFactory, config);
        this.sourcePositionRemap = sourcePositionRemap;
        this.allowDuplicateColumns = allowDuplicateColumns;
    }

    /** Add a column from the expansion of {@code *} to a SELECT list.  Calcite renames the column
     * if its name is already in the list; restore the name if duplicate columns are not allowed. */
    @Override
    protected void addToSelectList(
            List<SqlNode> list, Set<String> aliases, List<Map.Entry<String, RelDataType>> fields,
            SqlNode column, SelectScope scope, boolean includeSystemVars) {
        super.addToSelectList(list, aliases, fields, column, scope, includeSystemVars);
        if (this.allowDuplicateColumns.getAsBoolean())
            return;
        String name = Objects.requireNonNull(SqlValidatorUtil.alias(column));
        RelDataType type = Utilities.last(fields).getValue();
        list.set(list.size() - 1, column);
        fields.set(fields.size() - 1, Map.entry(name, type));
    }

    /** Replace {fn TIMESTAMPADD(...)}, for which Calcite uses its own operator, with TIMESTAMPADD(...) */
    // TODO: remove this method when https://issues.apache.org/jira/browse/CALCITE-8129 is fixed
    @Override
    @Nullable
    protected SqlNode performUnconditionalRewrites(@Nullable SqlNode node, boolean underFrom) {
        if (node instanceof SqlCall call && call.getOperator() instanceof SqlJdbcFunctionCall function
                && function.getName().equals("{fn TIMESTAMPADD}"))
            node = TimestampAddFunction.INSTANCE.createCall(call.getParserPosition(), call.getOperandList());
        return super.performUnconditionalRewrites(node, underFrom);
    }

    @Override
    public void validateDataType(SqlDataTypeSpec dataType) {
        Utf8Strings.checkType(dataType.getTypeNameSpec(), this.sourcePositionRemap);
        super.validateDataType(dataType);
    }

    /** True if 'name' is the common column of a RIGHT or FULL join in 'from' */
    private boolean isOuterCommonColumn(SqlNode from, String name) {
        if (!(from instanceof SqlJoin join))
            return false;
        List<String> names = this.usingNames(join);
        if (names == null || this.getCatalogReader().nameMatcher().indexOf(names, name) < 0)
            // Only one input has the column
            return this.isOuterCommonColumn(join.getLeft(), name) || this.isOuterCommonColumn(join.getRight(), name);
        return join.getJoinType().generatesNullsOnLeft() || this.isOuterCommonColumn(join.getLeft(), name);
    }

    /** Throw if a common column of 'join' is also the common column of a RIGHT or FULL join in its inputs.
     * Calcite uses the column of the left table, which can be NULL when the common column is not. */
    // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8132 is fixed
    @Override
    protected void validateJoin(SqlJoin join, SqlValidatorScope scope) {
        super.validateJoin(join, scope);
        List<String> names = this.usingNames(join);
        if (names == null)
            return;
        for (String name : names)
            if (this.isOuterCommonColumn(join.getLeft(), name) || this.isOuterCommonColumn(join.getRight(), name))
                throw new UnimplementedException("Column " + Utilities.singleQuote(name) +
                        " is the common column of a RIGHT or FULL join and of another join with USING or NATURAL.",
                        8563, "You can write the RIGHT or FULL join as a subquery, for example " +
                        "(SELECT * FROM a FULL JOIN b USING (" + name + ")) AS t.",
                        CalciteObject.create(this.sourcePositionRemap.apply(join.getParserPosition())));
    }

    /** True if 'name' is the alias of an output column of 'select' that is not the input column 'name' */
    private boolean isOutputAlias(SqlSelect select, String name) {
        SqlNameMatcher matcher = this.getCatalogReader().nameMatcher();
        for (SqlNode item : select.getSelectList()) {
            String alias = SqlValidatorUtil.alias(item);
            if (alias != null && matcher.matches(alias, name) &&
                    !(SqlUtil.stripAs(item) instanceof SqlIdentifier id && matcher.matches(Utilities.last(id.names), name)))
                return true;
        }
        return false;
    }

    /** Throw if a name in HAVING is both a grouped column and the alias of another output column.
     * Calcite uses the output column if GROUP BY has the grouped column inside ROLLUP, CUBE, or
     * GROUPING SETS, or if the grouped column is the common column of a join. */
    // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8134 is fixed
    @Override
    protected void validateHavingClause(SqlSelect select) {
        SqlNodeList group = select.getGroup();
        if (group != null && select.getHaving() != null) {
            Set<String> grouped = new HashSet<>();
            group.accept(new SqlBasicVisitor<Void>() {
                @Override
                public Void visit(SqlIdentifier id) {
                    grouped.add(Utilities.last(id.names));
                    return null;
                }

                @Override
                public Void visit(SqlCall call) {
                    return switch (call.getKind()) {
                        // ROW is a list of columns in parentheses, AS is the common column of a join
                        case GROUP_BY_DISTINCT, ROLLUP, CUBE, GROUPING_SETS, ROW, AS -> super.visit(call);
                        default -> null;
                    };
                }
            });
            // Calcite uses the grouped column if it is an element of GROUP BY
            for (SqlNode node : group)
                if (node instanceof SqlIdentifier id)
                    grouped.remove(Utilities.last(id.names));
            select.getHaving().accept(new SqlBasicVisitor<Void>() {
                @Override
                public Void visit(SqlIdentifier id) {
                    if (id.isSimple() && grouped.contains(id.getSimple()) && isOutputAlias(select, id.getSimple()))
                        throw new UnimplementedException("In HAVING, " + Utilities.singleQuote(id.getSimple()) +
                                " is the name of both a grouped column and another output column.",
                                8623, "You can write the grouped column with the name of its table, for example t." +
                                id.getSimple() + ".",
                                CalciteObject.create(sourcePositionRemap.apply(id.getParserPosition())));
                    return null;
                }

                @Override
                public Void visit(SqlCall call) {
                    // In the arguments of an aggregate Calcite uses the input column
                    boolean aggregate = call.getOperator().isAggregator() && call.getKind() != SqlKind.GROUPING;
                    return aggregate || call.isA(SqlKind.QUERY) || call.getKind() == SqlKind.LAMBDA
                            ? null : super.visit(call);
                }
            });
        }
        super.validateHavingClause(select);
    }

    /** Throw if the only aggregates of 'select' are inside OVER in ORDER BY, or in the WINDOW clause.
     * Calcite rejects the other aggregates in the ORDER BY of a SELECT that is not an aggregate query,
     * but does not find these, and then the SELECT returns all the input rows. */
    // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8137 is fixed
    @Override
    protected void validateOrderList(SqlSelect select) {
        if (!this.isAggregate(select)) {
            SqlBasicVisitor<Void> findAggregate = new SqlBasicVisitor<>() {
                @Override
                public Void visit(SqlCall call) {
                    if (call.isA(SqlKind.QUERY))
                        return null;
                    boolean hasAggregate = switch (call.getKind()) {
                        case WINDOW -> isOverAggregateWindow(call);
                        case OVER -> windowFunction(call) instanceof SqlCall function &&
                                Linq.any(function.getOperandList(), o -> isOverAggregateWindow(o));
                        default -> false;
                    };
                    if (hasAggregate)
                        throw new UnimplementedException("Aggregate expression is illegal in the ORDER BY or WINDOW " +
                                "clause of a SELECT that is not an aggregate query.",
                                8697, "You can add GROUP BY () to the SELECT.",
                                CalciteObject.create(sourcePositionRemap.apply(call.getParserPosition())));
                    return super.visit(call);
                }
            };
            select.getWindowList().accept(findAggregate);
            if (select.getOrderList() != null)
                select.getOrderList().accept(findAggregate);
        }
        super.validateOrderList(select);
    }

    /** True if the expression has a ROW type */
    private boolean isRow(SqlValidatorScope scope, SqlNode expression) {
        return this.deriveType(scope, expression).isStruct();
    }

    /** The position of 'node' in the program that the user wrote */
    private SourcePositionRange getPositionRange(SqlNode node) {
        return new SourcePositionRange(this.sourcePositionRemap.apply(node.getParserPosition()));
    }

    private CompilationError rowComparisonError(SqlCall call, String message) {
        return new CompilationError(this.getPositionRange(call), RejectUnsupportedPlans.ERROR_KIND,
                message + ".\n" + RejectUnsupportedPlans.ROW_DOCUMENTATION.citation());
    }

    /** Throw if the left operand of IN, NOT IN, SOME, or ALL is a ROW value */
    private void checkQuantified(SqlValidatorScope scope, SqlCall call, SqlInOperator operator) {
        if (!this.isRow(scope, call.operand(0)))
            return;
        String rewrite = call.getKind() == SqlKind.NOT_IN || call.getKind() == SqlKind.ALL ?
                "NOT EXISTS" : "EXISTS";
        throw this.rowComparisonError(call, "ROW values cannot be compared using " +
                Utilities.singleQuote(operator.getName()) + "; consider using " +
                Utilities.singleQuote(rewrite) + " instead");
    }

    /** Throw if a comparison that Feldera rejects on ROW values compares a ROW value
     * with a scalar sub-query */
    private void checkScalarQuery(SqlValidatorScope scope, SqlCall call) {
        SqlNode left = call.operand(0);
        SqlNode right = call.operand(1);
        SqlNode other;
        if (left.getKind() == SqlKind.SCALAR_QUERY)
            other = right;
        else if (right.getKind() == SqlKind.SCALAR_QUERY)
            other = left;
        else
            return;
        String operator = Utilities.singleQuote(call.getOperator().getName().toUpperCase(Locale.ROOT));
        String message = RejectUnsupportedPlans.rowComparisonMessage(call.getKind(), operator, true);
        if (message != null && this.isRow(scope, other))
            throw this.rowComparisonError(call, message);
    }

    /** Throw if 'node' is one of the rejected comparisons with a ROW value */
    private void checkRowComparison(SqlValidatorScope scope, SqlNode node) {
        if (node instanceof SqlCall call) {
            if (call.getOperator() instanceof SqlInOperator operator)
                this.checkQuantified(scope, call, operator);
            else if (call.getKind().belongsTo(SqlKind.BINARY_COMPARISON))
                this.checkScalarQuery(scope, call);
        }
    }

    // Calcite derives the types of the operands of a comparison while it infers the
    // types of unknown operands, before it derives the type of the comparison
    @Override
    protected void inferUnknownTypes(RelDataType inferredType, SqlValidatorScope scope, SqlNode node) {
        this.checkRowComparison(scope, node);
        super.inferUnknownTypes(inferredType, scope, node);
    }

    private boolean isDistinct(SqlCall call) {
        SqlLiteral quantifier = call.getFunctionQuantifier();
        return quantifier != null && quantifier.getValue() == SqlSelectKeyword.DISTINCT;
    }

    /** The function that the OVER call computes, without the FILTER, IGNORE NULLS, or RESPECT NULLS around it */
    private static SqlNode windowFunction(SqlCall over) {
        SqlNode function = over.operand(0);
        while (function.getKind() == SqlKind.FILTER
                || function.getKind() == SqlKind.IGNORE_NULLS
                || function.getKind() == SqlKind.RESPECT_NULLS)
            function = ((SqlCall) function).operand(0);
        return function;
    }

    /** Replace the names in a window such as OVER (w ROWS CURRENT ROW) with the definitions of the named
     * windows.  Differs from Calcite, which loses the frame of a window that refers to a named window, and
     * the PARTITION BY and ORDER BY of a window that is two or more references away. */
    // TODO: fix in Calcite, then remove this method; see https://github.com/feldera/feldera/issues/8531
    @Override
    public SqlWindow resolveWindow(SqlNode windowOrName, SqlValidatorScope scope) {
        SqlWindow window = windowOrName instanceof SqlIdentifier name ?
                this.getWindowByName(name, scope) : (SqlWindow) windowOrName;
        // The window, the window that it refers to, and so on
        List<SqlWindow> chain = new ArrayList<>();
        chain.add(window);
        while (window.getRefName() != null) {
            SqlIdentifier reference = window.getRefName();
            window = this.getWindowByName(reference, scope);
            if (chain.contains(window))
                throw new CompilationError("Window " + Utilities.singleQuote(reference.getSimple()) +
                        " is defined in terms of itself", CalciteObject.create(reference));
            chain.add(window);
        }
        SqlWindow result = window;
        for (int i = chain.size() - 2; i >= 0; i--) {
            SqlWindow current = chain.get(i);
            result = current.overlay(result, this);
            result.setLowerBound(current.getLowerBound());
            result.setUpperBound(current.getUpperBound());
            result.setOperand(WINDOW_EXCLUDE_OPERAND, current.getExclude());
        }
        return result;
    }

    /** Throw if the offset of a ROWS frame bound does not have an integer type.  Calcite checks only the
     * offsets that are numeric literals. */
    private void checkRowsBound(@Nullable SqlNode bound, SqlValidatorScope scope) {
        if (bound == null || (bound.getKind() != SqlKind.PRECEDING && bound.getKind() != SqlKind.FOLLOWING))
            return;
        SqlNode offset = ((SqlCall) bound).operand(0);
        if (offset instanceof SqlNumericLiteral)
            return;
        RelDataType type = this.deriveType(scope, offset);
        boolean isInteger = SqlTypeUtil.isExactNumeric(type) && type.getScale() == 0;
        if (!isInteger && !SqlTypeUtil.isNull(type))
            throw this.newValidationError(offset, RESOURCE.rowMustBeNonNegativeIntegral());
    }

    @Override
    public void validateWindow(SqlNode windowOrName, SqlValidatorScope scope,
                               @Nullable SqlCall call, @Nullable SqlNodeList groupOrderList) {
        super.validateWindow(windowOrName, scope, call, groupOrderList);
        SqlWindow window = this.resolveWindow(windowOrName, scope);
        if (window.isRows()) {
            this.checkRowsBound(window.getLowerBound(), scope);
            this.checkRowsBound(window.getUpperBound(), scope);
        }
    }

    /** Throw if the function of the OVER call has DISTINCT, ORDER BY, or FILTER where a window does not
     * support them.  The conversion drops DISTINCT from the aggregates that ignore it, such as MIN, so
     * these are accepted in a window. */
    private void checkWindowFunction(SqlCall over) {
        if (!(windowFunction(over) instanceof SqlCall call)
                || !(call.getOperator() instanceof SqlAggFunction function))
            return;
        if (this.isDistinct(call) && function.getDistinctOptionality() != Optionality.IGNORED)
            throw new UnsupportedException("Window aggregates do not support DISTINCT.\n" +
                    DISTINCT_WINDOW_DOCUMENTATION.citation(), this.getPositionRange(call));
        // The parser represents ORDER BY as a list after the arguments of ARRAY_AGG and similar functions,
        // and as a SET_SEMANTICS_TABLE call around the last argument of the other functions
        if (Linq.any(call.getOperandList(), operand -> operand instanceof SqlNodeList ||
                (operand != null && operand.getKind() == SqlKind.SET_SEMANTICS_TABLE)))
            throw new UnsupportedException("Window aggregates do not support ORDER BY in their arguments.\n" +
                    WINDOW_CLAUSES_DOCUMENTATION.citation(), this.getPositionRange(call));
        if (function.requiresOver() && over.operand(0).getKind() == SqlKind.FILTER)
            throw new UnsupportedException("Window function " + Utilities.singleQuote(function.getName()) +
                    " does not support FILTER.\n" +
                    WINDOW_CLAUSES_DOCUMENTATION.citation(), this.getPositionRange(call));
        // Calcite replaces the FILTER with a CASE that gives NULL for the other rows
        // TODO: remove this check when https://issues.apache.org/jira/browse/CALCITE-8131 is fixed
        if (!function.skipsNullInputs() && over.operand(0).getKind() == SqlKind.FILTER)
            throw new UnimplementedException("Window function " + Utilities.singleQuote(function.getName()) +
                    " does not support FILTER.", 8546,
                    "If the values are never NULL, you can use " + function.getName() +
                            "(CASE WHEN condition THEN value END) IGNORE NULLS.",
                    CalciteObject.create(this.sourcePositionRemap.apply(call.getParserPosition())));
    }

    /** Throw if 'call' applies SIMILAR TO, MODE(DISTINCT), WITHIN DISTINCT, or a window function
     * with a clause that windows do not support. */
    private void checkUnsupported(SqlCall call) {
        switch (call.getKind()) {
            case SIMILAR -> throw new UnimplementedException("Function " +
                    Utilities.singleQuote(call.getOperator().getName()) + " not yet implemented",
                    CalciteObject.create(this.sourcePositionRemap.apply(call.getParserPosition())));
            case WITHIN_DISTINCT -> throw new UnsupportedException(
                    "WITHIN DISTINCT is not supported.\n" + WITHIN_DISTINCT_DOCUMENTATION.citation(),
                    this.getPositionRange(call));
            case MODE -> {
                if (this.isDistinct(call))
                    throw new UnsupportedException("MODE does not support DISTINCT", this.getPositionRange(call));
            }
            case OVER -> this.checkWindowFunction(call);
            default -> {}
        }
    }

    /** Throw if 'call' is a CAST with a FORMAT */
    private void checkCastFormat(SqlCall call) {
        // The operands are the value, the type, and the optional format
        if (call.getKind() == SqlKind.CAST && call.operandCount() > 2)
            throw new UnsupportedException("CAST with a FORMAT is not supported.\n" +
                    CAST_FORMAT_DOCUMENTATION.citation(), this.getPositionRange(call));
    }

    /** True if the type of 'node' is known, and it is TIME */
    private boolean isTime(SqlNode node) {
        RelDataType type = this.getValidatedNodeTypeIfKnown(node);
        return type != null && type.getSqlTypeName() == SqlTypeName.TIME;
    }

    /** Throw if 'call' is the subtraction of two TIME values, and the unit of the result is
     * a MONTH or longer */
    private void checkTimeDifference(SqlCall call, SqlNode left, SqlNode right, SqlIntervalQualifier unit) {
        if (unit.isYearMonth() && this.isTime(left) && this.isTime(right))
            throw new CompilationError("The difference between two TIME values cannot be expressed in " + unit,
                    this.getPositionRange(call));
    }

    /** Throw if 'call' needs the date of a TIME value */
    private void checkTimeOperands(SqlCall call) {
        SqlOperator operator = call.getOperator();
        if (operator instanceof SqlDatePartFunction) {
            if (this.isTime(call.operand(0)) && !TIME_PARTS.contains(operator))
                throw new CompilationError(Utilities.singleQuote(operator.getName()) +
                        " cannot be applied to a TIME value", this.getPositionRange(call));
        } else if (operator == SqlStdOperatorTable.TIMESTAMP_DIFF) {
            this.checkTimeDifference(call, call.operand(1), call.operand(2), call.operand(0));
        } else if (operator == SqlStdOperatorTable.MINUS_DATE) {
            this.checkTimeDifference(call, call.operand(0), call.operand(1), call.operand(2));
        }
    }

    @Override
    public RelDataType deriveType(SqlValidatorScope scope, SqlNode expr) {
        this.checkRowComparison(scope, expr);
        RelDataType type = super.deriveType(scope, expr);
        // After the derivation, which resolves the functions named in the call
        if (expr instanceof SqlCall call) {
            this.checkUnsupported(call);
            this.checkCastFormat(call);
            this.checkTimeOperands(call);
            if (call.getKind() == SqlKind.ROW || call.getKind() == SqlKind.CAST
                    || call.getOperator() == SqlSafeCastFunction.INSTANCE)
                TypeCompiler.checkRowFields(type, this.getPositionRange(call));
        }
        return type;
    }
}
