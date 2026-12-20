package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.util.Sarg;
import org.dbsp.util.Utilities;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Rewrites a SEARCH whose Sarg is a set of at least two points (IN), or the complement of
 * such a set (NOT IN), into an ARRAY_CONTAINS over a constant array:
 * <pre>
 * SEARCH(x, Sarg[p1, ..., pn])         =>  ARRAY_CONTAINS(ARRAY[p1, ..., pn], x)
 * SEARCH(x, Sarg[NOT p1, ..., pn])     =>  NOT ARRAY_CONTAINS(ARRAY[p1, ..., pn], x)
 * </pre>
 * A Sarg holds no NULL point.  ARRAY_CONTAINS(array, NULL) is FALSE, so for a nullable x the
 * result is {@code CASE WHEN x IS NULL THEN nullAs ELSE ... END}, where nullAs is the value of
 * the SEARCH for a NULL x.
 * Does not replace floating-point values. */
public class SearchToArrayContains extends RexShuttle {
    final RexBuilder builder;

    public SearchToArrayContains(RexBuilder builder) {
        this.builder = builder;
    }

    /** The value of a SEARCH over a Sarg with 'nullAs' for a NULL operand */
    private RexNode nullValue(Sarg<?> sarg, RelDataType type) {
        return switch (sarg.nullAs) {
            case TRUE -> this.builder.makeLiteral(true);
            case FALSE -> this.builder.makeLiteral(false);
            case UNKNOWN -> this.builder.makeNullLiteral(type);
        };
    }

    @Override
    public RexNode visitCall(RexCall call) {
        RexNode visited = super.visitCall(call);
        if (visited.getKind() != SqlKind.SEARCH)
            return visited;
        RexCall search = (RexCall) visited;
        RexNode x = search.operands.get(0);
        RexLiteral literal = (RexLiteral) search.operands.get(1);
        RelDataType valueType = literal.getType();
        if (SqlTypeUtil.isApproximateNumeric(valueType) || SqlTypeUtil.isApproximateNumeric(x.getType()))
            return search;

        Sarg<?> sarg = Objects.requireNonNull(literal.getValueAs(Sarg.class));
        boolean complemented = sarg.isComplementedPoints();
        if (!sarg.isPoints() && !complemented)
            return search;
        RangeSet<?> points = complemented ? sarg.rangeSet.complement() : sarg.rangeSet;
        if (points.asRanges().size() < 2)
            return search;

        // Same literals as the expansion of the SEARCH into comparisons
        List<RexNode> elements = new ArrayList<>();
        for (Range<?> point : points.asRanges())
            elements.add(this.builder.makeLiteral(point.lowerEndpoint(), valueType, true, true));
        RexNode array = this.builder.makeCall(SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR, elements);
        RexNode result = this.builder.makeCall(SqlLibraryOperators.ARRAY_CONTAINS, array, x);
        if (complemented)
            result = this.builder.makeCall(SqlStdOperatorTable.NOT, result);
        if (x.getType().isNullable()) {
            RexNode isNull = this.builder.makeCall(SqlStdOperatorTable.IS_NULL, x);
            result = this.builder.makeCall(search.getType(), SqlStdOperatorTable.CASE,
                    List.of(isNull, this.nullValue(sarg, search.getType()), result));
        }
        RexNode rewritten = result;
        Utilities.enforce(rewritten.getType().equals(search.getType()),
                () -> "Type of " + rewritten + " differs from the type of " + search);
        return rewritten;
    }
}
