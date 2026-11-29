package org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.optimizer;

import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;
import org.apache.calcite.schema.impl.ScalarFunctionImpl;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.validate.SqlUserDefinedFunction;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/** Calcite's enumerable ARRAY_REVERSE mutates its argument. Janino can share
 * that argument with another expression in the same constant reduction. */
public final class ConstantArrayFunctions {
    private ConstantArrayFunctions() {}

    // Janino calls this method on already validated inputs during constant evaluation.
    public static @Nullable List<?> reverse(@Nullable List<?> array) {
        if (array == null)
            return null;
        var copy = new ArrayList<>(array);
        Collections.reverse(copy);
        return copy;
    }

    private static final SqlUserDefinedFunction REVERSE = new SqlUserDefinedFunction(
            new SqlIdentifier("FELDERA_FOLD_ARRAY_REVERSE", SqlParserPos.ZERO), SqlKind.OTHER_FUNCTION,
            SqlLibraryOperators.ARRAY_REVERSE.getReturnTypeInference(), null, null,
            Objects.requireNonNull(ScalarFunctionImpl.create(ConstantArrayFunctions.class, "reverse")));

    public static void reduce(RexBuilder builder, List<RexNode> expressions, List<RexNode> results) {
        var calls = new RexShuttle() {
            @Override public RexNode visitCall(RexCall call) {
                RexCall visited = (RexCall) super.visitCall(call);
                if (visited.getOperator() != SqlLibraryOperators.ARRAY_REVERSE)
                    return visited;
                return builder.makeCall(visited.getParserPosition(), visited.getType(), REVERSE, visited.operands);
            }
        };
        List<RexNode> rewritten = calls.apply(expressions);
        int start = results.size();
        RexUtil.EXECUTOR.reduce(builder, rewritten, results);
        // On an evaluation failure the executor returns its inputs. Keep the
        // evaluator-only function out of the plan that goes on to lowering.
        if (rewritten != expressions) {
            for (int i = 0; i < rewritten.size(); i++)
                if (results.get(start + i) == rewritten.get(i))
                    results.set(start + i, expressions.get(i));
        }
    }
}
