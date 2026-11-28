package org.dbsp.sqlCompiler.compiler.sql.tools;

import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlSampleSpec;
import org.apache.calcite.sql.util.SqlShuttle;
import org.apache.calcite.util.Litmus;

import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/** Calcite AST equality with explicit value comparison for sample specifications.
 * SqlSampleSpec has no equals implementation, so ordinary equalsDeep rejects
 * even two independent parses of identical TABLESAMPLE SQL. */
final class ParserAstEquality {
    private ParserAstEquality() { }

    private static final class SampleLiteral extends SqlLiteral {
        SampleLiteral(SqlLiteral literal) {
            super(literal.getValue(), literal.getTypeName(), literal.getParserPosition());
        }

        // Verify the fields once against the pinned Calcite implementation.
        static {
            requireFields(SqlSampleSpec.class, Set.of());
            requireFields(SqlSampleSpec.SqlTableSampleSpec.class,
                    Set.of("bernoulli", "sampleRate", "repeatable", "repeatableSeed"));
            requireFields(SqlSampleSpec.SqlSubstitutionSampleSpec.class, Set.of("name"));
        }

        private static void requireFields(Class<?> type, Set<String> expected) {
            var fields = Arrays.stream(type.getDeclaredFields())
                    .filter(field -> !Modifier.isStatic(field.getModifiers()))
                    .map(java.lang.reflect.Field::getName).collect(Collectors.toSet());
            if (!fields.equals(expected))
                throw new IllegalStateException("Unreviewed fields on " + type.getName());
        }

        @Override public boolean equalsDeep(SqlNode node, Litmus litmus) {
            if (!(node instanceof SampleLiteral other)) return litmus.fail("Sample literal kinds differ");
            Object value = this.getValue();
            Object otherValue = other.getValue();
            if (this.getTypeName() != other.getTypeName()) return litmus.fail("Sample literal types differ");
            if (value instanceof SqlSampleSpec.SqlSubstitutionSampleSpec named)
                return otherValue instanceof SqlSampleSpec.SqlSubstitutionSampleSpec otherNamed
                        && named.getName().equals(otherNamed.getName())
                        ? litmus.succeed() : litmus.fail("Substitution samples differ");
            if (!(value instanceof SqlSampleSpec.SqlTableSampleSpec left)
                    || !(otherValue instanceof SqlSampleSpec.SqlTableSampleSpec right))
                return litmus.fail("Sampling methods differ");
            boolean equal = left.isBernoulli() == right.isBernoulli()
                    && left.sampleRate.equals(right.sampleRate)
                    && left.isRepeatable() == right.isRepeatable()
                    && left.getRepeatableSeed() == right.getRepeatableSeed();
            return equal ? litmus.succeed() : litmus.fail("Sample specification fields differ");
        }
    }

    private static SqlNode sampleValues(SqlNode node) {
        return Objects.requireNonNull(node.accept(new SqlShuttle() {
            @Override public SqlNode visit(SqlLiteral literal) {
                Object value = literal.getValue();
                if (value != null && (value.getClass() == SqlSampleSpec.SqlTableSampleSpec.class
                        || value.getClass() == SqlSampleSpec.SqlSubstitutionSampleSpec.class))
                    return new SampleLiteral(literal);
                return literal;
            }
        }));
    }

    static boolean equal(SqlNode left, SqlNode right) {
        return sampleValues(left).equalsDeep(sampleValues(right), Litmus.IGNORE);
    }
}
