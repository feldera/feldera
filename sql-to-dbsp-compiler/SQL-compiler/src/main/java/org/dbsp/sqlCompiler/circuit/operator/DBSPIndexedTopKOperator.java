package org.dbsp.sqlCompiler.circuit.operator;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPEqualityComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPPathExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPDecimalLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPIntLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPUSizeLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeUSize;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.List;
import java.util.Objects;

/** Apply a topK operation to each of the groups in an indexed collection.
 * This always sorts the elements of each group.
 * To sort the entire collection just group by (). */
public final class DBSPIndexedTopKOperator extends DBSPUnaryOperator
    implements IHasPostIntegrator, IIncremental {
    /** These values correspond to the SQL keywords
     * ROW, RANK, and DENSE RANK. */
    public enum Numbering {
        ROW_NUMBER,
        RANK,
        DENSE_RANK;

        public boolean mayHaveDuplicates() {
            return this != ROW_NUMBER;
        }
    }

    public final Numbering numbering;
    /** Limit K used by TopK.  Expected to be a constant */
    public final DBSPExpression limit;
    /** Closure which produces the output tuple.  The signature is
     * (i64, sorted_tuple) -> output_tuple.  i64 is the rank of the current row. */
    public final DBSPClosureExpression outputProducer;
    /** Only used when numbering != ROW_NUMBER.
     * In general if the function of the operator is a DBSPComparatorExpression x,
     * the equalityComparator is a DBSPEqualityComparator(x).  But these
     * two fields are treated differently when generating code -
     * the function is converted to a declaration, whereas the comparator is not. */
    public final DBSPEqualityComparatorExpression equalityComparator;

    static DBSPTypeIndexedZSet outputType(DBSPTypeIndexedZSet sourceType, @Nullable DBSPClosureExpression outputProducer) {
        if (outputProducer == null)
            return sourceType;
        return new DBSPTypeIndexedZSet(sourceType.getNode(), sourceType.keyType,
                outputProducer.getResultType());
    }

    /**
     * Create an {@link DBSPIndexedTopKOperator} operator.  This operator is incremental only.
     * For a non-incremental version it should be sandwiched between a D-I.
     * @param node            CalciteObject which produced this operator.
     * @param numbering       How items in each group are numbered.
     * @param comparator      A {@link DBSPComparatorExpression} used to sort items in each group
     *                        (later could be a {@link DBSPPathExpression} too).
     * @param limit           Max number of records output in each group.
     * @param equalityComparator Another representation of the comparator; see above.
     * @param outputProducer  Optional function with signature (rank, tuple) which produces the output.
     * @param source          Input operator.
     */
    public DBSPIndexedTopKOperator(CalciteRelNode node, Numbering numbering,
                                   DBSPExpression comparator, DBSPExpression limit,
                                   DBSPEqualityComparatorExpression equalityComparator,
                                   DBSPClosureExpression outputProducer,
                                   OutputPort source) {
        this(node, numbering, comparator, limit, equalityComparator, outputProducer, source,
                outputType(source.getOutputIndexedZSetType(), outputProducer));
    }

    private DBSPIndexedTopKOperator(CalciteRelNode node, Numbering numbering,
                                    DBSPExpression comparator, DBSPExpression limit,
                                    DBSPEqualityComparatorExpression equalityComparator,
                                    DBSPClosureExpression outputProducer,
                                    OutputPort source, DBSPTypeIndexedZSet outputType) {
        super(node, "topK", comparator, outputType, source);
        Utilities.enforce(comparator.is(DBSPComparatorExpression.class) ||
                comparator.is(DBSPPathExpression.class));
        this.limit = limit;
        this.numbering = numbering;
        this.outputProducer = outputProducer;
        this.equalityComparator = equalityComparator;
        Utilities.enforce(this.limit.getType().is(DBSPTypeUSize.class));
        var inputType = source.getOutputIndexedZSetType();
        Utilities.enforce(outputType.keyType.sameType(inputType.keyType));
        Utilities.enforce(outputType.elementType.sameType(
                outputProducer == null ? inputType.elementType : outputProducer.getResultType()));
    }

    /** The index of the first field of the output producer's tuple that is the rank parameter;
     * -1 if no field is the rank parameter. */
    public static int rankField(DBSPClosureExpression outputProducer) {
        DBSPTupleExpression produced = outputProducer.body.as(DBSPTupleExpression.class);
        if (produced == null || produced.fields == null)
            return -1;
        String rank = outputProducer.parameters[0].name;
        for (int i = 0; i < produced.fields.length; i++) {
            DBSPExpression field = produced.fields[i];
            if (field.is(DBSPVariablePath.class) && field.to(DBSPVariablePath.class).variable.equals(rank))
                return i;
        }
        return -1;
    }

    /** True if the output producer emits the rank parameter as one of its fields. */
    public static boolean emitsRank(DBSPClosureExpression outputProducer) {
        return rankField(outputProducer) >= 0;
    }

    /** True if the limit is the constant 1.  ORDER BY ... LIMIT wraps the literal,
     * whatever numeric type Calcite gave it, in a cast to USIZE; a limit computed
     * from an OFFSET is no literal. */
    public static boolean isLimitOne(DBSPExpression limit) {
        while (limit.is(DBSPCastExpression.class))
            limit = limit.to(DBSPCastExpression.class).source;
        if (limit.is(DBSPUSizeLiteral.class))
            return BigInteger.ONE.equals(limit.to(DBSPUSizeLiteral.class).value);
        if (limit.is(DBSPIntLiteral.class))
            return BigInteger.ONE.equals(limit.to(DBSPIntLiteral.class).getValue());
        if (limit.is(DBSPDecimalLiteral.class)) {
            BigDecimal value = limit.to(DBSPDecimalLiteral.class).value;
            return value != null && value.compareTo(BigDecimal.ONE) == 0;
        }
        return false;
    }

    /** True if the rows emitted within a group are distinct: ROW_NUMBER numbering
     * with the rank emitted, or with at most one row per group.  RANK and DENSE_RANK
     * repeat the rank for ties, and dropping the rank lets equal rows repeat. */
    public static boolean emitsDistinctRows(Numbering numbering, DBSPExpression limit,
                                            DBSPClosureExpression outputProducer) {
        return !numbering.mayHaveDuplicates() && (emitsRank(outputProducer) || isLimitOne(limit));
    }

    @Override
    public void accept(InnerVisitor visitor) {
        super.accept(visitor);
        visitor.property("limit");
        this.limit.accept(visitor);
        visitor.property("outputProducer");
        this.outputProducer.accept(visitor);
        visitor.property("equalityComparator");
        this.equalityComparator.accept(visitor);
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPIndexedTopKOperator otherOperator = other.as(DBSPIndexedTopKOperator.class);
        if (otherOperator == null)
            return false;
        return this.numbering == otherOperator.numbering &&
                EquivalenceContext.equiv(this.equalityComparator, otherOperator.equalityComparator) &&
                EquivalenceContext.equiv(this.outputProducer, otherOperator.outputProducer) &&
                EquivalenceContext.equiv(this.limit, otherOperator.limit);
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType)) {
            return new DBSPIndexedTopKOperator(this.getRelNode(), this.numbering,
                    Objects.requireNonNull(function).to(DBSPComparatorExpression.class),
                    this.limit, this.equalityComparator, this.outputProducer,
                    newInputs.get(0)).copyAnnotations(this);
        }
        return this;
    }

    @Override
    public void accept(CircuitVisitor visitor) {
        visitor.push(this);
        VisitDecision decision = visitor.preorder(this);
        if (!decision.stop())
            visitor.postorder(this);
        visitor.pop(this);
    }

    @SuppressWarnings("unused")
    public static DBSPIndexedTopKOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = commonInfoFromJson(node, decoder);
        DBSPExpression limit = fromJsonInner(node, "limit", decoder, DBSPExpression.class);
        Numbering numbering = Numbering.valueOf(Utilities.getStringProperty(node, "numbering"));
        DBSPClosureExpression outputProducer = fromJsonInner(node, "outputProducer", decoder, DBSPClosureExpression.class);
        DBSPEqualityComparatorExpression equalityComparator =
                fromJsonInner(node, "equalityComparator", decoder, DBSPEqualityComparatorExpression.class);
        return new DBSPIndexedTopKOperator(CalciteEmptyRel.INSTANCE, numbering,
                info.getFunction(),
                limit, equalityComparator, outputProducer, info.getInput(0), info.getIndexedZsetType())
                .addAnnotations(info.annotations(), DBSPIndexedTopKOperator.class);
    }
}
