package org.dbsp.sqlCompiler.circuit.operator;

import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.VisitDecision;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPDirectComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeFunction;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRef;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.util.List;
import java.util.Objects;

/** A high-level representation of the ASOF JOIN.  Converted to a pair of
 * {@link DBSPMapIndexOperator} and one {@link DBSPConcreteAsofJoinOperator}. */
public final class DBSPAsofJoinOperator extends DBSPJoinBaseOperator implements IContainsIntegrator, IIncremental {
    // Usually a DBSPComparatorExpression
    // https://github.com/feldera/feldera/issues/2212
    public final DBSPExpression comparator;
    public final int leftTimestampIndex;
    public final int rightTimestampIndex;
    public final boolean isLeft;

    /**
     * Create an ASOF join operator
     *
     * @param node            Calcite node
     * @param outputType      Output type of operator
     * @param function        Closure from key, valueLeft, valueRight.nullableCast()  to result type
     * @param leftTimestampIndex Index of left timestamp in left tuple.
     * @param rightTimestampIndex Index of right timestamp in right tuple
     * @param comparator      Function that compares two timestamps.
     * @param isLeft          True if this is a left join
     * @param left            Left input
     * @param right           Right input
     */
    public DBSPAsofJoinOperator(CalciteRelNode node, DBSPTypeZSet outputType,
                                DBSPExpression function,
                                int leftTimestampIndex,
                                int rightTimestampIndex,
                                DBSPExpression comparator,
                                boolean isLeft,
                                OutputPort left, OutputPort right) {
        super(node, "asof_join_abstract", function, outputType, left, right, false);
        this.isLeft = isLeft;
        this.comparator = comparator;
        this.leftTimestampIndex = leftTimestampIndex;
        this.rightTimestampIndex = rightTimestampIndex;
        DBSPType elementResultType = this.getOutputZSetElementType();
        this.checkResultType(function, elementResultType);

        // Note that the third argument of the function may not match in type the right join input:
        // if the join is left join, the argument is always nullable, even if the input is not.
        DBSPType[] argumentTypes = function.getType().to(DBSPTypeFunction.class).parameterTypes;
        Utilities.enforce(argumentTypes.length == 3);
        Utilities.enforce(leftTimestampIndex >= 0 &&
                leftTimestampIndex <= argumentTypes[1].to(DBSPTypeRef.class).deref().to(DBSPTypeTuple.class).size());
        Utilities.enforce(rightTimestampIndex >= 0 &&
                rightTimestampIndex <= argumentTypes[2].to(DBSPTypeRef.class).deref().to(DBSPTypeTuple.class).size());
    }

    /** Include both timestamp reads when computing the fields needed by this join. */
    public DBSPClosureExpression fieldUseClosure() {
        var function = this.getClosureFunction();
        DBSPTupleExpression tuple = function.body.to(DBSPTupleExpression.class);
        Utilities.enforce(tuple.fields != null);
        DBSPExpression[] extra = new DBSPExpression[tuple.size() + 2];
        System.arraycopy(tuple.fields, 0, extra, 0, tuple.size());
        extra[tuple.size()] = function.parameters[1].asVariable().deref().field(this.leftTimestampIndex);
        extra[tuple.size() + 1] = function.parameters[2].asVariable().deref().field(this.rightTimestampIndex);
        return new DBSPTupleExpression(extra).closure(function.parameters);
    }

    @Override
    public void accept(CircuitVisitor visitor) {
        visitor.push(this);
        VisitDecision decision = visitor.preorder(this);
        if (!decision.stop())
            visitor.postorder(this);
        visitor.pop(this);
    }

    @Override
    public void accept(InnerVisitor visitor) {
        super.accept(visitor);
        visitor.property("comparator");
        this.comparator.accept(visitor);
    }

    /** True if the match condition requires the left timestamp to be after the right one, with
     * {@code >} or {@code >=}, so that a left row matches the latest right row preceding it. */
    public boolean isLeftAfterRight() {
        return this.comparator.is(DBSPDirectComparatorExpression.class) &&
                this.comparator.to(DBSPDirectComparatorExpression.class).ascending;
    }

    @Override
    public DBSPSimpleOperator with(
            @Nullable DBSPExpression function, DBSPType outputType,
            List<OutputPort> newInputs, boolean force) {
        if (this.mustReplace(force, function, newInputs, outputType)) {
            return new DBSPAsofJoinOperator(this.getRelNode(),
                    outputType.to(DBSPTypeZSet.class), Objects.requireNonNull(function),
                    this.leftTimestampIndex, this.rightTimestampIndex,
                    this.comparator, this.isLeft, newInputs.get(0), newInputs.get(1))
                    .copyAnnotations(this);
        }
        return this;
    }

    @Override
    public boolean equivalent(DBSPOperator other) {
        if (!super.equivalent(other))
            return false;
        DBSPAsofJoinOperator otherOperator = other.as(DBSPAsofJoinOperator.class);
        if (otherOperator == null)
            return false;
        return this.isLeft == otherOperator.isLeft &&
                this.leftTimestampIndex == otherOperator.leftTimestampIndex &&
                this.rightTimestampIndex == otherOperator.rightTimestampIndex &&
                this.comparator.equivalent(otherOperator.comparator);
    }

    @SuppressWarnings("unused")
    public static DBSPAsofJoinOperator fromJson(JsonNode node, JsonDecoder decoder) {
        CommonInfo info = DBSPSimpleOperator.commonInfoFromJson(node, decoder);
        int leftTimestampIndex = Utilities.getIntProperty(node, "leftTimestampIndex");
        int rightTimestampIndex = Utilities.getIntProperty(node, "rightTimestampIndex");
        DBSPExpression comparator = fromJsonInner(node, "comparator", decoder, DBSPExpression.class);
        boolean isLeft = Utilities.getBooleanProperty(node, "isLeft");
        return new DBSPAsofJoinOperator(
                CalciteEmptyRel.INSTANCE, info.getZsetType(), info.getFunction(),
                leftTimestampIndex, rightTimestampIndex, comparator,
                isLeft, info.getInput(0), info.getInput(1))
                .addAnnotations(info.annotations(), DBSPAsofJoinOperator.class);
    }
}
