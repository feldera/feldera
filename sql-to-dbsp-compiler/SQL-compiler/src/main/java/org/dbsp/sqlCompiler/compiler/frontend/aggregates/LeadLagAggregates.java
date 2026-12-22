package org.dbsp.sqlCompiler.compiler.frontend.aggregates;

import org.apache.calcite.rel.core.AggregateCall;
import org.apache.calcite.rel.core.Window;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexLiteral;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexUtil;
import org.apache.calcite.rex.RexWindowExclusion;
import org.apache.calcite.sql.SqlKind;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDeindexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDifferentiateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPLagOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSimpleOperator;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.errors.UnsupportedException;
import org.dbsp.sqlCompiler.compiler.frontend.CalciteToDBSPCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.TypeCompiler;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Simplify;
import org.dbsp.sqlCompiler.ir.IDBSPInnerNode;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPIntLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPLiteral;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;

import javax.annotation.Nullable;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A class representing a LEAD or LAG function
 */
public class LeadLagAggregates extends WindowAggregates {
    protected LeadLagAggregates(CalciteToDBSPCompiler compiler, Window window,
                                Window.Group group, int windowFieldIndex) {
        super(compiler, window, group, windowFieldIndex);
        if (group.exclude != RexWindowExclusion.EXCLUDE_NO_OTHER)
            throw new UnimplementedException("EXCLUDE in OVER", 457, node);
    }

    /** The constant expression that a window argument refers to, or null.
     * Calcite does not make window constants of casts to unsigned types,
     * so the window's input computes them. */
    @Nullable
    RexNode constantExpression(int argIndex) {
        RexLiteral constant = this.constantArgument(argIndex);
        if (constant != null)
            return constant;
        if (!(this.window.getInput() instanceof LogicalProject project))
            return null;
        RexNode expression = project.getProjects().get(argIndex);
        return RexUtil.isConstant(expression) ? expression : null;
    }

    /** The LAG or LEAD amount of {@code call}, or null if the amount is NULL. */
    @Nullable
    Integer getLeadLagAmount(AggregateCall call) {
        List<Integer> operands = call.getArgList();
        if (operands.size() <= 1)
            // Default LAG amount is 1
            return 1;

        RexNode constant = this.constantExpression(operands.get(1));
        if (constant != null) {
            Simplify simplify = new Simplify(this.compiler.compiler());
            IDBSPInnerNode amount = simplify.apply(this.eComp.compile(constant));
            if (amount.is(DBSPLiteral.class) && amount.to(DBSPLiteral.class).isNull())
                return null;
            if (amount.is(DBSPIntLiteral.class)) {
                BigInteger value = Objects.requireNonNull(amount.to(DBSPIntLiteral.class).getValue());
                // A symmetric range, so that LEAD can negate the amount
                if (value.abs().bitLength() >= Integer.SIZE)
                    throw new UnsupportedException(
                            "LAG/LEAD amount must be between -2147483647 and 2147483647: " + value, node);
                return value.intValue();
            }
        }
        throw new UnimplementedException("Currently LAG/LEAD amount must be a compile-time constant", 457, node);
    }

    /** A Map operator that appends a NULL field for each call to each row of {@code lastOperator}:
     * LAG and LEAD with a NULL amount give NULL, also when they have a default value.
     * The map is not inserted in the circuit. */
    DBSPSimpleOperator appendNulls(DBSPSimpleOperator lastOperator, boolean isLast) {
        DBSPVariablePath row = lastOperator.getOutputZSetElementType().ref().var();
        DBSPExpression[] nulls = new DBSPExpression[this.aggregateCalls.size()];
        for (int i = 0; i < nulls.length; i++) {
            DBSPType resultType = this.windowResultType.getFieldType(this.windowFieldIndex + i);
            // Calcite makes the result nullable when the amount is nullable
            Utilities.enforce(resultType.mayBeNull);
            nulls[i] = resultType.none();
        }
        DBSPClosureExpression append = DBSPTupleExpression.flatten(
                row.deref(), new DBSPTupleExpression(nulls)).closure(row);
        return new DBSPMapOperator(this.node.maybeFinal(isLast), append, lastOperator.outputPort());
    }

    @Override
    public DBSPSimpleOperator implement(
            DBSPSimpleOperator unusedInput, DBSPSimpleOperator lastOperator,
            @Nullable List<Integer> previousPartitionKeys, boolean isLast) {
        // All the aggregate calls have the same arguments by construction
        AggregateCall lastCall = Utilities.last(this.aggregateCalls);
        SqlKind kind = lastCall.getAggregation().getKind();
        Integer amount = this.getLeadLagAmount(lastCall);
        if (amount == null)
            return this.appendNulls(lastOperator, isLast);
        int offset = kind == SqlKind.LEAD ? -amount : amount;

        OutputPort inputIndexed = this.indexInput(lastOperator, previousPartitionKeys);

        // This operator is always incremental, so create the non-incremental version
        // of it by adding a Differentiator and an Integrator around it.
        DBSPDifferentiateOperator diff = new DBSPDifferentiateOperator(this.node, inputIndexed);
        this.compiler.addOperator(diff);

        DBSPType inputRowType = lastOperator.getOutputZSetElementType();
        DBSPVariablePath inputVar = inputRowType.ref().var();
        DBSPExpression row = DBSPTupleExpression.flatten(
                inputVar.deref().applyClone());
        DBSPComparatorExpression comparator = CalciteToDBSPCompiler.generateComparator(
                this.node, this.group.orderKeys.getFieldCollations(), row.getType(), false);

        // Lag has this signature
        //     pub fn lag_custom_order<VL, OV, PF, CF, OF>(
        //        &self,
        //        offset: isize,
        //        project: PF,
        //        output: OF,
        //    ) -> Stream<RootCircuit, OrdIndexedZSet<K, OV>>
        //    where
        //        VL: DBData,
        //        OV: DBData,
        //        CF: CmpFunc<V>,
        //        PF: Fn(Option<&V>) -> VL + 'static,
        //        OF: Fn(&V, &VL) -> OV + 'static,
        // Notice that the project function takes an Option<&V>.
        List<Integer> lagColumns = Linq.map(this.aggregateCalls, call -> call.getArgList().get(0));
        DBSPVariablePath var = new DBSPVariablePath(inputRowType.ref().withMayBeNull(true));
        List<DBSPExpression> lagColumnExpressions = new ArrayList<>();
        for (int i = 0; i < lagColumns.size(); i++) {
            int field = lagColumns.get(i);
            RexLiteral constant = this.constantArgument(field);
            DBSPExpression value;
            if (constant != null) {
                value = this.eComp.compile(constant);
            } else {
                value = var.unwrap(this.node, "LAG value should never be NULL")
                        .deref()
                        .field(field)
                        .applyCloneIfNeeded();
            }
            // cast the results to whatever Calcite says they will be.
            DBSPExpression expression = value.cast(
                    this.node, this.windowResultType.getFieldType(this.windowFieldIndex + i),
                    DBSPCastExpression.CastType.SqlUnsafe);
            lagColumnExpressions.add(expression);
        }
        DBSPTupleExpression lagTuple = new DBSPTupleExpression(
                lagColumnExpressions, false);
        DBSPExpression[] defaultValues = new DBSPExpression[lagTuple.size()];
        // Default value is NULL, or may be specified explicitly
        int i = 0;
        for (AggregateCall call : this.aggregateCalls) {
            List<Integer> args = call.getArgList();
            Utilities.enforce(lagTuple.fields != null);
            DBSPType resultType = lagTuple.fields[i].getType();
            if (args.size() > 2) {
                RexLiteral defaultValue = this.constantArgument(args.get(2));
                if (defaultValue == null) {
                    String agg = Utilities.singleQuote(call.getAggregation().getKind().toString());
                    throw new UnimplementedException(
                            agg + " with a default value that is not a constant", 7392, this.node);
                }
                defaultValues[i] = eComp.compile(defaultValue)
                        .cast(this.node, resultType, DBSPCastExpression.CastType.SqlUnsafe);
            } else {
                defaultValues[i] = resultType.none();
            }
            i++;
        }
        // All fields of none are NULL
        DBSPExpression none = new DBSPTupleExpression(defaultValues);
        DBSPExpression conditional = new DBSPIfExpression(this.node,
                var.is_null(), none, lagTuple);

        DBSPExpression projection = conditional.closure(var);

        DBSPVariablePath origRow = new DBSPVariablePath(inputRowType.ref());
        DBSPVariablePath delayedRow = new DBSPVariablePath(lagTuple.getType().ref());
        DBSPExpression functionBody = DBSPTupleExpression.flatten(origRow.deref(), delayedRow.deref());
        DBSPExpression function = functionBody.closure(origRow, delayedRow);

        DBSPLagOperator lag = new DBSPLagOperator(
                this.node, offset, projection, function, comparator,
                TypeCompiler.makeIndexedZSet(
                        diff.getOutputIndexedZSetType().keyType, functionBody.getType()), diff.outputPort());
        this.compiler.addOperator(lag);

        DBSPIntegrateOperator integral = new DBSPIntegrateOperator(node, lag.outputPort());
        this.compiler.addOperator(integral);
        return new DBSPDeindexOperator(this.node.maybeFinal(isLast), this.node, integral.outputPort());
    }

    @Override
    public boolean isCompatible(AggregateCall call) {
        Utilities.enforce(!this.aggregateCalls.isEmpty());
        AggregateCall lastCall = Utilities.last(this.aggregateCalls);
        SqlKind kind = call.getAggregation().getKind();
        if (lastCall.getAggregation().getKind() != kind)
            return false;
        // A call is compatible if the second argument (lag amount) has the same value
        return Objects.equals(this.getLeadLagAmount(call), this.getLeadLagAmount(lastCall));
        // Arguments #0 and #2 may be different
    }
}
