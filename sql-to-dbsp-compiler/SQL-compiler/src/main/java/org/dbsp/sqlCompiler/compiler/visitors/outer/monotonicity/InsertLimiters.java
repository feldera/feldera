package org.dbsp.sqlCompiler.compiler.visitors.outer.monotonicity;

import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.operator.*;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.IColumnMetadata;
import org.dbsp.sqlCompiler.compiler.IHasColumnsMetadata;
import org.dbsp.sqlCompiler.compiler.errors.CompilationError;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.errors.UnimplementedException;
import org.dbsp.sqlCompiler.compiler.frontend.ExpressionCompiler;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.statements.CreateViewStatement;
import org.dbsp.sqlCompiler.compiler.errors.SourcePositionRange;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.PositionOnlyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteRelNode;
import org.dbsp.sqlCompiler.compiler.visitors.inner.Projection;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.IMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.ClosureMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineExpression;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.WaterlineTransferFunctions;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.HasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.NoWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.TupleMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.monotone.ScalarMaybeHasWaterline;
import org.dbsp.sqlCompiler.compiler.visitors.outer.CircuitCloneVisitor;
import org.dbsp.sqlCompiler.compiler.visitors.outer.ExpandIndexedInputs;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.AggregateDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.CommonJoinDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.DistinctDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.JoinDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.JoinFilterMapExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.JoinIndexDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.LeftJoinDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.LeftJoinFilterMapExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.OperatorDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.ReplacementDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.StarJoinDeltaExpansion;
import org.dbsp.sqlCompiler.compiler.visitors.outer.expansion.StarJoinFilterMapDeltaExpansion;
import org.dbsp.sqlCompiler.circuit.annotation.AlwaysHasWaterline;
import org.dbsp.sqlCompiler.circuit.annotation.NullsFirstPreventsGC;
import org.dbsp.sqlCompiler.circuit.annotation.Waterline;
import org.dbsp.sqlCompiler.ir.aggregate.DBSPMinMax;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPUnaryExpression;
import org.dbsp.sqlCompiler.ir.DBSPParameter;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPFieldComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPIfExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPCastExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPBinaryExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTimeAddSub;
import org.dbsp.sqlCompiler.ir.expression.DBSPIsNullExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPOpcode;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPBoolLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStrLiteral;
import org.dbsp.sqlCompiler.ir.expression.literal.DBSPStringLiteral;
import org.dbsp.sqlCompiler.ir.expression.DBSPZSetExpression;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeRawTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.IsBoundedType;
import org.dbsp.sqlCompiler.ir.type.IsTimeRelatedType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeAny;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBaseType;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeString;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeTypedBox;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeWeight;
import org.dbsp.util.Linq;
import org.dbsp.util.Logger;
import org.dbsp.util.Utilities;
import org.jetbrains.annotations.Contract;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;

/** As a result of the waterline analysis, this pass inserts new operators:
 * - apply operators that compute the bounds that drive the controlled filters
 * - {@link DBSPControlledKeyFilterOperator} operators to throw away tuples that are not "useful"
 * - {@link DBSPWaterlineOperator} operators near sources with lateness information
 * - {@link DBSPIntegrateTraceRetainKeysOperator} to prune data from integral operators
 * - {@link DBSPPartitionedRollingAggregateWithWaterlineOperator} operators
 * - {@link DBSPLagWithWaterlineOperator} operators
 * - {@link DBSPIntegrateTraceRetainValuesOperator} to prune data from integral operators
 * This also inserts WINDOWS before views that have "emit_final" annotations.
 * It also converts {@link DBSPSourceMultisetOperator} into {@link DBSPInputMapWithWaterlineOperator}
 * when appropriate.
 *
 * <P>This visitor is tricky because it operates on a circuit, but takes the information
 * required to rewrite the graph from a different circuit, the expandedCircuit and
 * the expandedInto map.  Moreover, the current circuit is being rewritten by the
 * visitor while it is being processed.
 *
 * <p>A waterline of a stream is a lower bound of the values that the stream can still receive.
 * Waterlines satisfy these invariants:
 * <ul>
 *     <li>Each value that is not NULL and arrives later is at least the waterline.  No rule
 *     assumes a position of NULL in the order.</li>
 *     <li>A waterline never decreases; no field of a tuple waterline decreases.</li>
 *     <li>A waterline is never NULL; its type is the non-nullable type of the values.</li>
 * </ul>
 *
 * <p>Each apply operator that computes a waterline computes w -> f(w).  The domain of f is the
 * set of arguments for which f does not fail.  Outside the domain the analysis uses the
 * saturating form of f, which does not fail:
 * <table>
 *     <caption>The waterline of f(x) from the waterline w of x</caption>
 *     <tr><th>Input</th><th>f(w)</th><th>Saturating f(w)</th></tr>
 *     <tr><td>w in the domain</td><td>f(w)</td><td>f(w)</td></tr>
 *     <tr><td>w below the domain</td><td>fails</td><td>MIN</td></tr>
 *     <tr><td>w above the domain</td><td>fails</td><td>MAX</td></tr>
 *     <tr><td>NULL</td><td colspan="2">does not occur</td></tr>
 * </table>
 * MIN bounds every value.  MAX is also a bound: each later x is at least w, so x is also above
 * the domain, and the data plane fails before f(x) reaches the stream.  Before its sources
 * receive data a waterline is MIN, the minimum of its type, and f(MIN) is a bound, since every
 * x is at least MIN.
 **/
public class InsertLimiters extends CircuitCloneVisitor {
    /** For each operator in the expansion of the operators of this circuit
     * the list of its output columns that have a waterline */
    public final WaterlineAnalysis.WaterlineInformation expansionWaterlineInformation;
    /** Circuit that contains the expansion of the circuit we are modifying */
    public final DBSPCircuit expandedCircuit;
    /** Maps each original operator to the set of operators it was expanded to */
    public final Map<DBSPSimpleOperator, OperatorDeltaExpansion> expandedInto;
    /** Maps each operator to the one that computes its lower bound.
     * The keys in this map can be both operators from the previous version of this
     * circuit and from the expanded circuit. */
    public final Map<OutputPort, OutputPort> bound;
    // Debugging aid, normally 'true'
    static final boolean INSERT_RETAIN_VALUES = true;
    // Debugging aid, normally 'true'
    static final boolean INSERT_RETAIN_KEYS = true;
    final List<OutputPort> errorStreams;
    /** These operators use the error view as a source */
    final Set<DBSPOperator> reachableFromError;

    public InsertLimiters(DBSPCompiler compiler,
                          DBSPCircuit expandedCircuit,
                          WaterlineAnalysis.WaterlineInformation expansionWaterlineInformation,
                          Map<DBSPSimpleOperator, OperatorDeltaExpansion> expandedInto,
                          Set<DBSPOperator> reachableFromError) {
        super(compiler, false);
        this.expandedCircuit = expandedCircuit;
        this.expansionWaterlineInformation = expansionWaterlineInformation;
        this.expandedInto = expandedInto;
        this.bound = new HashMap<>();
        this.errorStreams = new ArrayList<>();
        this.reachableFromError = reachableFromError;
    }

    /** The bound of {@code input}. */
    OutputPort boundOf(DBSPOperator operator, OutputPort input) {
        OutputPort bound = this.bound.get(input);
        Utilities.enforce(bound != null,
                () -> operator + " has an output with a waterline but its input " + input + " has no bound");
        return bound;
    }

    void markBound(OutputPort operator, OutputPort bound) {
        Utilities.enforce(this.circuit != null);
        Utilities.enforce(this.circuit.contains(operator.node()) ||
                this.expandedCircuit.contains(operator.node()));
        Logger.INSTANCE.belowLevel(this, 1)
                .append("Bound for ")
                .appendSupplier(operator::toString)
                .append(" computed by ")
                .appendSupplier(bound::toString)
                .newline();
        Utilities.putNew(this.bound, operator, bound);
    }

    /** Inserts in the circuit an apply operator that computes {@code function} of the
     * waterline produced by {@code source}; the class documentation has the invariants. */
    OutputPort createApply(OutputPort source, DBSPClosureExpression function) {
        DBSPVariablePath var = source.outputType().ref().var();
        DBSPExpression call = function.call(var).reduce(this.compiler);
        DBSPApplyOperator result = new DBSPApplyOperator(source.node().getRelNode(), call.closure(var),
                source.simpleNode().outputPort(), null);
        this.addOperator(result);
        result.addAnnotation(Waterline.INSTANCE, DBSPApplyOperator.class);
        return result.outputPort();
    }

    /** Inserts in the circuit an apply2 operator that computes {@code function} of the
     * waterlines produced by {@code left} and {@code right}. */
    OutputPort createApply2(OutputPort left, OutputPort right, DBSPClosureExpression function) {
        DBSPVariablePath leftVar = left.outputType().ref().var();
        DBSPVariablePath rightVar = right.outputType().ref().var();
        DBSPExpression call = function.call(leftVar, rightVar).reduce(this.compiler);
        DBSPApply2Operator result = new DBSPApply2Operator(
                left.node().getRelNode(), call.closure(leftVar, rightVar), left, right);
        result.addAnnotation(Waterline.INSTANCE, DBSPApply2Operator.class);
        this.addOperator(result);
        return result.outputPort();
    }

    /** An applyN operator that computes {@code function} of the waterlines produced by
     * {@code inputs}.  The caller inserts the operator in the circuit. */
    public static OutputPort createApplyN(DBSPCompiler compiler, List<OutputPort> inputs, DBSPClosureExpression function) {
        Utilities.enforce(!inputs.isEmpty());
        OutputPort first = inputs.get(0);
        CalciteRelNode relNode = first.node().getRelNode();

        List<DBSPVariablePath> vars = Linq.map(inputs, i -> i.outputType().ref().var());
        List<DBSPExpression> arguments = Linq.map(vars, v -> v);
        DBSPExpression call = function.call(arguments).reduce(compiler);
        DBSPVariablePath[] params = vars.toArray(new DBSPVariablePath[0]);
        DBSPApplyNOperator result = new DBSPApplyNOperator(relNode, call.closure(params), inputs);
        result.addAnnotation(Waterline.INSTANCE, DBSPApplyNOperator.class);
        return result.outputPort();
    }

    /**
     * Add an operator which computes the waterline for the output of an operator.
     *
     * @param represented           Operator that was expanded, in case we want to assign the bounds to it.
     * @param operatorFromExpansion Operator produced as the expansion of represented.
     * @param input                 Input of the operatorFromExpansion which is used.
     * */
    @SuppressWarnings("SameParameterValue")
    @Nullable
    OutputPort addBounds(@Nullable DBSPSimpleOperator represented,
                         @Nullable DBSPOperator operatorFromExpansion, int input) {
        Utilities.enforce(this.circuit != null);
        if (operatorFromExpansion == null)
            return null;
        Utilities.enforce(!this.circuit.contains(operatorFromExpansion));
        WaterlineExpression monotone = this.expansionWaterlineInformation.get(
                operatorFromExpansion.to(DBSPSimpleOperator.class));
        if (monotone == null)
            return null;
        OutputPort source = operatorFromExpansion.inputs.get(input);  // Even for binary operators
        OutputPort boundSource = this.boundOf(operatorFromExpansion, source);
        DBSPClosureExpression function = monotone.getReducedExpression().to(DBSPClosureExpression.class);

        OutputPort bound = this.createApply(boundSource, function);
        this.markBound(operatorFromExpansion.to(DBSPSimpleOperator.class).outputPort(), bound);
        if (represented != null) {
            Utilities.enforce(this.circuit.contains(represented));
            this.markBound(represented.outputPort(), bound);
        }
        return bound;
    }

    void noWaterline(DBSPSimpleOperator operator) {
        Logger.INSTANCE.belowLevel(this, 1)
                .append("No waterline: ")
                .appendSupplier(operator::toString)
                .newline();
    }

    @Nullable
    ReplacementDeltaExpansion getReplacement(DBSPSimpleOperator operator) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(operator);
        if (expanded == null)
            return null;
        return expanded.to(ReplacementDeltaExpansion.class);
    }

    /** Add bounds for an operator that expands to itself */
    void addBoundsForNonExpandedOperator(DBSPSimpleOperator represented) {
        ReplacementDeltaExpansion expanded = this.getReplacement(represented);
        if (expanded == null)
            this.noWaterline(represented);
        else
            this.addBounds(represented, expanded.replacement, 0);
    }


    @Override
    public void postorder(DBSPStreamAntiJoinOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPAntiJoinOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        OutputPort bound = null;
        if (expanded != null)
            bound = this.antiJoinBound(expanded.replacement.to(DBSPAntiJoinOperator.class));
        if (bound != null)
            this.markBound(operator.outputPort(), bound);
        else
            this.noWaterline(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPHopOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPDeindexOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPMapOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPNoopOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPNegateOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPFlatMapOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    /** The bounds of a window as waterlines, computed by a closure with parameter {@code parameter}
     * applied to the stream {@code input}. */
    record WindowEdges(OutputPort input, DBSPParameter[] parameter, DBSPExpression lower, DBSPExpression upper) {}

    @Nullable
    static DBSPExpression unbox(DBSPExpression expression) {
        DBSPUnaryExpression unary = expression.as(DBSPUnaryExpression.class);
        if (unary == null || unary.opcode != DBSPOpcode.TYPEDBOX)
            return null;
        return unary.source;
    }

    /** The waterline that a window bound gives: a waterline is never NULL, and a NULL
     * bound says nothing about the keys, like the minimum value. */
    static DBSPExpression boundWaterline(DBSPExpression bound) {
        DBSPType type = bound.getType();
        if (!type.mayBeNull)
            return bound;
        DBSPExpression minimum = type.withMayBeNull(false).to(IsBoundedType.class).getMinValue();
        return new DBSPBinaryExpression(bound.getNode(), type, DBSPOpcode.COALESCE, bound, minimum.some())
                .neverFailsUnwrap(bound.getNode());
    }

    /** The bounds of a window, which an Apply operator computes and boxes into TypedBox values. */
    WindowEdges windowEdges(DBSPWindowOperator operator) {
        DBSPApplyOperator apply = operator.right().node().as(DBSPApplyOperator.class);
        Utilities.enforce(apply != null,
                () -> "Bounds of " + operator + " are not computed by an Apply operator");
        DBSPClosureExpression function = apply.getClosureFunction();
        DBSPRawTupleExpression body = function.body.as(DBSPRawTupleExpression.class);
        Utilities.enforce(body != null && body.fields != null && body.fields.length == 2,
                () -> "Bounds of " + operator + " are not a pair: " + function);
        DBSPExpression lower = unbox(body.fields[0]);
        DBSPExpression upper = unbox(body.fields[1]);
        Utilities.enforce(lower != null && upper != null,
                () -> "Bounds of " + operator + " are not boxed: " + function);
        return new WindowEdges(this.mapped(apply.input()), function.parameters,
                boundWaterline(lower), boundWaterline(upper));
    }

    /** Adds the operators that compute the bound of a window's output.
     * Returns the stream of bounds, or null if the window has no bound. */
    @Nullable
    OutputPort windowBound(DBSPWindowOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded == null)
            return null;
        DBSPSimpleOperator replacement = expanded.replacement.to(DBSPSimpleOperator.class);
        WaterlineExpression monotone = this.expansionWaterlineInformation.get(replacement);
        if (monotone == null)
            return null;
        WindowEdges edges = this.windowEdges(operator);
        IMaybeHasWaterline output = WaterlineAnalysis.getBodyType(monotone);
        // A bound holds only the columns that have a waterline: the key, and the value when it is
        // an empty tuple, which counts as having one.
        boolean valueInBound = output.to(TupleMaybeHasWaterline.class).getFieldType(1).mayHaveWaterline();

        // WL(x) is the waterline of x; window.lower and window.upper are the current window bounds.
        OutputPort bound;
        if (operator.lowerUnbounded) {
            // WL(output[key]) = min(WL(input[key]), window.upper).
            // Rows enter the window as new input rows, with key >= WL(input[key]),
            // or through the upper bound, with key >= window.upper.  No row leaves the
            // window, since window.upper never decreases: it is a monotone function of
            // a nondecreasing input, such as NOW() + 1 HOUR.
            OutputPort inputBound = this.boundOf(replacement, replacement.inputs.get(0));
            DBSPApplyOperator upper = new DBSPApplyOperator(
                    operator.getRelNode(), edges.upper().deepCopy().closure(edges.parameter()), edges.input(), null);
            this.addOperator(upper);
            // The key is the first field of the input's bound
            DBSPVariablePath inputVar = inputBound.outputType().ref().var();
            DBSPVariablePath upperVar = edges.upper().getType().ref().var();
            DBSPExpression keyBound = min(
                    inputVar.deref().field(0).applyCloneIfNeeded(),
                    upperVar.deref().applyCloneIfNeeded());
            DBSPExpression boundValue = valueInBound ?
                    new DBSPRawTupleExpression(keyBound, new DBSPTupleExpression()) :
                    new DBSPRawTupleExpression(keyBound);
            bound = this.createApply2(inputBound, upper.outputPort(), boundValue.closure(inputVar, upperVar));
        } else {
            // WL(output[key]) = window.lower.
            // Every later change, including new input rows, has key >= window.lower, since
            // window.lower never decreases.  WL(input[key]) is ignored if it exists: rows that leave
            // the window can have key < WL(input[key]).
            DBSPExpression keyBound = edges.lower().deepCopy();
            DBSPExpression boundValue = valueInBound ?
                    new DBSPRawTupleExpression(keyBound, new DBSPTupleExpression()) :
                    new DBSPRawTupleExpression(keyBound);
            DBSPApplyOperator apply = new DBSPApplyOperator(
                    operator.getRelNode(), boundValue.closure(edges.parameter()), edges.input(), null);
            this.addOperator(apply);
            bound = apply.outputPort();
        }
        this.markBound(replacement.outputPort(), bound);
        this.markBound(operator.outputPort(), bound);
        return bound;
    }

    @Override
    public void postorder(DBSPWindowOperator operator) {
        if (this.windowBound(operator) == null)
            this.noWaterline(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPFilterOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null) {
            OutputPort bound = this.processFilter(expanded.replacement.to(DBSPFilterOperator.class));
            if (bound != null) {
                this.markBound(operator.outputPort(), bound);
            }
        } else {
            this.noWaterline(operator);
        }
        super.postorder(operator);
    }

    @Nullable
    OutputPort processFilter(@Nullable DBSPFilterOperator expansion) {
        if (expansion == null)
            return null;
        return this.addBounds(null, expansion, 0);
    }

    @Override
    public void postorder(DBSPMapIndexOperator operator) {
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPChainAggregateOperator aggregator) {
        OutputPort source = this.mapped(aggregator.input());
        OperatorDeltaExpansion expanded = this.expandedInto.get(aggregator);
        if (expanded == null) {
            this.noWaterline(aggregator);
            super.postorder(aggregator);
            return;
        }

        ReplacementDeltaExpansion ae = expanded.to(ReplacementDeltaExpansion.class);
        if (aggregator.annotations.first(AlwaysHasWaterline.class) != null) {
            // This operator computes its own waterline.
            // This treatment is similar to the ImplementNow.scalarNow function.

            DBSPSimpleOperator filteredAggregator = aggregator
                    .withInputs(Linq.list(source), false)
                    .to(DBSPSimpleOperator.class);
            this.map(aggregator.outputPort(), filteredAggregator.outputPort());
            DBSPDeindexOperator deindex = new DBSPDeindexOperator(aggregator.getRelNode(), aggregator.getFunctionNode(),
                    filteredAggregator.outputPort());
            this.addOperator(deindex);
            DBSPTypeTuple tuple = deindex.getOutputZSetElementType().to(DBSPTypeTuple.class);
            DBSPVariablePath t = tuple.ref().var();

            final DBSPTupleExpression minValue = new DBSPTupleExpression(Linq.map(tuple.tupFields,
                    type -> type.withMayBeNull(false).to(IsBoundedType.class).getMinValue(), DBSPExpression.class));
            DBSPExpression[] fields = new DBSPExpression[tuple.size()];
            for (int i = 0; i < tuple.size(); i++)
                fields[i] = waterlineValue(aggregator.getNode(), t.deref().field(i).applyCloneIfNeeded());
            DBSPExpression timestampTuple = new DBSPTupleExpression(fields);
            DBSPClosureExpression max = InsertLimiters.timestampMax(aggregator.getNode(), minValue.getTypeAsTupleBase());
            DBSPWaterlineOperator waterline = new DBSPWaterlineOperator(
                    aggregator.getRelNode(), minValue.closure(),
                    timestampTuple.closure(t, DBSPTypeRawTuple.EMPTY.ref().var()),
                    max, deindex.outputPort());
            this.addOperator(waterline);

            // An apply operator that gives the waterline the shape of the indexed output
            DBSPVariablePath var = minValue.getType().ref().var();
            DBSPSimpleOperator extend = new DBSPApplyOperator(aggregator.getRelNode(),
                    new DBSPRawTupleExpression(
                            new DBSPTupleExpression(),
                            var.deref().applyClone()).closure(var),
                    waterline.outputPort(), null);
            extend.addAnnotation(Waterline.INSTANCE, DBSPSimpleOperator.class);
            this.addOperator(extend);

            this.markBound(aggregator.outputPort(), extend.outputPort());
            this.markBound(ae.replacement.outputPort(), extend.outputPort());
            return;
        }

        OutputPort limiter = this.bound.get(aggregator.input());
        if (limiter == null) {
            super.postorder(aggregator);
            this.noWaterline(aggregator);
            return;
        }

        DBSPSimpleOperator filteredAggregator = aggregator
                .withInputs(Linq.list(source), false)
                .to(DBSPSimpleOperator.class);
        OutputPort limiter2 = this.addBounds(aggregator, ae.replacement, 0);
        if (limiter2 == null) {
            this.map(aggregator, filteredAggregator);
            return;
        }

        WaterlineExpression monotoneValue2 = this.expansionWaterlineInformation.get(ae.replacement);
        if (monotoneValue2 == null) {
            this.map(aggregator, filteredAggregator);
            return;
        }
        IMaybeHasWaterline projection2 = WaterlineAnalysis.getBodyType(Objects.requireNonNull(monotoneValue2));
        this.addOperator(filteredAggregator);
        this.createRetainKeys(aggregator.getRelNode(), filteredAggregator.outputPort(), projection2, limiter2);
        this.map(aggregator.outputPort(), filteredAggregator.outputPort(), false);
    }

    void createRetainKeys(CalciteRelNode node, OutputPort data,
                          IMaybeHasWaterline dataProjection, OutputPort control) {
        if (!INSERT_RETAIN_KEYS)
            return;
        DBSPSimpleOperator itrk = DBSPIntegrateTraceRetainKeysOperator.create(
                node, data, dataProjection, this.createDelay(control));
        if (itrk != null) {
            this.addOperator(itrk);
        }
    }

    @Override
    public void postorder(DBSPAggregateLinearPostprocessOperator aggregator) {
        OutputPort source = this.mapped(aggregator.input());
        OperatorDeltaExpansion expanded = this.expandedInto.get(aggregator);
        if (expanded == null) {
            this.noWaterline(aggregator);
            super.postorder(aggregator);
            return;
        }

        ReplacementDeltaExpansion ae = expanded.to(ReplacementDeltaExpansion.class);
        OutputPort limiter = this.bound.get(aggregator.input());
        if (limiter == null) {
            super.postorder(aggregator);
            this.noWaterline(aggregator);
            return;
        }

        DBSPSimpleOperator filteredAggregator = aggregator
                .withInputs(Linq.list(source), false)
                .to(DBSPSimpleOperator.class);
        OutputPort limiter2 = this.addBounds(aggregator, ae.replacement, 0);
        if (limiter2 == null) {
            this.map(aggregator, filteredAggregator);
            return;
        }

        this.addOperator(filteredAggregator);
        WaterlineExpression monotoneValue2 = this.expansionWaterlineInformation.get(ae.replacement);
        IMaybeHasWaterline projection2 = WaterlineAnalysis.getBodyType(Objects.requireNonNull(monotoneValue2));
        this.createRetainKeys(aggregator.getRelNode(), filteredAggregator.outputPort(), projection2, limiter2);
        this.map(aggregator, filteredAggregator, false);
    }

    /** A delay of {@code source}, whose first output is the minimum of its type.  The type of a
     * delay must implement Checkpoint, which the Tup types do, so a value of another type, such
     * as a raw tuple or a u128, goes through the delay in a Tup1. */
    OutputPort createDelay(OutputPort source) {
        CalciteRelNode node = source.node().getRelNode();
        DBSPType type = source.outputType();
        if (type.is(DBSPTypeTuple.class)) {
            DBSPDelayOperator result = new DBSPDelayOperator(node, type.minimumValue(), source);
            this.addOperator(result);
            return result.outputPort();
        }
        DBSPVariablePath var = type.ref().var();
        DBSPApplyOperator wrap = new DBSPApplyOperator(node,
                new DBSPTupleExpression(var.deref().applyCloneIfNeeded()).closure(var), source, null);
        this.addOperator(wrap);
        DBSPExpression initial = new DBSPTupleExpression(type.minimumValue());
        DBSPDelayOperator delay = new DBSPDelayOperator(node, initial, wrap.outputPort());
        this.addOperator(delay);
        DBSPVariablePath wrapped = wrap.outputType().ref().var();
        DBSPApplyOperator unwrap = new DBSPApplyOperator(node,
                wrapped.deref().field(0).applyCloneIfNeeded().closure(wrapped), delay.outputPort(), null);
        this.addOperator(unwrap);
        return unwrap.outputPort();
    }

    @Override
    public void postorder(DBSPAggregateOperator aggregator) {
        final OutputPort source = this.mapped(aggregator.input());
        final OperatorDeltaExpansion expanded = this.expandedInto.get(aggregator);
        if (expanded == null) {
            this.noWaterline(aggregator);
            super.postorder(aggregator);
            return;
        }

        final AggregateDeltaExpansion ae = expanded.to(AggregateDeltaExpansion.class);
        final OutputPort limiter = this.bound.get(aggregator.input());
        if (limiter == null) {
            super.postorder(aggregator);
            this.noWaterline(aggregator);
            return;
        }

        if (INSERT_RETAIN_VALUES) {
            // Check if the value part has fields with waterlines; for some operators we can use this information to GC
            final WaterlineExpression inputMonotoneValue = this.expansionWaterlineInformation.get(ae.aggregator.inputs.get(0));
            if (inputMonotoneValue != null) {
                IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(Objects.requireNonNull(inputMonotoneValue));
                final var tuple = projection.to(TupleMaybeHasWaterline.class);
                final var value = tuple.getFieldType(1);
                final var key = tuple.getFieldType(0);
                if (value.mayHaveWaterline()) {
                    TupleMaybeHasWaterline keyPart = TupleMaybeHasWaterline.noWaterlineFields(
                            key.getType().to(DBSPTypeTupleBase.class));
                    // Projection which only keeps the part of the values that has a waterline
                    projection = new TupleMaybeHasWaterline(Linq.list(keyPart, value), tuple.raw, tuple.mayBeNull);
                    final int limit;
                    DBSPIntegrateTraceRetainNValuesOperator.WhichN which;
                    @Nullable DBSPClosureExpression alsoRetain = null;
                    if (aggregator.function != null &&
                            aggregator.getFunction().is(DBSPMinMax.class)) {
                        DBSPMinMax mm = aggregator.getFunction().to(DBSPMinMax.class);
                        which = switch (mm.aggregation) {
                            case Min -> {
                                // Also implements ArgMin
                                limit = 1;
                                yield DBSPIntegrateTraceRetainNValuesOperator.WhichN.BottomN;
                            }
                            case Max -> {
                                // Also implements ArgMax
                                limit = 1;
                                yield DBSPIntegrateTraceRetainNValuesOperator.WhichN.TopN;
                            }
                            case MinSome1 -> {
                                // The NULLs are a single value, which takes one of the slots
                                limit = 2;
                                yield DBSPIntegrateTraceRetainNValuesOperator.WhichN.BottomN;
                            }
                            case ArgMinSome -> {
                                // The value is Tup1<(compared, payload)>
                                DBSPVariablePath v = source.getOutputIndexedZSetType().elementType.ref().var();
                                // Rows with a NULL 'compared' sort first, so they are all retained,
                                // for all possible values of 'payload'.
                                // Once a non-NULL value is below the waterline the NULL rows can no longer
                                // be the result, but the predicate sees one row at a time and keeps them:
                                // a group that keeps receiving NULL values grows without bound.
                                alsoRetain = new DBSPIsNullExpression(aggregator.getNode(),
                                        v.deref().field(0).field(0)).closure(v);
                                // The one slot keeps the smallest non-NULL compared value
                                limit = 1;
                                yield DBSPIntegrateTraceRetainNValuesOperator.WhichN.BottomN;
                            }
                        };
                        var var = this.getLimiterDataOutputType(limiter).ref().var();
                        List<DBSPExpression> monotoneFields = new ArrayList<>();
                        int outerIndex = key.mayHaveWaterline() ? 1 : 0;
                        Utilities.enforce(value.to(TupleMaybeHasWaterline.class).size() == 1,
                                () -> "Aggregate input value is not a single field: " + value);
                        monotoneFields.add(var.deref().field(outerIndex).field(0).applyCloneIfNeeded());
                        DBSPExpression func = new DBSPTupleExpression(monotoneFields, false);
                        OutputPort extractRight = this.createApply(limiter, func.closure(var));

                        DBSPSimpleOperator retainRight = DBSPIntegrateTraceRetainNValuesOperator.create(
                                this.compiler, aggregator.getRelNode(), source, projection,
                                this.createDelay(extractRight), limit, which, alsoRetain);
                        this.addOperator(retainRight);
                    }
                }
            }
        }

        DBSPSimpleOperator filteredAggregator = aggregator
                .withInputs(Linq.list(source), false)
                .to(DBSPSimpleOperator.class);
        // We use the input 0; input 1 comes from the integrator
        OutputPort limiter2 = this.addBounds(null, ae.aggregator, 0);
        if (limiter2 == null) {
            this.map(aggregator, filteredAggregator);
            return;
        }

        this.addOperator(filteredAggregator);
        WaterlineExpression monotoneValue2 = this.expansionWaterlineInformation.get(ae.aggregator);
        IMaybeHasWaterline projection2 = WaterlineAnalysis.getBodyType(Objects.requireNonNull(monotoneValue2));
        this.createRetainKeys(aggregator.getRelNode(), source, projection2, limiter2);
        this.createRetainKeys(aggregator.getRelNode(), filteredAggregator.outputPort(), projection2, limiter2);

        this.addBounds(aggregator, ae.upsert, 0);
        this.map(aggregator, filteredAggregator, false);
    }

    /** Replace a LAG operator with a {@link DBSPLagWithWaterlineOperator} when the waterline of
     * its input bounds its state. */
    @Override
    public void postorder(DBSPLagOperator lag) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(lag);
        OutputPort limiter = this.bound.get(lag.input());
        if (expanded == null || limiter == null) {
            this.noWaterline(lag);
            super.postorder(lag);
            return;
        }

        ReplacementDeltaExpansion ae = expanded.to(ReplacementDeltaExpansion.class);
        WaterlineExpression inputValue = this.expansionWaterlineInformation.get(ae.replacement.inputs.get(0));
        if (inputValue == null) {
            this.noWaterline(lag);
            super.postorder(lag);
            return;
        }

        // The bound of the output, for the operators that read it
        if (this.addBounds(lag, ae.replacement, 0) == null)
            this.noWaterline(lag);

        TupleMaybeHasWaterline projection =
                WaterlineAnalysis.getBodyType(inputValue).to(TupleMaybeHasWaterline.class);
        DBSPLagWithWaterlineOperator replacement = this.lagWithWaterline(lag, projection, limiter);
        if (replacement == null) {
            super.postorder(lag);
            return;
        }
        this.map(lag, replacement);
    }

    /** Given a LAG operator, the fields of its input that have a waterline, and the bound of its input, return
     * the {@link DBSPLagWithWaterlineOperator} that replaces it, or null when the rows that can
     * still change do not come last in each partition of the sort order.  When only the NULL
     * order of the first column of the sort order prevents the replacement, annotate
     * {@code lag} with {@link NullsFirstPreventsGC}. */
    @Nullable
    DBSPLagWithWaterlineOperator lagWithWaterline(
            DBSPLagOperator lag, TupleMaybeHasWaterline projection, OutputPort limiter) {
        // The waterline of the first column C of the sort order bounds the rows that can change:
        // every later change has C at or above it.  These rows come last in each partition when
        // C is ascending and its NULL values, which are never late, sort last.
        DBSPFieldComparatorExpression first = lag.firstComparedField();
        if (first == null || !first.ascending)
            return null;
        final int column = first.fieldNo;
        IMaybeHasWaterline value = projection.getFieldType(1);
        if (!value.mayHaveWaterline() ||
                !value.to(TupleMaybeHasWaterline.class).getFieldType(column).mayHaveWaterline())
            return null;
        DBSPTypeTupleBase rowType = lag.input().getOutputIndexedZSetType()
                .elementType.to(DBSPTypeTupleBase.class);
        if (rowType.getFieldType(column).mayBeNull && first.nullsFirst) {
            lag.addAnnotation(NullsFirstPreventsGC.INSTANCE, DBSPLagOperator.class);
            return null;
        }

        OutputPort columnBound = this.createDelay(this.extractTimestamp(projection, column, limiter));
        // The operator reads its waterline in a TypedBox.  A delay cannot have a type
        // that includes a TypedBox, so the box is added after the delay.
        DBSPVariablePath bound = columnBound.outputType().ref().var();
        DBSPClosureExpression box = DBSPTypeTypedBox.wrapTypedBox(
                bound.deref().applyCloneIfNeeded(), false).closure(bound);
        DBSPApplyOperator boxApply = new DBSPApplyOperator(lag.getRelNode(), box, columnBound, null);
        this.addOperator(boxApply);

        DBSPVariablePath row = rowType.ref().var();
        DBSPVariablePath waterline = columnBound.outputType().ref().var();
        DBSPClosureExpression aboveWaterline = DBSPControlledKeyFilterOperator.generateTupleCompare(
                row.deref().field(column), waterline.deref(), DBSPOpcode.CONTROLLED_FILTER_GTE)
                .closure(row, waterline);
        return new DBSPLagWithWaterlineOperator(lag.getRelNode(), lag.offset, lag.projection,
                lag.getFunction(), lag.comparator, aboveWaterline,
                lag.getOutputIndexedZSetType(), this.mapped(lag.input()), boxApply.outputPort());
    }

    @Override
    public void postorder(DBSPPartitionedRollingAggregateOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded == null) {
            super.postorder(operator);
            this.noWaterline(operator);
            return;
        }

        OutputPort source = expanded.replacement.inputs.get(0);
        WaterlineExpression inputValue = this.expansionWaterlineInformation.get(source);
        if (inputValue == null) {
            super.postorder(operator);
            this.noWaterline(operator);
            return;
        }

        OutputPort boundSource = this.bound.get(source);
        if (boundSource == null) {
            super.postorder(operator);
            this.noWaterline(operator);
            return;
        }

        // Preserve the field that the data is indexed on from the source
        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(inputValue);
        TupleMaybeHasWaterline tuple = projection.to(TupleMaybeHasWaterline.class);
        IMaybeHasWaterline tuple0 = tuple.getFieldType(0);
        // Drop field 1 of the value projection.
        if (!tuple0.mayHaveWaterline()) {
            super.postorder(operator);
            this.noWaterline(operator);
            return;
        }

        // Compute the waterline for the new rolling aggregate operator
        DBSPTypeTupleBase varType = projection.getType().to(DBSPTypeTupleBase.class);
        DBSPTypeTupleBase finalVarType = varType;
        Utilities.enforce(varType.size() == 2, () -> "Expected a pair, got " + finalVarType);
        varType = new DBSPTypeRawTuple(varType.tupFields[0].ref(), varType.tupFields[1].ref());
        final DBSPVariablePath var = varType.var();
        DBSPExpression body = var.field(0).deref();
        DBSPClosureExpression closure = body.closure(var);
        WaterlineTransferFunctions analyzer = new WaterlineTransferFunctions(
                this.compiler(), operator, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
        WaterlineExpression monotone = analyzer.applyAnalysis(closure);
        Objects.requireNonNull(monotone);

        DBSPClosureExpression function = monotone.getReducedExpression().to(DBSPClosureExpression.class);
        OutputPort waterline = this.createApply(boundSource, function);
        Logger.INSTANCE.belowLevel(this, 2)
                .append("WATERLINE FUNCTION: ")
                .appendSupplier(function::toString)
                .newline();

        if (!operator.upper.isFollowing()) {
            // A new row at t changes only the outputs of the rows at t or later
            DBSPExpression body0;
            DBSPType keyType = operator.getOutputIndexedZSetType().keyType;
            if (keyType.is(DBSPTypeTupleBase.class) && keyType.to(DBSPTypeTupleBase.class).size() == 0) {
                // Special case when the key of the operator is an empty tuple.
                // The Tup0 tuple always has a waterline, so we have to include it in the output of the bound.
                body0 = new DBSPRawTupleExpression(
                        new DBSPTupleExpression(),
                        new DBSPTupleExpression(var.field(0).deref()));
            } else {
                body0 = new DBSPRawTupleExpression(new DBSPTupleExpression(var.field(0).deref()));
            }
            DBSPClosureExpression closure0 = body0.closure(var);
            analyzer = new WaterlineTransferFunctions(
                    this.compiler(), operator, WaterlineTransferFunctions.ArgumentKind.IndexedZSet, projection);
            WaterlineExpression monotone0 = analyzer.applyAnalysis(closure0);
            Objects.requireNonNull(monotone0);

            DBSPClosureExpression function0 = monotone0.getReducedExpression().to(DBSPClosureExpression.class);
            Logger.INSTANCE.belowLevel(this, 2)
                    .append("BOUND FUNCTION: ")
                    .appendSupplier(function0::toString)
                    .newline();

            OutputPort bound = this.createApply(boundSource, function0);
            this.markBound(expanded.replacement.outputPort(), bound);
        }

        // The rolling aggregate reads its waterline in a TypedBox.  A delay cannot have a type
        // that includes a TypedBox, so the box is added after the delay.
        DBSPVariablePath tmp = waterline.outputType().ref().var();
        DBSPClosureExpression box = DBSPTypeTypedBox.wrapTypedBox(
                tmp.deref().applyCloneIfNeeded(), true).closure(tmp);
        DBSPApplyOperator boxApply = new DBSPApplyOperator(
                operator.getRelNode(), box, this.createDelay(waterline), null);
        this.addOperator(boxApply);

        DBSPPartitionedRollingAggregateWithWaterlineOperator replacement =
                new DBSPPartitionedRollingAggregateWithWaterlineOperator(operator.getRelNode(),
                        operator.partitioningFunction, operator.function, operator.aggregateList,
                        operator.lower, operator.upper, operator.getOutputIndexedZSetType(),
                        this.mapped(operator.input()), boxApply.outputPort());
        this.map(operator, replacement);
    }

    @Override
    public void postorder(DBSPStreamJoinIndexOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null)
            this.processJoin(expanded.replacement.to(DBSPStreamJoinIndexOperator.class));
        else
            this.noWaterline(operator);
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPStreamJoinOperator operator) {
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null)
            this.processJoin(expanded.replacement.to(DBSPStreamJoinOperator.class));
        else
            this.noWaterline(operator);
        super.postorder(operator);
    }

    // Handle DBSPDistinctOperator and DBSPPositiveOperator
    boolean processDistinct(DBSPUnaryOperator operator) {
        OutputPort source = this.mapped(operator.input());
        OperatorDeltaExpansion expanded = this.expandedInto.get(operator);
        if (expanded == null) {
            return false;
        }
        DistinctDeltaExpansion expansion = expanded.to(DistinctDeltaExpansion.class);
        OutputPort sourceLimiter = this.bound.get(operator.input());
        if (sourceLimiter == null) {
            return false;
        }

        DBSPSimpleOperator result = operator.withInputs(Linq.list(source), false)
                .to(DBSPSimpleOperator.class);
        WaterlineExpression sourceMonotone = this.expansionWaterlineInformation.get(expansion.distinct.right());
        IMaybeHasWaterline projection = WaterlineAnalysis.getBodyType(Objects.requireNonNull(sourceMonotone));
        this.createRetainKeys(operator.getRelNode(), source, projection, sourceLimiter);
        // Same limiter as the source
        this.markBound(expansion.distinct.outputPort(), sourceLimiter);
        this.markBound(operator.outputPort(), sourceLimiter);
        this.map(operator, result, true);
        return true;
    }

    @Override
    public void postorder(DBSPDistinctOperator operator) {
        boolean monotone = this.processDistinct(operator);
        if (!monotone) {
            super.postorder(operator);
            this.noWaterline(operator);
        }
    }

    @Override
    public void postorder(DBSPPositiveOperator operator) {
        boolean monotone = this.processDistinct(operator);
        if (!monotone) {
            super.postorder(operator);
            this.noWaterline(operator);
        }
    }

    /** Add the bound min(WL(left[key]), WL(right[key])) to an antijoin.
     * @param antiJoin  Antijoin from the expanded circuit. */
    @Nullable
    OutputPort antiJoinBound(DBSPAntiJoinOperator antiJoin) {
        WaterlineExpression monotone = this.expansionWaterlineInformation.get(antiJoin);
        if (monotone == null)
            return null;
        IMaybeHasWaterline output = WaterlineAnalysis.getBodyType(monotone);
        List<OutputPort> keyBounds = new ArrayList<>();
        for (OutputPort input: antiJoin.inputs) {
            IMaybeHasWaterline inputProjection = WaterlineAnalysis.getBodyType(
                    Objects.requireNonNull(this.expansionWaterlineInformation.get(input)));
            keyBounds.add(this.project(this.boundOf(antiJoin, input), inputProjection, output));
        }
        OutputPort bound = createMinBound(this.compiler, keyBounds);
        this.addOperator(bound.node());
        this.markBound(antiJoin.outputPort(), bound);
        return bound;
    }

    /** Retain the right input of a left join.  The right trace is read with the keys of left
     * changes, and, to add or retract the (l, NULL) rows, with the keys of the antijoin changes;
     * so a right key may be GCed only when it is below WL(antijoin[key]).
     * @param antiJoinBound  Bound of the antijoin of the expansion. */
    void retainLeftJoinRight(DBSPJoinBaseOperator join, LeftJoinDeltaExpansion expansion,
                             OutputPort antiJoinBound) {
        DBSPAntiJoinOperator antiJoin = expansion.antiJoin;
        IMaybeHasWaterline antiJoinProjection = WaterlineAnalysis.getBodyType(
                Objects.requireNonNull(this.expansionWaterlineInformation.get(antiJoin)));
        IMaybeHasWaterline leftProjection = WaterlineAnalysis.getBodyType(
                Objects.requireNonNull(this.expansionWaterlineInformation.get(antiJoin.left())));
        IMaybeHasWaterline rightProjection = WaterlineAnalysis.getBodyType(
                Objects.requireNonNull(this.expansionWaterlineInformation.get(antiJoin.right())));
        TupleMaybeHasWaterline rightTarget = WaterlineAnalysis.commonKey(rightProjection, leftProjection);
        OutputPort bound = this.project(antiJoinBound, antiJoinProjection, rightTarget);
        this.createRetainKeys(join.getRelNode(), this.mapped(join.right()), rightTarget, bound);
    }

    @Nullable
    DBSPSimpleOperator gcJoin(DBSPJoinBaseOperator join, CommonJoinDeltaExpansion expansion) {
        OutputPort leftLimiter = this.bound.get(join.left());
        OutputPort rightLimiter = this.bound.get(join.right());
        if (leftLimiter == null && rightLimiter == null) {
            return null;
        }

        OutputPort left = this.mapped(join.left());
        OutputPort right = this.mapped(join.right());
        DBSPJoinBaseOperator result = join.withInputs(Linq.list(left, right), false)
                .to(DBSPJoinBaseOperator.class);
        // A left join retains its right input with the bound of its antijoin
        if (leftLimiter != null && !(expansion instanceof LeftJoinDeltaExpansion)) {
            WaterlineExpression leftMonotone = this.expansionWaterlineInformation.get(
                    expansion.getLeftIntegrator().input());
            // Yes, the limit of the left input is applied to the right one.
            IMaybeHasWaterline leftProjection = WaterlineAnalysis.getBodyType(Objects.requireNonNull(leftMonotone));
            // Check if the "key" field has a waterline
            if (leftProjection.to(TupleMaybeHasWaterline.class).getFieldType(0).mayHaveWaterline()) {
                this.createRetainKeys(join.getRelNode(), right, leftProjection, leftLimiter);
            }
        }

        if (rightLimiter != null) {
            WaterlineExpression rightMonotone = this.expansionWaterlineInformation.get(
                    expansion.getRightIntegrator().input());
            // Yes, the limit of the right input is applied to the left one.
            IMaybeHasWaterline rightProjection = WaterlineAnalysis.getBodyType(Objects.requireNonNull(rightMonotone));
            // Check if the "key" field has a waterline
            if (rightProjection.to(TupleMaybeHasWaterline.class).getFieldType(0).mayHaveWaterline()) {
                this.createRetainKeys(join.getRelNode(), left, rightProjection, rightLimiter);
            }
        }
        return result;
    }

    @Override
    public void postorder(DBSPLeftJoinOperator join) {
        this.limitLeftJoin(join);
    }

    @Override
    public void postorder(DBSPLeftJoinIndexOperator join) {
        this.limitLeftJoin(join);
    }

    @Override
    public void postorder(DBSPLeftJoinFilterMapOperator join) {
        this.limitLeftJoin(join);
    }

    /** Retain the inputs of a left join, plain, indexing its output, or fused with a filter,
     * and bound its output. */
    void limitLeftJoin(DBSPJoinBaseOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        if (expanded == null) {
            this.replace(join);
            this.noWaterline(join);
            return;
        }

        LeftJoinDeltaExpansion expansion = expanded.to(LeftJoinDeltaExpansion.class);
        DBSPSimpleOperator result = this.gcJoin(join, expansion);
        if (result == null) {
            this.replace(join);
            this.noWaterline(join);
            return;
        }

        this.processIntegral(expansion.leftIntegrator);
        this.processIntegral(expansion.rightIntegrator);
        this.processJoin(expansion.leftDelta);
        this.processJoin(expansion.rightDelta);
        this.processJoin(expansion.join);
        OutputPort antiJoinBound = this.antiJoinBound(expansion.antiJoin);
        if (antiJoinBound != null)
            this.retainLeftJoinRight(join, expansion, antiJoinBound);
        this.addBounds(null, expansion.map, 0);
        if (expansion instanceof LeftJoinFilterMapExpansion filterMap) {
            this.processFilter(filterMap.leftFilter);
            this.processFilter(filterMap.rightFilter);
            this.processFilter(filterMap.filter);
            this.processFilter(filterMap.mapFilter);
        }
        OutputPort limiter = this.processSumOrDiff(expansion.sum);
        if (limiter != null)
            this.markBound(join.outputPort(), limiter);
        this.map(join, result, true);
    }

    @Override
    public void postorder(DBSPJoinOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        if (expanded == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        JoinDeltaExpansion expansion = expanded.to(JoinDeltaExpansion.class);
        DBSPSimpleOperator result = this.gcJoin(join, expansion);
        if (result == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        this.processIntegral(expansion.leftIntegrator);
        this.processIntegral(expansion.rightIntegrator);
        this.processJoin(expansion.leftDelta);
        this.processJoin(expansion.rightDelta);
        this.processJoin(expansion.both);
        OutputPort limiter = this.processSumOrDiff(expansion.sum);
        if (limiter != null)
            this.markBound(join.outputPort(), limiter);
        this.map(join, result, true);
    }

    /** Retain the inputs of a star join.  The trace of an input is read with the keys of the
     * changes of the other inputs, so a key of input i may be GCed only when it is below
     * WL(input j[key]) for each other input j.  Input i gets no GC operator when another input
     * has no bound, or when the other inputs have no key field with a waterline in common.
     * @param integrators  The delayed integrals of the inputs, from the expansion of {@code join}. */
    void retainStarJoinInputs(DBSPStarJoinBaseOperator join, List<DBSPDelayedIntegralOperator> integrators) {
        int size = join.inputs.size();
        // The type, with waterline information, of each input that has a bound; null for an input without a bound
        List<IMaybeHasWaterline> projections = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            WaterlineExpression monotone = this.expansionWaterlineInformation.get(integrators.get(i).input());
            boolean bounded = monotone != null && this.bound.get(join.inputs.get(i)) != null;
            projections.add(bounded ? WaterlineAnalysis.getBodyType(monotone) : null);
        }
        for (int i = 0; i < size; i++) {
            List<Integer> others = new ArrayList<>();
            for (int j = 0; j < size; j++)
                if (j != i)
                    others.add(j);
            if (Linq.any(others, j -> projections.get(j) == null))
                continue;
            // The key fields that have a waterline in each other input
            TupleMaybeHasWaterline commonKey = null;
            for (int j : others) {
                IMaybeHasWaterline other = projections.get(j);
                commonKey = WaterlineAnalysis.commonKey(commonKey == null ? other : commonKey, other);
            }
            if (commonKey == null || !commonKey.getFieldType(0).mayHaveWaterline())
                continue;
            TupleMaybeHasWaterline target = commonKey;
            List<OutputPort> keyBounds = Linq.map(others,
                    j -> this.project(this.bound.get(join.inputs.get(j)), projections.get(j), target));
            OutputPort bound = keyBounds.get(0);
            if (keyBounds.size() > 1) {
                bound = createMinBound(this.compiler, keyBounds);
                this.addOperator(bound.node());
            }
            this.createRetainKeys(join.getRelNode(), this.mapped(join.inputs.get(i)), target, bound);
        }
    }

    public boolean processStarJoin(DBSPStarJoinBaseOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        if (expanded == null)
            return false;

        List<OutputPort> limiters = Linq.map(join.inputs, this.bound::get);
        if (Linq.all(limiters, Objects::isNull))
            return false;

        List<OutputPort> newInputs = Linq.map(join.inputs, this::mapped);
        DBSPSimpleOperator result = join.withInputs(newInputs, false)
                .to(DBSPSimpleOperator.class);

        StarJoinDeltaExpansion expansion = expanded.to(StarJoinDeltaExpansion.class);
        for (var integral: expansion.integrators)
            this.processIntegral(integral);
        this.retainStarJoinInputs(join, expansion.integrators);
        for (var star: expansion.joins) {
            for (var op : star.joins)
                this.processJoin(op);
            WaterlineExpression monotoneValue = this.expansionWaterlineInformation.get(star.result);
            if (monotoneValue == null || !monotoneValue.mayHaveWaterline()) {
                this.noWaterline(star.result);
            } else {
                this.addBounds(null, star.result, 0);
            }
        }
        OutputPort limiter = this.processSumOrDiff(expansion.sum);
        if (limiter != null)
            this.markBound(join.outputPort(), limiter);
        this.map(join, result);
        return true;
    }

    @Override
    public void postorder(DBSPStarJoinOperator join) {
        if (!this.processStarJoin(join)) {
            super.postorder(join);
            this.noWaterline(join);
        }
    }

    @Override
    public void postorder(DBSPStarJoinIndexOperator join) {
        if (!this.processStarJoin(join)) {
            super.postorder(join);
            this.noWaterline(join);
        }
    }

    @Override
    public void postorder(DBSPStarJoinFilterMapOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        List<OutputPort> limiters = Linq.map(join.inputs, this.bound::get);
        if (expanded == null || Linq.all(limiters, Objects::isNull)) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        List<OutputPort> newInputs = Linq.map(join.inputs, this::mapped);
        DBSPSimpleOperator result = join.withInputs(newInputs, false)
                .to(DBSPSimpleOperator.class);

        StarJoinFilterMapDeltaExpansion expansion = expanded.to(StarJoinFilterMapDeltaExpansion.class);
        for (var integral: expansion.integrators)
            this.processIntegral(integral);
        this.retainStarJoinInputs(join, expansion.integrators);
        for (var star: expansion.joins) {
            for (var op : star.joins)
                this.processJoin(op);
            WaterlineExpression monotoneValue = this.expansionWaterlineInformation.get(star.result);
            if (monotoneValue == null || !monotoneValue.mayHaveWaterline()) {
                this.noWaterline(star.result);
            } else {
                this.addBounds(null, star.result, 0);
            }
        }
        this.processSumOrDiff(expansion.sum);
        this.processFilter(expansion.filter);
        if (expansion.map != null) {
            this.addBounds(join, expansion.map, 0);
        }
        this.map(join, result);
    }

    @Override
    public void postorder(DBSPJoinIndexOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        if (expanded == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        JoinIndexDeltaExpansion expansion = expanded.to(JoinIndexDeltaExpansion.class);
        DBSPSimpleOperator result = this.gcJoin(join, expansion);
        if (result == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        this.processIntegral(expansion.leftIntegrator);
        this.processIntegral(expansion.rightIntegrator);
        this.processJoin(expansion.leftDelta);
        this.processJoin(expansion.rightDelta);
        this.processJoin(expansion.both);
        OutputPort limiter = this.processSumOrDiff(expansion.sum);
        if (limiter != null)
            this.markBound(join.outputPort(), limiter);
        this.map(join, result, true);
    }

    private void processIntegral(@Nullable DBSPDelayedIntegralOperator replacement) {
        if (replacement == null)
            return;
        if (replacement.hasAnnotation(a -> a.is(AlwaysHasWaterline.class))) {
            OutputPort limiter = this.bound.get(replacement.input());
            if (limiter != null) {
                this.markBound(replacement.outputPort(), limiter);
            } else {
                this.noWaterline(replacement);
            }
        }
    }

    OutputPort extractTimestamp(TupleMaybeHasWaterline sourceType, int tsIndex, OutputPort source) {
        // First index to apply to the limiter
        int outerIndex = sourceType.getFieldType(0).mayHaveWaterline() ? 1 : 0;
        TupleMaybeHasWaterline sourceTypeValue = sourceType.getFieldType(1).to(TupleMaybeHasWaterline.class);
        // Second index to apply to the limiter
        int innerIndex = 0;
        for (int i = 0; i < tsIndex; i++) {
            if (sourceTypeValue.getFieldType(i).mayHaveWaterline())
                innerIndex++;
        }

        DBSPVariablePath var = this.getLimiterDataOutputType(source).ref().var();
        DBSPClosureExpression tsFunction = var
                .deref()
                .field(outerIndex)
                .field(innerIndex)
                .closure(var);
        return this.createApply(source, tsFunction);
    }

    @Override
    public void postorder(DBSPAsofJoinOperator join) {
        OperatorDeltaExpansion expansion = this.expandedInto.get(join);
        if (expansion == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }
        ReplacementDeltaExpansion repl = expansion.to(ReplacementDeltaExpansion.class);
        DBSPAsofJoinOperator expanded = repl.replacement.to(DBSPAsofJoinOperator.class);
        // The retention below needs a left row to match the latest right row preceding its timestamp
        if (!join.isLeftAfterRight()) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }
        this.processJoin(expanded);

        // A left row l with l.ts < WL(right) has a final match: every later right change r has
        // r.ts >= WL(right) > l.ts, and a later delete of l finds its match in the right trace.
        // WL(right) therefore bounds the left trace.
        OutputPort rightTS = this.asofTimestampBound(join.right(), expanded.right(), join.rightTimestampIndex);
        if (rightTS == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        DBSPTypeTuple keyType = join.getKeyType().to(DBSPTypeTuple.class);
        TupleMaybeHasWaterline keyPart = TupleMaybeHasWaterline.noWaterlineFields(keyType);

        DBSPTypeTupleBase leftValueType = join.getLeftInputValueType().to(DBSPTypeTupleBase.class);
        List<IMaybeHasWaterline> leftValueFields = new ArrayList<>();
        for (int i = 0; i < leftValueType.size(); i++) {
            DBSPType field = leftValueType.getFieldType(i);
            IMaybeHasWaterline mono;
            if (i == join.leftTimestampIndex) {
                mono = new HasWaterline(field);
            } else {
                mono = NoWaterline.noWaterline(field);
            }
            leftValueFields.add(mono);
        }
        TupleMaybeHasWaterline leftValuePart = new TupleMaybeHasWaterline(leftValueFields, false, false);
        TupleMaybeHasWaterline leftDataProjection = new TupleMaybeHasWaterline(
                Linq.list(keyPart, leftValuePart), true, false);

        DBSPTypeTupleBase rightValueType = join.getRightInputValueType().to(DBSPTypeTupleBase.class);
        List<IMaybeHasWaterline> rightValueFields = new ArrayList<>();
        for (int i = 0; i < rightValueType.size(); i++) {
            DBSPType field = rightValueType.getFieldType(i);
            IMaybeHasWaterline mono;
            if (i == join.rightTimestampIndex) {
                mono = new HasWaterline(field);
            } else {
                mono = NoWaterline.noWaterline(field);
            }
            rightValueFields.add(mono);
        }
        TupleMaybeHasWaterline rightValuePart = new TupleMaybeHasWaterline(rightValueFields, false, false);
        TupleMaybeHasWaterline rightDataProjection = new TupleMaybeHasWaterline(
                Linq.list(keyPart, rightValuePart), true, false);

        if (INSERT_RETAIN_VALUES) {
            // The bound is a tuple, like the projection of the trace
            DBSPVariablePath boundVar = this.getLimiterDataOutputType(rightTS).ref().var();
            OutputPort leftBound = this.createApply(rightTS,
                    new DBSPTupleExpression(boundVar.deref()).closure(boundVar));
            DBSPSimpleOperator retainLeft = DBSPIntegrateTraceRetainValuesOperator.create(
                    join.getRelNode(), this.mapped(join.left()), leftDataProjection, this.createDelay(leftBound));
            this.addOperator(retainLeft);
        }

        // The retention of the right trace uses WL(left) and WL(right).  A later left row l has
        // l.ts >= WL(left); its match, the latest right row r with r.ts <= l.ts, has
        // r.ts >= WL(left) or is the latest right row below WL(left).  A later delete of a right
        // row d has d.ts >= WL(right); the left rows that matched d now matches the latest right
        // row before d, which has r.ts >= WL(right) or is the latest right row below WL(right).
        OutputPort leftTS = this.asofTimestampBound(join.left(), expanded.left(), join.leftTimestampIndex);
        if (leftTS != null && INSERT_RETAIN_VALUES) {
            DBSPVariablePath leftVar = this.getLimiterDataOutputType(leftTS).ref().var();
            DBSPVariablePath rightVar = this.getLimiterDataOutputType(rightTS).ref().var();
            // Keep the rows r with r.ts >= min(WL(left), WL(right)), plus the latest row below
            DBSPExpression minValue = new DBSPTupleExpression(min(leftVar.deref(), rightVar.deref()));
            OutputPort minOperator = this.createApply2(leftTS, rightTS, minValue.closure(leftVar, rightVar));
            DBSPSimpleOperator retainRight = DBSPIntegrateTraceRetainNValuesOperator.create(
                    this.compiler, join.getRelNode(), this.mapped(join.right()), rightDataProjection,
                    this.createDelay(minOperator), 1, DBSPIntegrateTraceRetainNValuesOperator.WhichN.LastN, null);
            this.addOperator(retainRight);
        }
        super.postorder(join);
    }

    /** The bound of the timestamp of an input of an ASOF join, or null if the timestamp has none.
     * @param input           The input of the join.
     * @param expandedInput   The same input of the expanded join.
     * @param timestampIndex  Index of the timestamp in the value of the input. */
    @Nullable
    OutputPort asofTimestampBound(OutputPort input, OutputPort expandedInput, int timestampIndex) {
        OutputPort limiter = this.bound.get(input);
        WaterlineExpression monotone = this.expansionWaterlineInformation.get(expandedInput);
        if (limiter == null || monotone == null)
            return null;
        TupleMaybeHasWaterline mono = WaterlineAnalysis.getBodyType(monotone).to(TupleMaybeHasWaterline.class);
        // The value part of the key-value tuple
        IMaybeHasWaterline value = mono.getFieldType(1);
        if (!value.mayHaveWaterline())
            return null;
        IMaybeHasWaterline timestamp = value.to(TupleMaybeHasWaterline.class).getFieldType(timestampIndex);
        if (!timestamp.mayHaveWaterline())
            return null;
        return this.extractTimestamp(mono, timestampIndex, limiter);
    }

    /** Value retention for one join input trace.
     * @param projection Projection over the (key, value) pair selecting the compared fields.
     * @param extract    Closure extracting the compared fields' bounds from the
     *                   opposite delta path's limiter. */
    record JoinInputRetention(TupleMaybeHasWaterline projection, DBSPClosureExpression extract) {}

    /** Compute the value retention for one input trace of a join.
     *
     * @param parameterNumber Parameter of the join function that is GCed: 1 = left, 2 = right.
     * @param oppositePathTuple Type of the opposite delta path's output, with waterline information.
     * @param iomap       Maps join output fields to (parameter#, field#) pairs.
     * @param valueType   Value type of the input whose trace is GCed.
     * @param keyPart     Type for the join key: no field has a waterline.
     * @return null when there is no GC. */
    @Nullable
    JoinInputRetention joinInputRetention(
            int parameterNumber, TupleMaybeHasWaterline oppositePathTuple,
            Projection.IOMap iomap, DBSPTypeTuple valueType, TupleMaybeHasWaterline keyPart) {
        final DBSPVariablePath var = Objects.requireNonNull(oppositePathTuple.getProjectedType()).ref().var();
        List<IMaybeHasWaterline> value = new ArrayList<>();
        List<DBSPExpression> monotoneFields = new ArrayList<>();
        for (int field = 0; field < valueType.size(); field++) {
            int outputField = iomap.firstOutputField(parameterNumber, field);
            final IMaybeHasWaterline compareField;
            if (outputField < 0) {
                // Field not used in the join output
                compareField = new NoWaterline(valueType.getFieldType(field));
            } else {
                compareField = oppositePathTuple.getFieldType(outputField);
            }
            // The value part must have one entry per field of the value type
            value.add(compareField);
            if (compareField.mayHaveWaterline())
                monotoneFields.add(var.deref().field(oppositePathTuple.compressedIndex(outputField)));
        }
        if (monotoneFields.isEmpty())
            return null;
        TupleMaybeHasWaterline valuePart = new TupleMaybeHasWaterline(value, false, false);
        TupleMaybeHasWaterline projection = new TupleMaybeHasWaterline(
                Linq.list(keyPart, valuePart), true, false);
        DBSPExpression func = new DBSPTupleExpression(monotoneFields, false);
        return new JoinInputRetention(projection, func.closure(var));
    }

    @Override
    public void postorder(DBSPJoinFilterMapOperator join) {
        OperatorDeltaExpansion expanded = this.expandedInto.get(join);
        if (expanded == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }
        JoinFilterMapExpansion expansion = expanded.to(JoinFilterMapExpansion.class);

        final DBSPSimpleOperator result = this.gcJoin(join, expansion);
        if (result == null) {
            super.postorder(join);
            this.noWaterline(join);
            return;
        }

        this.processIntegral(expansion.leftIntegrator);
        this.processIntegral(expansion.rightIntegrator);
        this.processJoin(expansion.leftDelta);
        this.processJoin(expansion.rightDelta);
        this.processJoin(expansion.both);
        this.processFilter(expansion.filter);
        this.processFilter(expansion.leftFilter);
        this.processFilter(expansion.rightFilter);
        OutputPort limiter = this.processSumOrDiff(expansion.sum);
        if (limiter != null)
            this.markBound(join.outputPort(), limiter);

        // If any of the filters leftFilter or rightFilter has outputs with waterlines,
        // we can use these to GC the other input of the join using
        // DBSPIntegrateTraceRetainValuesOperator.

        Projection joinProjection = new Projection(this.compiler(), true, false);
        joinProjection.apply(join.getFunction());
        Utilities.enforce((joinProjection.isProjection));
        if (!joinProjection.hasIoMap()) {
            // Some output column does not come from an input, e.g., it is a constant
            this.map(join, result, true);
            return;
        }
        Projection.IOMap iomap = joinProjection.getIoMap();
        // This will look something like.  Ordered by output field number.
        // [parameter#, field#]
        // [0, 0]
        // [1, 0]
        // [1, 2]
        // [0, 1]
        // [2, 0]
        // [2, 1]
        // parameter# is 0 = key, 1 = left, 2 = right
        DBSPTypeTuple leftValueType = join.left().getOutputIndexedZSetType().getElementTypeTuple();
        DBSPTypeTuple rightValueType = join.right().getOutputIndexedZSetType().getElementTypeTuple();

        DBSPTypeTuple keyType = join.getKeyType().to(DBSPTypeTuple.class);
        TupleMaybeHasWaterline keyPart = TupleMaybeHasWaterline.noWaterlineFields(keyType);

        OutputPort leftDeltaLimiter = this.bound.get(expansion.leftFilter.outputPort());
        OutputPort rightDeltaLimiter = this.bound.get(expansion.rightFilter.outputPort());

        // GC the left input trace using the right delta path's bound.
        boolean retainedLeftInput = false;
        if (rightDeltaLimiter != null) {
            final WaterlineExpression rightPathMonotone = this.expansionWaterlineInformation.get(expansion.rightFilter);
            final IMaybeHasWaterline rightPathProjection =
                WaterlineAnalysis.getBodyType(Objects.requireNonNull(rightPathMonotone));
            if (rightPathProjection.mayHaveWaterline()) {
                final TupleMaybeHasWaterline rightPathTuple = rightPathProjection
                    .to(TupleMaybeHasWaterline.class);
                Utilities.enforce(rightPathTuple.size() == iomap.size());
                JoinInputRetention retention = this.joinInputRetention(
                        1, rightPathTuple, iomap, leftValueType, keyPart);
                if (retention != null && INSERT_RETAIN_VALUES) {
                    final OutputPort extractLeft = this.createApply(
                            rightDeltaLimiter, retention.extract());
                    DBSPSimpleOperator l = DBSPIntegrateTraceRetainValuesOperator.create(
                            join.getRelNode(), this.mapped(join.left()), retention.projection(),
                            this.createDelay(extractLeft));
                    this.addOperator(l);
                    retainedLeftInput = true;
                }
            }
        }

        // GC the right input trace using the left delta path's bound.
        if (leftDeltaLimiter != null) {
            final WaterlineExpression leftPathMonotone = this.expansionWaterlineInformation.get(expansion.leftFilter);
            final IMaybeHasWaterline leftPathProjection = WaterlineAnalysis.getBodyType(Objects.requireNonNull(leftPathMonotone));
            if (leftPathProjection.mayHaveWaterline()) {
                final TupleMaybeHasWaterline leftPathTuple = leftPathProjection.to(TupleMaybeHasWaterline.class);
                Utilities.enforce(leftPathTuple.size() == iomap.size());
                JoinInputRetention retention = this.joinInputRetention(
                        2, leftPathTuple, iomap, rightValueType, keyPart);
                if (retention != null && INSERT_RETAIN_VALUES) {
                    final OutputPort extractRight = this.createApply(
                            leftDeltaLimiter, retention.extract());
                    OutputPort right = this.mapped(join.right());
                    // SeparateIntegrators gives each input of a self-join its own noop
                    Utilities.enforce(!retainedLeftInput || !this.mapped(join.left()).equals(right),
                            () -> "Both inputs of the self-join " + join + " read " + right);
                    DBSPSimpleOperator r = DBSPIntegrateTraceRetainValuesOperator.create(
                            join.getRelNode(), right, retention.projection(),
                            this.createDelay(extractRight));
                    this.addOperator(r);
                }
            }
        }

        this.map(join, result, true);
    }

    /** Given two expressions with the same type, compute the MAX expression pointwise,
     * only on their fields that have a waterline.
     * @param left             Left expression.
     * @param right            Right expression.
     * @param leftProjection   Describes the fields of left expression that have a waterline.
     * @param rightProjection  Describes the fields of right expression that have a waterline. */
    DBSPExpression max(DBSPExpression left,
                       DBSPExpression right,
                       IMaybeHasWaterline leftProjection,
                       IMaybeHasWaterline rightProjection) {
        if (leftProjection.is(ScalarMaybeHasWaterline.class)) {
            if (leftProjection.is(NoWaterline.class)) {
                return right;
            } else if (rightProjection.is(NoWaterline.class)) {
                return left;
            } else {
                return ExpressionCompiler.makeBinaryExpression(left.getNode(),
                        left.getType(), DBSPOpcode.AGG_MAX, left, right);
            }
        } else if (leftProjection.is(TupleMaybeHasWaterline.class)) {
            TupleMaybeHasWaterline l = leftProjection.to(TupleMaybeHasWaterline.class);
            TupleMaybeHasWaterline r = rightProjection.to(TupleMaybeHasWaterline.class);
            Utilities.enforce(r.size() == l.size());
            List<DBSPExpression> fields = new ArrayList<>();
            int leftIndex = 0;
            int rightIndex = 0;
            for (int i = 0; i < l.size(); i++) {
                IMaybeHasWaterline li = l.getFieldType(i);
                IMaybeHasWaterline ri = r.getFieldType(i);
                DBSPExpression le = null;
                DBSPExpression re = null;
                if (li.mayHaveWaterline()) {
                    le = left.field(leftIndex++);
                }
                if (ri.mayHaveWaterline()) {
                    re = right.field(rightIndex++);
                }
                if (le == null && re == null)
                    continue;
                if (le == null) {
                    fields.add(re);
                } else if (re == null) {
                    fields.add(le);
                } else {
                    fields.add(max(le, re, li, ri));
                }
            }
            return new DBSPTupleExpression(CalciteObject.EMPTY, fields);
        }
        throw new InternalCompilerError("Not yet handled: max of type " + leftProjection,
                left.getNode());
    }
    /** Utility function for Apply operators that are introduced by the {@link InsertLimiters}
     * pass, converting their output type into a tuple.
     * This tuple always has a boolean on the first position. */
    DBSPType getLimiterDataOutputType(OutputPort operator) {
        return operator.outputType();
    }

    void processJoin(@Nullable DBSPJoinBaseOperator expanded) {
        if (expanded == null)
            return;
        WaterlineExpression monotoneValue = this.expansionWaterlineInformation.get(expanded);
        if (monotoneValue == null || !monotoneValue.mayHaveWaterline()) {
            this.noWaterline(expanded);
            return;
        }
        OutputPort leftLimiter = this.bound.get(expanded.left());
        OutputPort rightLimiter = this.bound.get(expanded.right());
        if (leftLimiter == null && rightLimiter == null) {
            this.noWaterline(expanded);
            return;
        }

        TupleMaybeHasWaterline out = WaterlineAnalysis.getBodyType(monotoneValue).to(TupleMaybeHasWaterline.class);
        DBSPType outputType = out.getProjectedType();
        Utilities.enforce(outputType != null);
        OutputPort merger;
        TupleMaybeHasWaterline leftMono = null;
        WaterlineExpression lm = this.expansionWaterlineInformation.get(expanded.left());
        if (lm != null) {
            leftMono = WaterlineAnalysis.getBodyType(lm).to(TupleMaybeHasWaterline.class);
        }
        TupleMaybeHasWaterline rightMono = null;
        WaterlineExpression rm = this.expansionWaterlineInformation.get(expanded.right());
        if (rm != null) {
            rightMono = WaterlineAnalysis.getBodyType(rm).to(TupleMaybeHasWaterline.class);
        }

        if (leftLimiter != null && rightLimiter != null) {
            // (kl, l), (kr, r) -> (union(kl, kr), l, r)
            Utilities.enforce(leftMono != null);
            Utilities.enforce(rightMono != null);
            DBSPVariablePath l = new DBSPVariablePath(this.getLimiterDataOutputType(leftLimiter).ref());
            DBSPVariablePath r = new DBSPVariablePath(this.getLimiterDataOutputType(rightLimiter).ref());
            DBSPExpression[] fields = new DBSPExpression[3];
            int leftIndex = 0;
            int rightIndex = 0;

            if (leftMono.getFieldType(0).mayHaveWaterline()) {
                leftIndex++;
                if (rightMono.getFieldType(0).mayHaveWaterline()) {
                    rightIndex++;
                    fields[0] = max(
                            l.deref().field(0),
                            r.deref().field(0),
                            leftMono.getFieldType(0),
                            rightMono.getFieldType(0));
                } else {
                    fields[0] = l.deref().field(0).applyCloneIfNeeded();
                }
            } else {
                if (rightMono.getFieldType(0).mayHaveWaterline()) {
                    rightIndex++;
                    fields[0] = r.deref().field(0).applyCloneIfNeeded();
                } else {
                    fields[0] = new DBSPTupleExpression();
                }
            }

            if (leftMono.getFieldType(1).mayHaveWaterline())
                fields[1] = l.deref().field(leftIndex).applyCloneIfNeeded();
            else
                fields[1] = new DBSPTupleExpression();
            if (rightMono.getFieldType(1).mayHaveWaterline())
                fields[2] = r.deref().field(rightIndex).applyCloneIfNeeded();
            else
                fields[2] = new DBSPTupleExpression();

            DBSPClosureExpression closure =
                    new DBSPRawTupleExpression(fields)
                            .closure(l, r);
            merger = this.createApply2(leftLimiter, rightLimiter, closure);
        } else if (leftLimiter != null) {
            // (k, l) -> (k, l, Tup0<>)
            Utilities.enforce(leftMono != null);
            DBSPVariablePath var = new DBSPVariablePath(this.getLimiterDataOutputType(leftLimiter).ref());
            DBSPExpression k = new DBSPTupleExpression();
            int currentField = 0;
            if (leftMono.getFieldType(0).mayHaveWaterline()) {
                k = var.deref().field(currentField++).applyCloneIfNeeded();
            }
            DBSPExpression l = new DBSPTupleExpression();
            if (leftMono.getFieldType(1).mayHaveWaterline())
                l = var.deref().field(currentField).applyCloneIfNeeded();
            DBSPClosureExpression closure =
                    new DBSPRawTupleExpression(
                            k,
                            l,
                            new DBSPTupleExpression())
                            .closure(var);
            merger = this.createApply(leftLimiter, closure);
        } else {
            // (k, r) -> (k, Tup0<>, r)
            Utilities.enforce(rightMono != null);
            DBSPVariablePath var = new DBSPVariablePath(this.getLimiterDataOutputType(rightLimiter).ref());
            DBSPExpression k = new DBSPTupleExpression();
            DBSPExpression r = new DBSPTupleExpression();
            int currentField = 0;
            if (rightMono.getFieldType(0).mayHaveWaterline()) {
                k = var.deref().field(currentField++).applyCloneIfNeeded();
            }
            if (rightMono.getFieldType(1).mayHaveWaterline())
                r = var.deref().field(currentField).applyCloneIfNeeded();
            DBSPClosureExpression closure =
                    new DBSPRawTupleExpression(
                            k,
                            new DBSPTupleExpression(),
                            r)
                            .closure(var);
            merger = this.createApply(rightLimiter, closure);
        }

        DBSPClosureExpression clo = monotoneValue.getReducedExpression().to(DBSPClosureExpression.class);
        OutputPort limiter = this.createApply(merger, clo);
        this.markBound(expanded.outputPort(), limiter);
    }

    /** {@code value}, or the minimum of its type for a NULL: the contribution of a value to a
     * waterline, which is never NULL. */
    static DBSPExpression waterlineValue(CalciteObject node, DBSPExpression value) {
        DBSPType type = value.getType();
        if (!type.mayBeNull)
            return value;
        return new DBSPIfExpression(node, value.is_null(), type.withMayBeNull(false).minimumValue(),
                value.deepCopy().neverFailsUnwrap(node));
    }

    /** {@code value} minus {@code lateness}, saturating at the minimum of the type of
     * {@code value}. */
    static DBSPExpression subtractLateness(CalciteObject node, DBSPExpression value, DBSPExpression lateness) {
        DBSPType type = value.getType();
        if (type.is(IsTimeRelatedType.class))
            return new DBSPTimeAddSub(node, type, DBSPOpcode.SUB_SATURATING, value, lateness);
        DBSPExpression amount = lateness.getType().sameType(type) ? lateness :
                lateness.cast(node, type, DBSPCastExpression.CastType.SqlUnsafe);
        return new DBSPBinaryExpression(node, type, DBSPOpcode.SUB_SATURATING, value, amount);
    }

    public static DBSPClosureExpression timestampMax(CalciteObject node, DBSPTypeTupleBase type) {
        return type.pairwiseOperation(node, DBSPOpcode.AGG_MAX);
    }

    /** The primary key columns of a table that have a LATENESS.
     * @param keyProjection   The key columns; a column has a waterline if it has a LATENESS.
     * @param waterlineFields For each key column with a LATENESS, its field in the waterline. */
    record KeyLateness(TupleMaybeHasWaterline keyProjection, List<Integer> waterlineFields) {
        /** The fields of the waterline 'w' that belong to key columns. */
        DBSPTupleExpression keyWaterline(DBSPVariablePath w) {
            return new DBSPTupleExpression(
                    Linq.map(this.waterlineFields, f -> w.deepCopy().deref().field(f)), false);
        }
    }

    static KeyLateness keyLateness(DBSPSourceMultisetOperator input) {
        List<IMaybeHasWaterline> keyFields = new ArrayList<>();
        List<Integer> waterlineFields = new ArrayList<>();
        int latenessIndex = 0;
        for (IColumnMetadata column: input.to(IHasColumnsMetadata.class).getColumnsMetadata()) {
            boolean hasLateness = column.getLateness() != null;
            if (column.isPrimaryKey()) {
                if (hasLateness) {
                    keyFields.add(new HasWaterline(column.getType()));
                    waterlineFields.add(latenessIndex);
                } else {
                    keyFields.add(NoWaterline.noWaterline(column.getType()));
                }
            }
            if (hasLateness)
                latenessIndex++;
        }
        return new KeyLateness(new TupleMaybeHasWaterline(keyFields, false, false), waterlineFields);
    }

    /** The closure (waterline, key) -> bool of an input with a primary key;
     * false for a key with a LATENESS column below the waterline. */
    static DBSPClosureExpression keyFilter(KeyLateness keyLateness, DBSPType waterlineType, DBSPType keyType) {
        DBSPVariablePath w = waterlineType.ref().var();
        DBSPVariablePath k = keyType.ref().var();
        if (keyLateness.waterlineFields().isEmpty())
            return new DBSPBoolLiteral(true).closure(w, k);
        DBSPExpression keyColumns = keyLateness.keyProjection().projectExpression(k.deref());
        DBSPExpression compare = DBSPControlledKeyFilterOperator.generateTupleCompare(
                keyColumns, keyLateness.keyWaterline(w), DBSPOpcode.CONTROLLED_FILTER_GTE);
        return compare.closure(w, k);
    }

    /** The ERROR_VIEW row for late data: table or view, message, and 'data' formatted with Debug. */
    static DBSPTupleExpression lateError(ProgramIdentifier tableOrViewName, DBSPExpression data) {
        return new DBSPTupleExpression(
                new DBSPStringLiteral(tableOrViewName.toString()),
                new DBSPStringLiteral(DBSPControlledKeyFilterOperator.LATE_ERROR),
                new DBSPApplyExpression("format!",
                        DBSPTypeAny.INSTANCE,
                        new DBSPStrLiteral("{:?}"),
                        data).applyMethod("into", DBSPTypeString.varchar(false)));
    }

    /** The closure (waterline, key, weight) -> error for a rejected deletion
     * or partial update of a late key. */
    static DBSPClosureExpression keyError(ProgramIdentifier tableName, DBSPType waterlineType, DBSPType keyType) {
        DBSPVariablePath w = waterlineType.ref().var();
        DBSPVariablePath k = keyType.ref().var();
        DBSPVariablePath weight = DBSPTypeWeight.INSTANCE.var();
        return lateError(tableName, k).closure(w, k, weight);
    }

    /** Process LATENESS annotations.
     * @return Return the original operator if there aren't any annotations, or
     * the operator that produces the result of the input filtered otherwise.
     * The replacement depends on whether there are primary keys:
     * - for no primary keys, we insert a chain {@link DBSPWaterlineOperator}, {@link DBSPDelayOperator},
     * {@link DBSPControlledKeyFilterOperator}.
     * - for primary keys we use a single operator which does all of these in one shot:
     * {@link DBSPInputMapWithWaterlineOperator}*/
    DBSPOperator processLateness(
            ProgramIdentifier viewOrTable, DBSPSimpleOperator operator, DBSPSimpleOperator expansion) {
        WaterlineExpression me = this.expansionWaterlineInformation.get(expansion);
        if (me == null) {
            this.noWaterline(expansion);
            return operator;
        }
        DBSPSourceMultisetOperator multisetInput = operator.as(DBSPSourceMultisetOperator.class);
        final DBSPTypeIndexedZSet indexedOutputType = (multisetInput != null) ?
                ExpandIndexedInputs.getIndexedType(multisetInput) : null;
        if (indexedOutputType != null && this.compiler.options.ioOptions.gen2) {
            // --gen2 dedups the primary-key columns out of the source value, but the waterline
            // machinery below still assembles the whole row, which would emit an indexed z-set
            // whose value duplicates the key. Fail rather than generate that incorrect IR.
            // The message names the runtime rather than the flag: a user selects the engine
            // through `runtime_version` and never types --gen2.
            throw new UnimplementedException(
                    "LATENESS on the primary-key table " + viewOrTable.singleQuote() +
                            " is not yet supported by the Gen-2 engine; remove the LATENESS " +
                            "annotation or select a different runtime version",
                    operator.getRelNode());
        }

        // The columns with a LATENESS declaration, as a projection of the row
        List<IMaybeHasWaterline> declaredFields = new ArrayList<>();
        List<DBSPExpression> timestamps = new ArrayList<>();
        int index = 0;
        DBSPTypeTupleBase rowType = operator.getOutputZSetType().elementType.to(DBSPTypeTupleBase.class);
        DBSPVariablePath t = rowType.ref().var();
        for (IColumnMetadata column: operator.to(IHasColumnsMetadata.class).getColumnsMetadata()) {
            DBSPType columnType = rowType.getFieldType(index);
            DBSPExpression lateness = column.getLateness();
            if (lateness != null) {
                DBSPExpression field = waterlineValue(operator.getNode(), t.deref().field(index));
                timestamps.add(subtractLateness(operator.getNode(), field, lateness));
                declaredFields.add(new HasWaterline(columnType));
            } else {
                declaredFields.add(NoWaterline.noWaterline(columnType));
            }
            index++;
        }

        if (timestamps.isEmpty()) {
            this.noWaterline(expansion);
            return operator;
        }

        boolean replaceIndexedInput = indexedOutputType != null;

        // The waterline operator computes, for each column with a LATENESS, the smallest
        // value that a new row can have without being late.  The output signature contains
        // only the columns that have lateness.
        DBSPTupleExpression timestamp = new DBSPTupleExpression(timestamps, false);
        DBSPExpression minValue = timestamp.getType().minimumValue();
        DBSPClosureExpression max = timestampMax(operator.getRelNode(), minValue.getType().to(DBSPTypeTupleBase.class));
        TupleMaybeHasWaterline declared = new TupleMaybeHasWaterline(declaredFields, false, false);
        LatenessFilter lateness = this.latenessFilter(viewOrTable, rowType, declared, minValue.getType());

        DBSPOperator result;
        OutputPort waterlineOutputPort;
        DBSPInputMapWithWaterlineOperator newSource = null;
        if (replaceIndexedInput) {
            List<Integer> keyFields = ExpandIndexedInputs.getKeyFields(multisetInput);
            // Many of these functions take the key as a parameter, although
            // it is a subset of the value fields...
            DBSPVariablePath k = indexedOutputType.keyType.ref().var();
            Utilities.enforce(lateness.function().parameters.length == 2);
            DBSPClosureExpression ff = lateness.function().body.closure(
                    lateness.function().parameters[0], k.asParameter(), lateness.function().parameters[1]);
            Utilities.enforce(lateness.error().parameters.length == 4);
            DBSPClosureExpression error = lateness.error().body.closure(
                    lateness.error().parameters[0], k.asParameter(), lateness.error().parameters[1], lateness.error().parameters[3]);
            DBSPType keyType = indexedOutputType.keyType;
            DBSPClosureExpression keyFilter = keyFilter(keyLateness(multisetInput), minValue.getType(), keyType);
            DBSPClosureExpression keyError = keyError(viewOrTable, minValue.getType(), keyType);
            newSource = new DBSPInputMapWithWaterlineOperator(
                    multisetInput.getRelNode(), multisetInput.sourceName, keyFields,
                    indexedOutputType, multisetInput.originalRowType, multisetInput.metadata, multisetInput.tableName,
                    multisetInput.kind, minValue.closure(), timestamp.closure(k, t), max,
                    ff, keyFilter, error, keyError);
            this.errorStreams.add(newSource.getOutput(1));
            waterlineOutputPort = newSource.getOutput(2);
            this.addOperator(newSource);

            result = new DBSPDeindexOperator(multisetInput.getRelNode(), multisetInput.getNode(),
                    newSource.getOutput(0));
        } else {
            List<OutputPort> sources = Linq.map(operator.inputs, this::mapped);
            DBSPSimpleOperator replacement = operator.withInputs(sources, this.force)
                    .to(DBSPSimpleOperator.class);
            this.addOperator(replacement);
            DBSPWaterlineOperator waterline = new DBSPWaterlineOperator(
                    operator.getRelNode(), minValue.closure(),
                    // second parameter unused for timestamp
                    timestamp.closure(t, DBSPTypeRawTuple.EMPTY.ref().var()),
                    max, replacement.outputPort());
            this.addOperator(waterline);
            // Waterline fed through a delay
            DBSPDelayOperator delay = new DBSPDelayOperator(operator.getRelNode(), minValue, waterline.outputPort());
            this.addOperator(delay);
            DBSPControlledKeyFilterOperator filter = new DBSPControlledKeyFilterOperator(
                    operator.getRelNode(), lateness.function(), lateness.error(),
                    replacement.outputPort(), delay.outputPort());
            if (!this.reachableFromError.contains(operator)) {
                // Feeding the error view from a view computed from it would create a cycle.
                // We could use a delay to break the cycle, but it's not clear this is useful in practice.
                // This limitation is documented (ERROR_VIEW in docs/sql/system.md).
                this.errorStreams.add(filter.getOutput(1));
            }
            waterlineOutputPort = waterline.outputPort();
            result = filter;
        }

        // An apply operator that removes the TypedBox of the waterline of an indexed input
        DBSPVariablePath var = waterlineOutputPort.outputType().ref().var();
        // If the v is &TypedBox<T>, v.deref().deref() has type T
        DBSPExpression unwrapped = replaceIndexedInput ? var.deepCopy().deref().deref() : var.deepCopy().deref();
        DBSPSimpleOperator extend = new DBSPApplyOperator(operator.getRelNode(),
                unwrapped.applyClone().closure(var), waterlineOutputPort, null);
        extend.addAnnotation(Waterline.INSTANCE, DBSPSimpleOperator.class);
        this.addOperator(extend);
        OutputPort merged = extend.outputPort();
        if (operator.is(DBSPViewOperator.class))
            merged = this.mergeViewWaterline(expansion, declared, WaterlineAnalysis.getBodyType(me), merged);
        this.markBound(operator.outputPort(), merged);
        this.markBound(expansion.outputPort(), merged);

        if (INSERT_RETAIN_KEYS && replaceIndexedInput &&
                multisetInput != null &&
            // Do not GC materialized tables.
                !multisetInput.getMetadata().materialized) {
            // The trace of an input with a primary key resolves upserts and deletions,
            // so it can be garbage-collected only by key, and only using LATENESS
            // columns that belong to the key: the key filter of the input operator
            // rejects every update or deletion of a key pruned this way, without
            // reading the trace.
            // A LATENESS column outside the key permits no garbage collection at all:
            // - a live row (timestamp at or above the waterline) must be retained
            //   to produce the retraction when its key is updated or deleted;
            // - a frozen row (timestamp below the waterline) can never be retracted,
            //   but its presence is what lets the input operator reject writes to
            //   its key as late; if the row is dropped, the next insert on that key
            //   is accepted as a brand-new key without a retraction, so the output
            //   would depend on when compaction runs.
            KeyLateness keyLateness = keyLateness(multisetInput);
            if (!keyLateness.waterlineFields().isEmpty()) {
                IMaybeHasWaterline projection = new TupleMaybeHasWaterline(
                        List.of(keyLateness.keyProjection(), NoWaterline.noWaterline(indexedOutputType.elementType)),
                        true, false);
                // Project the waterline to the components that correspond to key columns
                DBSPVariablePath w = timestamp.getType().ref().var();
                DBSPExpression keyWaterline = new DBSPRawTupleExpression(keyLateness.keyWaterline(w));
                OutputPort control = this.createApply(extend.outputPort(), keyWaterline.closure(w));
                DBSPSimpleOperator retain = DBSPIntegrateTraceRetainKeysOperator.create(
                        operator.getRelNode(), newSource.getOutput(0),
                        // For inputs "accumulate" is 'false'.
                        projection, control, false);
                if (retain != null)
                    this.addOperator(retain);
            }
        }

        return result;
    }

    /** The stream a window operator integrates and the stream carrying its result. */
    record WindowStreams(OutputPort input, OutputPort output) {}

    /** A window over 'data' bounded by 'control'.  The window operator consumes deltas:
     * a stream of collections is differentiated before it and the result integrated after it. */
    WindowStreams window(CalciteRelNode node, boolean lowerInclusive, boolean upperInclusive,
                         boolean lowerUnbounded, OutputPort data, OutputPort control) {
        boolean collection = data.kind() == StreamKind.COLLECTION;
        if (collection) {
            DBSPDifferentiateOperator delta = new DBSPDifferentiateOperator(node, data);
            this.addOperator(delta);
            data = delta.outputPort();
        }
        DBSPWindowOperator window = new DBSPWindowOperator(
                node, lowerInclusive, upperInclusive, lowerUnbounded, data, control);
        this.addOperator(window);
        OutputPort result = window.outputPort();
        if (collection) {
            DBSPIntegrateOperator integral = new DBSPIntegrateOperator(node, result);
            this.addOperator(integral);
            result = integral.outputPort();
        }
        return new WindowStreams(data, result);
    }

    /** The bound of a view with LATENESS declarations: the pointwise MAX of the bound inherited
     * from the view's input and the bound computed from the declarations, each a sound lower
     * bound on the columns it covers.
     * @param expansion      Operator the view expands to.
     * @param declared       Projection to the columns with a LATENESS declaration.
     * @param combinedType   Type of the view's output with waterline information, from {@link WaterlineAnalysis}.
     * @param declaredBound  Bound computed from the LATENESS declarations.
     * @return declaredBound when the view's input has no column with a waterline, else the merged bound. */
    OutputPort mergeViewWaterline(DBSPSimpleOperator expansion, TupleMaybeHasWaterline declared,
                                  IMaybeHasWaterline combinedType, OutputPort declaredBound) {
        OutputPort input = expansion.inputs.get(0);
        WaterlineExpression inputMonotone = this.expansionWaterlineInformation.get(input);
        if (inputMonotone == null)
            return declaredBound;
        IMaybeHasWaterline inherited = WaterlineAnalysis.getBodyType(inputMonotone);
        OutputPort inheritedBound = this.boundOf(expansion, input);

        DBSPVariablePath inh = this.getLimiterDataOutputType(inheritedBound).ref().var();
        DBSPVariablePath dec = this.getLimiterDataOutputType(declaredBound).ref().var();
        DBSPExpression merged = this.max(inh.deref(), dec.deref(), inherited, declared);
        DBSPType combined = Objects.requireNonNull(combinedType.getProjectedType());
        Utilities.enforce(merged.getType().sameType(combined),
                () -> "Merged waterline type " + merged.getType() + " differs from " + combined);
        return this.createApply2(inheritedBound, declaredBound, merged.closure(inh, dec));
    }

    /** The two closures of a controlled key filter that drops rows below the waterline:
     * the filter over (waterline, row), and the error reported for a dropped row. */
    record LatenessFilter(DBSPClosureExpression function, DBSPClosureExpression error) {}

    LatenessFilter latenessFilter(ProgramIdentifier tableOrViewName, DBSPType rowType,
                                  IMaybeHasWaterline monotoneType, DBSPType controlType) {
        DBSPType leftSliceType = Objects.requireNonNull(monotoneType.getProjectedType());
        Utilities.enforce(leftSliceType.sameType(controlType),
                () -> "Projection type does not match control type " + leftSliceType + "/" + controlType);

        DBSPVariablePath dataVar = rowType.ref().var();
        DBSPExpression projection = monotoneType.projectExpression(dataVar.deref());

        DBSPVariablePath controlArg = controlType.ref().var();
        DBSPExpression compare = DBSPControlledKeyFilterOperator.generateTupleCompare(
                projection, controlArg.deref(), DBSPOpcode.CONTROLLED_FILTER_GTE);
        DBSPClosureExpression function = compare.closure(controlArg, dataVar);

        // The last parameter is not used
        DBSPVariablePath dataVar0 = dataVar.getType().var();
        DBSPVariablePath valArg = DBSPTypeRawTuple.EMPTY.ref().var();
        DBSPVariablePath weightArg = DBSPTypeWeight.INSTANCE.var();
        DBSPClosureExpression error = lateError(tableOrViewName, dataVar0)
                .closure(controlArg, dataVar0, valArg, weightArg);
        return new LatenessFilter(function, error);
    }

    @Override
    public void postorder(DBSPSourceMultisetOperator operator) {
        ReplacementDeltaExpansion replacementExpansion = Objects.requireNonNull(this.getReplacement(operator));
        DBSPOperator replacement = this.processLateness(operator.tableName, operator, replacementExpansion.replacement);

        if (replacement == operator) {
            this.replace(operator);
        } else {
            this.map(operator.getOutput(0), replacement.getOutput(0));
        }
    }

    @Override
    public void postorder(DBSPSumOperator operator) {
        // Treat like an identity function
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null) {
            OutputPort bound = this.processSumOrDiff(expanded.replacement);
            if (bound != null)
                this.markBound(operator.outputPort(), bound);
        } else {
            this.noWaterline(operator);
        }
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPAtomicSumOperator operator) {
        // Treat like an identity function (like the Sum operator)
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null) {
            OutputPort bound = this.processSumOrDiff(expanded.replacement);
            if (bound != null)
                this.markBound(operator.outputPort(), bound);
        } else {
            this.noWaterline(operator);
        }
        super.postorder(operator);
    }

    @Override
    public void postorder(DBSPSubtractOperator operator) {
        // Similar to sum
        ReplacementDeltaExpansion expanded = this.getReplacement(operator);
        if (expanded != null) {
            OutputPort bound = this.processSumOrDiff(expanded.replacement);
            if (bound != null)
                this.markBound(operator.outputPort(), bound);
        } else {
            this.noWaterline(operator);
        }
        super.postorder(operator);
    }

    /** Compute an expression which projects a source expression into a subset of
     * its fields.  For example, the source may be v: (i32), while the sourceProjection
     * is (NoWaterline(i64), HasWaterline(i32)).  The destination may be (HasWaterline(i32)).
     * In this case the result will be just (v.0).
     * @param source                  Expression to project.
     * @param sourceProjection        Describes the type of source.
     *                                Source is the projection of some other expression.
     * @param destinationProjection   Projection desired for result.
     *                                The fields of destinationProjection are always
     *                                a subset of the fields in the sourceProjection.
     */
    DBSPExpression project(DBSPExpression source,
                           IMaybeHasWaterline sourceProjection,
                           IMaybeHasWaterline destinationProjection) {
        if (destinationProjection.is(ScalarMaybeHasWaterline.class)) {
            Utilities.enforce(sourceProjection.is(ScalarMaybeHasWaterline.class));
            Utilities.enforce(sourceProjection.mayHaveWaterline() || !destinationProjection.mayHaveWaterline());
            return source;
        } else if (destinationProjection.is(TupleMaybeHasWaterline.class)) {
            Utilities.enforce(sourceProjection.is(TupleMaybeHasWaterline.class));
            TupleMaybeHasWaterline src = sourceProjection.to(TupleMaybeHasWaterline.class);
            TupleMaybeHasWaterline dest = destinationProjection.to(TupleMaybeHasWaterline.class);
            Utilities.enforce(src.size() == dest.size());
            List<DBSPExpression> fields = new ArrayList<>();
            int currentIndex = 0;
            for (int i = 0; i < dest.size(); i++) {
                IMaybeHasWaterline destField = dest.getFieldType(i);
                if (destField.mayHaveWaterline() && isEmptyTuple(destField)) {
                    // The bound of an empty tuple is the empty tuple
                    fields.add(destField.getType().to(DBSPTypeTupleBase.class).makeTuple());
                } else if (destField.mayHaveWaterline()) {
                    final int field = i;
                    Utilities.enforce(src.getFieldType(i).mayHaveWaterline(),
                            () -> "Destination field " + field + " has a waterline but the source field has none: " +
                                    sourceProjection + " -> " + destinationProjection);
                    fields.add(this.project(source.field(currentIndex), src.getFieldType(i), destField));
                }
                if (src.getFieldType(i).mayHaveWaterline()) {
                    currentIndex++;
                }
            }
            if (dest.raw)
                return new DBSPRawTupleExpression(source.getNode(), fields);
            else
                return new DBSPTupleExpression(source.getNode(), fields);
        }
        throw new InternalCompilerError("Not yet handled " + destinationProjection, source.getNode());
    }

    /** Apply MIN pointwise to two expressions */
    static DBSPExpression min(DBSPExpression left, DBSPExpression right) {
        Utilities.enforce(left.getType().sameTypeIgnoringNullability(right.getType()));
        if (left.getType().is(DBSPTypeBaseType.class)) {
            return ExpressionCompiler.makeBinaryExpression(
                    left.getNode(), left.getType(), DBSPOpcode.AGG_MIN, left, right);
        } else if (left.getType().is(DBSPTypeTupleBase.class)) {
            DBSPTypeTupleBase lt = left.getType().to(DBSPTypeTupleBase.class);
            DBSPExpression[] mins = new DBSPExpression[lt.size()];
            for (int i = 0; i < lt.size(); i++) {
                mins[i] = min(left.field(i), right.field(i));
            }
            return lt.makeTuple(mins);
        }
        throw new InternalCompilerError("MIN of expressions of type " + left.getType() + " not yet supported",
                left.getNode());
    }

    /**
     * Create and insert an operator which projects the output of limit.
     *
     * @param limit       The output of this operator is being projected.
     * @param source      Waterline information about the output of limit.
     * @param destination Waterline information for the desired output.
     * @return The operator performing the projection.
     * The operator is inserted in the graph.
     */
    OutputPort project(OutputPort limit, IMaybeHasWaterline source, IMaybeHasWaterline destination) {
        DBSPVariablePath var = this.getLimiterDataOutputType(limit).ref().var();
        DBSPExpression proj = this.project(var.deref(), source, destination);
        return this.createApply(limit, proj.closure(var));
    }

    /** True if {@code type} describes an empty tuple. */
    static boolean isEmptyTuple(IMaybeHasWaterline type) {
        return type.is(TupleMaybeHasWaterline.class) && type.to(TupleMaybeHasWaterline.class).size() == 0;
    }

    /** Create an operator computing the pointwise minimum of bounds that have the same type.
     * The operator is not inserted in the circuit.
     * @param bounds  Bounds to combine. */
    public static OutputPort createMinBound(DBSPCompiler compiler, List<OutputPort> bounds) {
        DBSPType type = bounds.get(0).outputType();
        List<DBSPVariablePath> variables = Linq.map(bounds, b -> type.ref().var());
        List<DBSPExpression> values = Linq.map(variables, DBSPExpression::deref);
        DBSPVariablePath[] vars = variables.toArray(new DBSPVariablePath[0]);
        DBSPClosureExpression min = combineMin(values).closure(vars);
        return createApplyN(compiler, bounds, min);
    }

    /** Given a list of expressions, combine them by applying this.min() to them pairwise */
    public static DBSPExpression combineMin(List<DBSPExpression> inputs) {
        if (inputs.size() == 1)
            return inputs.get(0);

        List<DBSPExpression> pairs = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i += 2) {
            if (i == inputs.size() - 1) {
                pairs.add(inputs.get(i));
            } else {
                DBSPExpression combine = min(inputs.get(i), inputs.get(i + 1));
                pairs.add(combine);
            }
        }
        // Recursive call with ~1/2 the number of elements
        return combineMin(pairs);
    }

    @Nullable
    private OutputPort processSumOrDiff(DBSPSimpleOperator expanded) {
        // Handles sum and subtract operators
        WaterlineExpression monotoneValue = this.expansionWaterlineInformation.get(expanded);
        if (monotoneValue == null || !monotoneValue.mayHaveWaterline()) {
            this.noWaterline(expanded);
            return null;
        }

        // Create a projection for each input
        // Collect input limits
        List<OutputPort> limiters = new ArrayList<>();
        List<IMaybeHasWaterline> mono = new ArrayList<>();
        for (OutputPort input: expanded.inputs) {
            OutputPort limiter = this.bound.get(input);
            if (limiter == null) {
                this.noWaterline(expanded);
                return null;
            }
            limiters.add(limiter);
            WaterlineExpression me = this.expansionWaterlineInformation.get(input);
            mono.add(Objects.requireNonNull(WaterlineAnalysis.getBodyType(Objects.requireNonNull(me))));
        }

        IMaybeHasWaterline out = WaterlineAnalysis.getBodyType(monotoneValue);
        DBSPType outputType = out.getProjectedType();
        Utilities.enforce(outputType != null);

        List<OutputPort> projected = new ArrayList<>();
        for (int i = 0; i < expanded.inputs.size(); i++)
            projected.add(this.project(limiters.get(i), mono.get(i), out));
        OutputPort apply = createMinBound(this.compiler, projected);
        this.addOperator(apply.node());
        this.markBound(expanded.outputPort(), apply);
        return apply;
    }

    @Override
    public void postorder(DBSPViewOperator operator) {
        if (operator.viewName.equals(DBSPCompiler.ERROR_VIEW_NAME)) {
            // Replace the error table input with the sum of the error streams collected so far.
            // WaterlineAnalyzer sorted operators downstream of the error table last, so only views
            // computed from this one come later; a stream added after this point is never summed.
            OutputPort collected;
            if (this.errorStreams.isEmpty()) {
                DBSPExpression empty = DBSPZSetExpression.emptyWithElementType(operator.getOutputZSetElementType());
                DBSPSimpleOperator c = operator.input().kind() == StreamKind.DELTA ?
                        new DBSPIncrementalConstantOperator(operator.getRelNode(), empty) :
                        new DBSPConstantOperator(operator.getRelNode(), empty);
                this.addOperator(c);
                collected = c.outputPort();
            } else if (this.errorStreams.size() > 1) {
                DBSPSumOperator sum = new DBSPSumOperator(operator.getRelNode(), this.errorStreams);
                this.addOperator(sum);
                collected = sum.outputPort();
            } else {
                collected = this.errorStreams.get(0);
            }
            // Error streams carry the errors of each step and the empty constant is a
            // collection; the view keeps the kind the error table gave it.
            StreamKind expected = operator.input().kind();
            if (collected.kind() != expected) {
                DBSPSimpleOperator adapted = expected == StreamKind.DELTA ?
                        new DBSPDifferentiateOperator(operator.getRelNode(), collected) :
                        new DBSPIntegrateOperator(operator.getRelNode(), collected);
                this.addOperator(adapted);
                collected = adapted.outputPort();
            }
            DBSPSimpleOperator newView = operator.withInputs(Linq.list(collected), false)
                    .to(DBSPSimpleOperator.class);
            this.map(operator, newView);
            // No lateness to propagate for error view
            return;
        }

        if (operator.hasLateness()) {
            ReplacementDeltaExpansion expanded = this.getReplacement(operator);
            // Treat like a source operator
            DBSPOperator replacement = this.processLateness(
                    operator.viewName, operator, Objects.requireNonNull(expanded).replacement);
            if (replacement == operator) {
                super.postorder(operator);
            } else {
                this.map(operator.getOutput(0), replacement.getOutput(0));
            }
            return;
        }
        // Treat like an identity function
        this.addBoundsForNonExpandedOperator(operator);
        super.postorder(operator);
    }

    @Contract("_, _ -> fail")
    void failNoWaterline(DBSPSinkOperator operator, int columnIndex) {
        var col = operator.metadata.columns.get(columnIndex);
        throw new CompilationError("Could not infer a waterline for column " +
                operator.viewName.singleQuote() + "." + col.columnName.singleQuote() +
                " which has an 'emit_final' annotation",
                col.getPositionRange());
    }

    @Override
    public void postorder(DBSPSinkOperator operator) {
        int monotoneFieldIndex = operator.metadata.emitFinalColumn;
        if (monotoneFieldIndex >= 0) {
            ReplacementDeltaExpansion expanded = this.getReplacement(operator);
            if (expanded != null) {
                DBSPSimpleOperator operatorFromExpansion = expanded.replacement;
                WaterlineExpression monotone = this.expansionWaterlineInformation.get(operatorFromExpansion);
                if (monotone != null && monotone.mayHaveWaterline()) {
                    OutputPort source = operatorFromExpansion.inputs.get(0);
                    OutputPort boundSource = this.boundOf(operatorFromExpansion, source);

                    ClosureMaybeHasWaterline monoClosure = monotone.getWaterlineType().to(ClosureMaybeHasWaterline.class);
                    IMaybeHasWaterline bodyType = monoClosure.getBodyType();
                    Utilities.enforce(bodyType.mayHaveWaterline());
                    TupleMaybeHasWaterline tuple = bodyType.to(TupleMaybeHasWaterline.class);
                    if (!tuple.getFieldType(monotoneFieldIndex).mayHaveWaterline())
                        this.failNoWaterline(operator, monotoneFieldIndex);
                    int controlFieldIndex = 0;
                    Utilities.enforce(monotoneFieldIndex < tuple.size());
                    for (int i = 0; i < monotoneFieldIndex; i++) {
                        IMaybeHasWaterline field = tuple.getFieldType(i);
                        if (field.mayHaveWaterline())
                            controlFieldIndex++;
                    }

                    DBSPTypeTupleBase dataType = operator.getOutputZSetType().elementType.to(DBSPTypeTupleBase.class);
                    DBSPVariablePath t = dataType.ref().var();
                    DBSPType tsType = dataType.getFieldType(monotoneFieldIndex);
                    DBSPExpression minimum = tsType.to(IsBoundedType.class).getMinValue();

                    // boundSource has a type TupN; extract the field of the column
                    DBSPVariablePath var = boundSource.outputType().ref().var();
                    DBSPExpression upper = var.deref().field(controlFieldIndex);
                    // The bounds have the type of the keys; a waterline is never NULL
                    if (tsType.mayBeNull)
                        upper = upper.some();
                    DBSPExpression makePair = new DBSPRawTupleExpression(
                            DBSPTypeTypedBox.wrapTypedBox(minimum, false),
                            DBSPTypeTypedBox.wrapTypedBox(upper, false));
                    DBSPApplyOperator apply = new DBSPApplyOperator(
                            operator.getRelNode(), makePair.closure(var.asParameter()), boundSource,null);
                    this.addOperator(apply);

                    OutputPort data = this.mapped(operator.input());
                    if (tsType.mayBeNull) {
                        // A row with a NULL value is never late, so it is never final and never
                        // emitted; the window does not need to store it.  The GC for the window
                        // would never remove it, so the state of the window could grow unbounded.
                        DBSPVariablePath row = dataType.ref().var();
                        DBSPExpression notNull = new DBSPIsNullExpression(operator.getNode(),
                                row.deref().field(monotoneFieldIndex)).not();
                        DBSPFilterOperator filter = new DBSPFilterOperator(
                                operator.getRelNode(), notNull.closure(row), data);
                        this.addOperator(filter);
                        data = filter.outputPort();
                    }

                    // Window requires data to be indexed
                    DBSPExpression field = t.deref().field(monotoneFieldIndex);
                    DBSPSimpleOperator ix = new DBSPMapIndexOperator(operator.getRelNode(),
                            new DBSPRawTupleExpression(
                                    field.applyCloneIfNeeded(),
                                    t.deref().applyCloneIfNeeded()).closure(t.asParameter()),
                            new DBSPTypeIndexedZSet(operator.getRelNode(),
                                    field.getType(), dataType),
                            data);
                    this.addOperator(ix);
                    // The upper bound must be exclusive; -infinity lower bound.
                    // The 'emit_final' annotation is the only source code behind this window,
                    // so diagnostics about the window point at the annotation.
                    // A circuit decoded from JSON has properties without positions, so use
                    // the view's own node unless the annotation's position survived.
                    SourcePositionRange emitFinal = operator.metadata.properties == null ?
                            SourcePositionRange.INVALID :
                            operator.metadata.properties.getPropertyKeyPosition(
                                    CreateViewStatement.EMIT_FINAL);
                    CalciteRelNode windowNode = emitFinal.isValid() ?
                            new PositionOnlyRel(emitFinal) :
                            operator.getRelNode();
                    WindowStreams window = this.window(windowNode, true, false, true,
                            ix.outputPort(), apply.outputPort());
                    // GC for window: the waterline delayed
                    TupleMaybeHasWaterline projection = new TupleMaybeHasWaterline(
                            // We project the key of the index node, which is always the first field.
                            Linq.list(new HasWaterline(tsType)), false, false);

                    // The boundSource may have more than 1 field, keep only the one we care about.
                    DBSPTypeTuple monotoneFields = boundSource.outputType().to(DBSPTypeTuple.class);
                    if (monotoneFields.size() > 1) {
                        DBSPVariablePath v = boundSource.outputType().ref().var();
                        DBSPExpression dropFields = new DBSPTupleExpression(
                                v.deref().field(controlFieldIndex).applyCloneIfNeeded());
                        DBSPApplyOperator dropOp = new DBSPApplyOperator(
                                operator.getRelNode(), dropFields.closure(v.asParameter()), boundSource, "");
                        this.addOperator(dropOp);
                        boundSource = dropOp.outputPort();
                    }
                    // GC the state of the window, which integrates the stream it consumes
                    this.createRetainKeys(operator.getRelNode(), window.input(), projection, boundSource);

                    DBSPSimpleOperator deindex = new DBSPDeindexOperator(
                            operator.getRelNode(), operator.getNode(), window.output());
                    this.addOperator(deindex);
                    DBSPSimpleOperator sink = operator.withInputs(Linq.list(deindex.outputPort()), false)
                            .to(DBSPSimpleOperator.class);
                    this.map(operator, sink);
                    return;
                }
            }
            this.failNoWaterline(operator, monotoneFieldIndex);
        }
        super.postorder(operator);
    }
}
