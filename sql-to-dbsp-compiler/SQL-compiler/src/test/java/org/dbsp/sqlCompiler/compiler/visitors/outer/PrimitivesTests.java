package org.dbsp.sqlCompiler.compiler.visitors.outer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import org.dbsp.sqlCompiler.CompilerMain;
import org.dbsp.sqlCompiler.circuit.DBSPCircuit;
import org.dbsp.sqlCompiler.circuit.OutputPort;
import org.dbsp.sqlCompiler.circuit.annotation.CompactName;
import org.dbsp.sqlCompiler.circuit.annotation.OperatorHash;
import org.dbsp.sqlCompiler.circuit.annotation.RegionAnnotation;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateLinearPostprocessOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAntiJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPAtomicSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPChainAggregateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPConcreteAsofJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIndexedTopKOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPIntegrateTraceRetainNValuesOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPDistinctOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinBaseOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPJoinOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPMapIndexOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNegateOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPNestedOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSinkOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSourceMultisetOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSubtractOperator;
import org.dbsp.sqlCompiler.circuit.operator.DBSPSumOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAccumulatorOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAggregateKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPAsofJoinKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPChainAggregateKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPConsolidateOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDelayInputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDelayOutputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPDistinctKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralInputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPIntegralOutputOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPJoinKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPReorderOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPTopKKernelOperator;
import org.dbsp.sqlCompiler.circuit.operator.primitives.DBSPLinearAggregateKernelOperator;
import org.dbsp.sqlCompiler.compiler.CompilerOptions;
import org.dbsp.sqlCompiler.compiler.DBSPCompiler;
import org.dbsp.sqlCompiler.compiler.InputColumnMetadata;
import org.dbsp.sqlCompiler.compiler.ProgramMetadata;
import org.dbsp.sqlCompiler.compiler.TableMetadata;
import org.dbsp.sqlCompiler.compiler.ViewMetadata;
import org.dbsp.sqlCompiler.compiler.backend.Gen2JsonVisitor;
import org.dbsp.sqlCompiler.compiler.backend.JsonDecoder;
import org.dbsp.sqlCompiler.compiler.backend.ToJsonOuterVisitor;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.errors.InternalCompilerError;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.ProgramIdentifier;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteEmptyRel;
import org.dbsp.sqlCompiler.compiler.frontend.calciteObject.CalciteObject;
import org.dbsp.sqlCompiler.compiler.frontend.parser.SqlCreateView;
import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.inner.EquivalenceContext;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerRewriteVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPClosureExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPComparatorExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPRawTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPTupleExpression;
import org.dbsp.sqlCompiler.ir.expression.DBSPVariablePath;
import org.dbsp.sqlCompiler.ir.type.DBSPType;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeStruct;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTuple;
import org.dbsp.sqlCompiler.ir.type.derived.DBSPTypeTupleBase;
import org.dbsp.sqlCompiler.ir.type.primitive.DBSPTypeBool;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeIndexedZSet;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeWeight;
import org.dbsp.sqlCompiler.ir.type.user.DBSPTypeZSet;
import org.dbsp.sqlCompiler.ir.type.user.StreamKind;
import org.dbsp.util.HashString;
import org.dbsp.util.Linq;
import org.dbsp.util.Utilities;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Tests for the operators in the primitives package, and for {@link Gen2Lowering}, which
 * lowers operators to them. */
public class PrimitivesTests extends SqlIoTest {
    static final ProgramIdentifier TABLE = new ProgramIdentifier("T");
    static final DBSPTypeStruct STRUCT = new DBSPTypeStruct(CalciteObject.EMPTY, TABLE, Linq.list(
            new DBSPTypeStruct.Field(CalciteObject.EMPTY, new ProgramIdentifier("x"), 0, DBSPTypeBool.INSTANCE)),
            false);
    static final DBSPTypeZSet ZSET = new DBSPTypeZSet(STRUCT.toTuple());

    /** Table T with one boolean column x. */
    static DBSPSourceMultisetOperator source(StreamKind kind) {
        InputColumnMetadata column = new InputColumnMetadata(CalciteObject.EMPTY, new ProgramIdentifier("x"),
                DBSPTypeBool.INSTANCE, false, null, null, null);
        return new DBSPSourceMultisetOperator(
                CalciteEmptyRel.INSTANCE, CalciteObject.EMPTY, ZSET, STRUCT,
                new TableMetadata(TABLE, Linq.list(column), new ArrayList<>(), null, false, false, null),
                TABLE, kind, null);
    }

    /** The integral of table T as a cycle: sum = T + z^-1(sum), and a view V reads sum. */
    static DBSPCircuit delayCircuit() {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), false);
        var source = source(StreamKind.COLLECTION);
        circuit.addOperator(source);
        var delayOutput = new DBSPDelayOutputOperator(CalciteEmptyRel.INSTANCE, null, ZSET, StreamKind.COLLECTION);
        circuit.addOperator(delayOutput);
        var sum = new DBSPSumOperator(CalciteEmptyRel.INSTANCE, source.outputPort(), delayOutput.outputPort());
        circuit.addOperator(sum);
        circuit.addOperator(new DBSPDelayInputOperator(CalciteEmptyRel.INSTANCE, sum.outputPort(), delayOutput));
        ProgramIdentifier view = new ProgramIdentifier("V");
        ViewMetadata viewMeta = new ViewMetadata(view, new ArrayList<>(), SqlCreateView.ViewKind.STANDARD,
                -1, false, false, null);
        circuit.addOperator(new DBSPSinkOperator(
                CalciteEmptyRel.INSTANCE, view, "V", STRUCT, viewMeta, sum.outputPort()));
        return circuit;
    }

    /** The changes of table T accumulated; output 'port' of the accumulator feeds a split integral. */
    static DBSPCircuit accumulatorCircuit(int port) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var source = source(StreamKind.DELTA);
        circuit.addOperator(source);
        var integralOutput = new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, ZSET);
        circuit.addOperator(integralOutput);
        var accumulator = new DBSPAccumulatorOperator(CalciteEmptyRel.INSTANCE, source.outputPort());
        circuit.addOperator(accumulator);
        circuit.addOperator(new DBSPIntegralInputOperator(
                CalciteEmptyRel.INSTANCE, accumulator.getOutput(port), integralOutput));
        return circuit;
    }

    /** The init function of a chain aggregate over rows of one boolean: the value of the row. */
    static DBSPClosureExpression chainInit(DBSPTypeIndexedZSet type) {
        var row = new DBSPVariablePath(type.elementType.ref());
        var weight = new DBSPVariablePath(DBSPTypeWeight.INSTANCE);
        return new DBSPTupleExpression(row.deref().field(0)).closure(row, weight);
    }

    /** The step function of a chain aggregate over rows of one boolean: the stored value if
     * 'keep', else the new row. */
    static DBSPClosureExpression chainStep(boolean keep, DBSPTypeIndexedZSet type) {
        var stored = new DBSPVariablePath(type.elementType);
        var next = new DBSPVariablePath(type.elementType.ref());
        var nextWeight = new DBSPVariablePath(DBSPTypeWeight.INSTANCE);
        DBSPExpression result = keep ? stored.field(0) : next.deref().field(0);
        return new DBSPTupleExpression(result).closure(stored, next, nextWeight);
    }

    /** A chain aggregate kernel over rows of one boolean, with the functions above. */
    static DBSPChainAggregateKernelOperator kernel(
            boolean keep, DBSPTypeIndexedZSet type, OutputPort delta, OutputPort previous) {
        return new DBSPChainAggregateKernelOperator(
                CalciteEmptyRel.INSTANCE, chainInit(type), chainStep(keep, type), type, delta, previous);
    }

    /** Adds the changes of table T indexed by its column to 'circuit'. */
    static DBSPMapIndexOperator indexedChanges(DBSPCircuit circuit) {
        return indexedTable(circuit, StreamKind.DELTA);
    }

    /** Adds table T, whose stream kind is 'kind', indexed by its column to 'circuit'. */
    static DBSPMapIndexOperator indexedTable(DBSPCircuit circuit, StreamKind kind) {
        var source = source(kind);
        circuit.addOperator(source);
        var row = new DBSPVariablePath(ZSET.elementType.ref());
        DBSPClosureExpression byColumn = new DBSPRawTupleExpression(
                new DBSPTupleExpression(row.deref().field(0)),
                new DBSPTupleExpression(row.deref().field(0))).closure(row);
        var indexed = new DBSPMapIndexOperator(CalciteEmptyRel.INSTANCE, byColumn, source.outputPort());
        circuit.addOperator(indexed);
        return indexed;
    }

    /** Two expansions that read table T indexed by its column.  Each one accumulates the changes,
     * integrates them with a split integral, and runs a kernel with its own step function on
     * the changes and the integral.  If 'mirrored', the output half of the integral of the
     * second expansion precedes the one of the first expansion. */
    static DBSPCircuit twoExpansions(boolean mirrored) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var indexed = indexedChanges(circuit);
        DBSPTypeIndexedZSet type = indexed.getOutputIndexedZSetType();
        List<DBSPIntegralOutputOperator> integrals = Linq.list(
                new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, type),
                new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, type));
        circuit.addOperator(integrals.get(mirrored ? 1 : 0));
        circuit.addOperator(integrals.get(mirrored ? 0 : 1));
        for (int i = 0; i < 2; i++) {
            DBSPIntegralOutputOperator integral = integrals.get(i);
            var accumulator = new DBSPAccumulatorOperator(CalciteEmptyRel.INSTANCE, indexed.outputPort());
            circuit.addOperator(accumulator);
            circuit.addOperator(new DBSPIntegralInputOperator(
                    CalciteEmptyRel.INSTANCE, accumulator.getOutput(0), integral));
            circuit.addOperator(kernel(i == 0, type, accumulator.getOutput(1), integral.outputPort()));
        }
        return circuit;
    }

    /** Two split delays of table T, each read by its own view.  If 'mirrored', the output half
     * of the second delay precedes the one of the first delay. */
    static DBSPCircuit twoDelays(boolean mirrored) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), false);
        var source = source(StreamKind.COLLECTION);
        circuit.addOperator(source);
        List<DBSPDelayOutputOperator> outputs = Linq.list(
                new DBSPDelayOutputOperator(CalciteEmptyRel.INSTANCE, null, ZSET, StreamKind.COLLECTION),
                new DBSPDelayOutputOperator(CalciteEmptyRel.INSTANCE, null, ZSET, StreamKind.COLLECTION));
        circuit.addOperator(outputs.get(mirrored ? 1 : 0));
        circuit.addOperator(outputs.get(mirrored ? 0 : 1));
        for (int i = 0; i < 2; i++) {
            DBSPDelayOutputOperator output = outputs.get(i);
            circuit.addOperator(new DBSPDelayInputOperator(CalciteEmptyRel.INSTANCE, source.outputPort(), output));
            ProgramIdentifier view = new ProgramIdentifier("V" + i);
            ViewMetadata viewMeta = new ViewMetadata(view, new ArrayList<>(), SqlCreateView.ViewKind.STANDARD,
                    -1, false, false, null);
            circuit.addOperator(new DBSPSinkOperator(
                    CalciteEmptyRel.INSTANCE, view, "V" + i, STRUCT, viewMeta, output.outputPort()));
        }
        return circuit;
    }

    /** A chain aggregate of table T indexed by its column; the stream kind of T is 'kind'. */
    static DBSPCircuit chainAggregateCircuit(StreamKind kind) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), kind == StreamKind.DELTA);
        var indexed = indexedTable(circuit, kind);
        DBSPTypeIndexedZSet type = indexed.getOutputIndexedZSetType();
        circuit.addOperator(new DBSPChainAggregateOperator(CalciteEmptyRel.INSTANCE,
                chainInit(type), chainStep(false, type), type, indexed.outputPort()));
        return circuit;
    }

    /** An atomic sum of table T alone, whose stream kind is 'kind'. */
    static DBSPCircuit atomicSumCircuit(StreamKind kind) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var source = source(kind);
        circuit.addOperator(source);
        circuit.addOperator(new DBSPAtomicSumOperator(CalciteEmptyRel.INSTANCE, source.outputPort()));
        return circuit;
    }

    static <T> List<T> all(DBSPCircuit circuit, Class<T> clazz) {
        return Linq.map(Linq.where(circuit.allOperators, o -> o.is(clazz)), o -> o.to(clazz));
    }

    static <T> T single(DBSPCircuit circuit, Class<T> clazz) {
        List<T> found = all(circuit, clazz);
        Assert.assertEquals(1, found.size());
        return found.get(0);
    }

    static DBSPCircuit jsonRoundTrip(DBSPCompiler compiler, DBSPCircuit circuit) throws JsonProcessingException {
        ToJsonOuterVisitor visitor = ToJsonOuterVisitor.create(compiler, 1);
        visitor.apply(circuit);
        JsonNode parsed = Utilities.deterministicObjectMapper().readTree(visitor.getJsonString());
        JsonDecoder decoder = new JsonDecoder(compiler.sqlToRelCompiler.typeFactory);
        return decoder.decodeOuter(parsed, DBSPCircuit.class);
    }

    @Test
    public void cloneRelinksDelayInput() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = delayCircuit();
        DBSPDelayOutputOperator original = single(circuit, DBSPDelayOutputOperator.class);
        // Force a copy of every operator
        DBSPCircuit result = new CircuitCloneVisitor(compiler, true).apply(circuit);
        DBSPDelayOutputOperator output = single(result, DBSPDelayOutputOperator.class);
        Assert.assertNotSame(original, output);
        Assert.assertSame(output, single(result, DBSPDelayInputOperator.class).output);
    }

    @Test
    public void jsonKeepsDelayLink() throws JsonProcessingException {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit decoded = jsonRoundTrip(compiler, delayCircuit());
        DBSPOperator output = single(decoded, DBSPDelayOutputOperator.class);
        Assert.assertSame(output, single(decoded, DBSPDelayInputOperator.class).output);
    }

    @Test
    public void delayCarriesWaterline() {
        DBSPType scalar = new DBSPTypeTuple(DBSPTypeBool.INSTANCE);
        var output = new DBSPDelayOutputOperator(CalciteEmptyRel.INSTANCE, null, scalar, StreamKind.WATERLINE);
        var input = new DBSPDelayInputOperator(CalciteEmptyRel.INSTANCE, output.outputPort(), output);
        Assert.assertEquals(StreamKind.WATERLINE, input.outputKind(0));
    }

    /** Table T joined with itself by a join kernel.  If 'deltaOnRight', the right input is the
     * snapshot of the changes and the left input the integral before the step; else the left
     * input is the snapshot of the changes and the right input the integral after the step.
     * If 'twoDeltas', both inputs are the snapshot of the changes. */
    static DBSPCircuit joinKernelCircuit(boolean deltaOnRight, boolean twoDeltas) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var indexed = indexedChanges(circuit);
        DBSPTypeIndexedZSet type = indexed.getOutputIndexedZSetType();
        var accumulator = new DBSPAccumulatorOperator(CalciteEmptyRel.INSTANCE, indexed.outputPort());
        circuit.addOperator(accumulator);
        var before = new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, type);
        circuit.addOperator(before);
        var after = new DBSPIntegralInputOperator(CalciteEmptyRel.INSTANCE, accumulator.getOutput(0), before);
        circuit.addOperator(after);
        OutputPort changes = accumulator.getOutput(1);
        OutputPort integral = deltaOnRight ? before.outputPort() : after.outputPort();
        OutputPort collection = twoDeltas ? changes : integral;
        var key = new DBSPVariablePath(type.keyType.ref());
        var left = new DBSPVariablePath(type.elementType.ref());
        var right = new DBSPVariablePath(type.elementType.ref());
        DBSPClosureExpression function = new DBSPTupleExpression(left.deref().field(0)).closure(key, left, right);
        circuit.addOperator(new DBSPJoinKernelOperator(CalciteEmptyRel.INSTANCE, function, ZSET,
                deltaOnRight ? collection : changes, deltaOnRight ? changes : collection));
        return circuit;
    }

    @Test
    public void joinKernelReadsChangesOnEitherSide() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        new ValidateStreamKinds(compiler).apply(joinKernelCircuit(false, false));
        new ValidateStreamKinds(compiler).apply(joinKernelCircuit(true, false));
        Assert.assertThrows(InternalCompilerError.class,
                () -> new ValidateStreamKinds(compiler).apply(joinKernelCircuit(false, true)));
    }

    /** A distinct kernel over the changes of table T and the integral of T before the step.
     * If 'swapped', the integral is input 0 and the changes are input 1. */
    static DBSPCircuit distinctKernelCircuit(boolean swapped) {
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var source = source(StreamKind.DELTA);
        circuit.addOperator(source);
        var accumulator = new DBSPAccumulatorOperator(CalciteEmptyRel.INSTANCE, source.outputPort());
        circuit.addOperator(accumulator);
        var before = new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, ZSET);
        circuit.addOperator(before);
        circuit.addOperator(new DBSPIntegralInputOperator(CalciteEmptyRel.INSTANCE, accumulator.getOutput(0), before));
        OutputPort changes = accumulator.getOutput(1);
        circuit.addOperator(new DBSPDistinctKernelOperator(CalciteEmptyRel.INSTANCE,
                swapped ? before.outputPort() : changes, swapped ? changes : before.outputPort()));
        return circuit;
    }

    @Test
    public void distinctKernelReadsChangesThenIntegral() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        new ValidateStreamKinds(compiler).apply(distinctKernelCircuit(false));
        Assert.assertThrows(InternalCompilerError.class,
                () -> new ValidateStreamKinds(compiler).apply(distinctKernelCircuit(true)));
    }

    /** A distinct and a join of table T, indexed by its column, with itself: the lowering gives
     * each of the three inputs an accumulator and an integral of the same stream, and CSE keeps
     * one accumulator and one integral. */
    @Test
    public void distinctAndJoinShareIntegral() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var indexed = indexedChanges(circuit);
        DBSPTypeIndexedZSet type = indexed.getOutputIndexedZSetType();
        circuit.addOperator(new DBSPDistinctOperator(CalciteEmptyRel.INSTANCE, indexed.outputPort()));
        var key = new DBSPVariablePath(type.keyType.ref());
        var left = new DBSPVariablePath(type.elementType.ref());
        var right = new DBSPVariablePath(type.elementType.ref());
        DBSPClosureExpression function = new DBSPTupleExpression(left.deref().field(0)).closure(key, left, right);
        circuit.addOperator(new DBSPJoinOperator(CalciteEmptyRel.INSTANCE, ZSET, function,
                indexed.outputPort(), indexed.outputPort(), false));
        DBSPCircuit lowered = new LowerToPrimitives(compiler).apply(circuit);
        Assert.assertEquals(3, all(lowered, DBSPAccumulatorOperator.class).size());
        DBSPCircuit shared = new CSE(compiler).apply(lowered);
        new ValidateStreamKinds(compiler).apply(shared);
        DBSPAccumulatorOperator accumulator = single(shared, DBSPAccumulatorOperator.class);
        DBSPIntegralInputOperator integral = single(shared, DBSPIntegralInputOperator.class);
        Assert.assertSame(integral.output, single(shared, DBSPIntegralOutputOperator.class));
        DBSPDistinctKernelOperator distinct = single(shared, DBSPDistinctKernelOperator.class);
        Assert.assertEquals(accumulator.getOutput(1), distinct.left());
        Assert.assertEquals(integral.output.outputPort(), distinct.right());
        Assert.assertEquals(2, all(shared, DBSPJoinKernelOperator.class).size());
    }

    /** An accumulator and the two halves of an integral without consumers are dead. */
    @Test
    public void deadCodeRemovesUnusedPrimitives() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = new DBSPCircuit(new ProgramMetadata(), true);
        var source = source(StreamKind.DELTA);
        circuit.addOperator(source);
        var accumulator = new DBSPAccumulatorOperator(CalciteEmptyRel.INSTANCE, source.outputPort());
        circuit.addOperator(accumulator);
        var before = new DBSPIntegralOutputOperator(CalciteEmptyRel.INSTANCE, ZSET);
        circuit.addOperator(before);
        circuit.addOperator(new DBSPIntegralInputOperator(CalciteEmptyRel.INSTANCE, accumulator.getOutput(0), before));
        DBSPCircuit result = new DeadCode(compiler, true).apply(circuit);
        Assert.assertEquals(1, result.allOperators.size());
        single(result, DBSPSourceMultisetOperator.class);
    }

    @Test
    public void integralInputRejectsSnapshot() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = accumulatorCircuit(1);
        Assert.assertThrows(InternalCompilerError.class, () -> new ValidateStreamKinds(compiler).apply(circuit));
    }

    @Test
    public void cseSharesSplitIntegrals() {
        for (boolean mirrored : new boolean[] { false, true }) {
            DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
            DBSPCircuit result = new CSE(compiler).apply(twoExpansions(mirrored));
            new ValidateStreamKinds(compiler).apply(result);
            single(result, DBSPAccumulatorOperator.class);
            DBSPIntegralOutputOperator integral = single(result, DBSPIntegralOutputOperator.class);
            Assert.assertSame(integral, single(result, DBSPIntegralInputOperator.class).output);
            List<DBSPChainAggregateKernelOperator> kernels = all(result, DBSPChainAggregateKernelOperator.class);
            Assert.assertEquals(2, kernels.size());
            for (DBSPChainAggregateKernelOperator kernel : kernels) {
                Assert.assertSame(integral, kernel.right().node());
                Assert.assertTrue(result.allOperators.indexOf(integral) < result.allOperators.indexOf(kernel));
            }
        }
    }

    /** CSE merges two delays of the same stream: the input halves, then their output halves,
     * which both views then read. */
    @Test
    public void cseSharesSplitDelays() {
        for (boolean mirrored : new boolean[] { false, true }) {
            DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
            DBSPCircuit result = new CSE(compiler).apply(twoDelays(mirrored));
            new ValidateStreamKinds(compiler).apply(result);
            DBSPDelayOutputOperator output = single(result, DBSPDelayOutputOperator.class);
            Assert.assertSame(output, single(result, DBSPDelayInputOperator.class).output);
            List<DBSPSinkOperator> sinks = all(result, DBSPSinkOperator.class);
            Assert.assertEquals(2, sinks.size());
            for (DBSPSinkOperator sink : sinks)
                Assert.assertSame(output, sink.input().node());
        }
    }

    /** The lowering replaces a chain aggregate of a stream of changes, and keeps one of a
     * collection. */
    @Test
    public void chainAggregateOfCollectionIsNotLowered() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit lowered = new LowerToPrimitives(compiler).apply(chainAggregateCircuit(StreamKind.DELTA));
        Assert.assertTrue(all(lowered, DBSPChainAggregateOperator.class).isEmpty());
        single(lowered, DBSPChainAggregateKernelOperator.class);
        DBSPCircuit kept = new LowerToPrimitives(compiler).apply(chainAggregateCircuit(StreamKind.COLLECTION));
        single(kept, DBSPChainAggregateOperator.class);
        Assert.assertTrue(all(kept, DBSPChainAggregateKernelOperator.class).isEmpty());
    }

    /** The lowering of an atomic sum of one stream of changes adds no Sum: the accumulator reads
     * the stream.  The lowering keeps an atomic sum of a collection. */
    @Test
    public void atomicSumOfOneStreamHasNoSum() {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit lowered = new LowerToPrimitives(compiler).apply(atomicSumCircuit(StreamKind.DELTA));
        new ValidateStreamKinds(compiler).apply(lowered);
        Assert.assertTrue(all(lowered, DBSPAtomicSumOperator.class).isEmpty());
        Assert.assertTrue(all(lowered, DBSPSumOperator.class).isEmpty());
        DBSPAccumulatorOperator accumulator = single(lowered, DBSPAccumulatorOperator.class);
        Assert.assertTrue(accumulator.inputs.get(0).node().is(DBSPSourceMultisetOperator.class));
        Assert.assertEquals(accumulator.getOutput(1), single(lowered, DBSPConsolidateOperator.class).input());
        DBSPCircuit kept = new LowerToPrimitives(compiler).apply(atomicSumCircuit(StreamKind.COLLECTION));
        single(kept, DBSPAtomicSumOperator.class);
    }

    @Test
    public void dataflowJsonWithAccumulator() throws JsonProcessingException {
        DBSPCompiler compiler = new DBSPCompiler(new CompilerOptions());
        DBSPCircuit circuit = new CompactNames(compiler).apply(accumulatorCircuit(0));
        // The dataflow lists the persistent id of every operator
        for (DBSPOperator operator : circuit.allOperators)
            operator.addAnnotation(new OperatorHash(new HashString("h" + operator.id), true), DBSPOperator.class);
        StringBuilder builder = new StringBuilder();
        compiler.getDataflow(builder, circuit);
        JsonNode parsed = Utilities.deterministicObjectMapper().readTree(builder.toString());
        String name = single(circuit, DBSPAccumulatorOperator.class).getCompactName();
        Assert.assertEquals(DBSPAccumulatorOperator.OPERATION,
                parsed.get("mir").get(name).get("operation").asText());
    }

    /** A compiler for the Gen-2 engine. */
    DBSPCompiler gen2Compiler(String sql) {
        CompilerOptions options = this.testOptions();
        options.ioOptions.gen2 = true;
        options.languageOptions.incrementalize = true;
        options.ioOptions.checkSerialization = true;
        DBSPCompiler compiler = new DBSPCompiler(options);
        compiler.submitStatementsForCompilation(sql);
        return compiler;
    }

    static DBSPCircuit finalCircuit(DBSPCompiler compiler) {
        DBSPCircuit circuit = compiler.getFinalCircuit(false);
        Assert.assertNotNull(circuit);
        return circuit;
    }

    /** The circuit that the Gen-2 engine runs: the final circuit, lowered as the Gen-2 backend
     * lowers it.  Fails if the lowered circuit does not survive a round trip through JSON. */
    static DBSPCircuit lowered(DBSPCompiler compiler) {
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(finalCircuit(compiler));
        new TestSerialize(compiler).apply(circuit);
        return circuit;
    }

    DBSPCircuit gen2Circuit(String sql) {
        return lowered(this.gen2Compiler(sql));
    }

    static String hash(DBSPOperator operator) {
        return Objects.requireNonNull(OperatorHash.getHash(operator, true)).toString();
    }

    /** The JSON that the Gen-2 engine reads for 'circuit'. */
    static JsonNode gen2Json(DBSPCompiler compiler, DBSPCircuit circuit) throws JsonProcessingException {
        Gen2JsonVisitor visitor = Gen2JsonVisitor.create(compiler, 1);
        visitor.apply(circuit);
        return Utilities.deterministicObjectMapper().readTree(visitor.getJsonString());
    }

    /** The JSON for the Gen-2 engine writes each split integral as one integral node, in the
     * place of its output half: it reads the spine of the output accumulator, which comes later,
     * and the kernel reads the integral before the step. */
    @Test
    public void gen2JsonFusesSplitIntegrals() throws JsonProcessingException {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT) WITH ('append_only' = 'true');
                CREATE VIEW mn AS SELECT k, MIN(v) FROM t GROUP BY k;
                CREATE VIEW mx AS SELECT k, MAX(v) FROM t GROUP BY k;""");
        DBSPCircuit circuit = lowered(compiler);
        JsonNode json = gen2Json(compiler, circuit);
        Map<Long, String> classes = new HashMap<>();
        Map<Long, Integer> positions = new HashMap<>();
        int position = 0;
        for (JsonNode operator: json.get("allOperators")) {
            classes.put(operator.get("id").asLong(), operator.get("class").asText());
            positions.put(operator.get("id").asLong(), position++);
        }
        Assert.assertFalse(classes.containsValue(DBSPIntegralInputOperator.class.getSimpleName()));
        Assert.assertFalse(classes.containsValue(DBSPIntegralOutputOperator.class.getSimpleName()));
        Set<Long> integrals = new HashSet<>();
        for (JsonNode operator: json.get("allOperators")) {
            if (!operator.get("class").asText().equals(Gen2JsonVisitor.INTEGRAL))
                continue;
            long id = operator.get("id").asLong();
            integrals.add(id);
            JsonNode input = operator.get("inputs").get(0);
            long spine = input.get("operator").get("node").asLong();
            Assert.assertEquals(DBSPAccumulatorOperator.class.getSimpleName(), classes.get(spine));
            Assert.assertEquals(0, input.get("outputNumber").asInt());
            // The back edge: the accumulator comes after the integral
            Assert.assertTrue(positions.get(spine) > positions.get(id));
        }
        // The output halves keep their ids
        Assert.assertEquals(Set.copyOf(Linq.map(all(circuit, DBSPIntegralOutputOperator.class),
                DBSPOperator::getId)), integrals);
        for (JsonNode operator: json.get("allOperators")) {
            if (!operator.get("class").asText().equals(DBSPChainAggregateKernelOperator.class.getSimpleName()))
                continue;
            JsonNode previous = operator.get("inputs").get(1);
            Assert.assertTrue(integrals.contains(previous.get("operator").get("node").asLong()));
            Assert.assertEquals(0, previous.get("outputNumber").asInt());
        }
    }

    /** Two chain aggregates of one append-only table share the accumulator of their input. */
    @Test
    public void chainAggregatesShareInput() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT, v INT) WITH ('append_only' = 'true');
                CREATE VIEW mn AS SELECT k, MIN(v) FROM t GROUP BY k;
                CREATE VIEW mx AS SELECT k, MAX(v) FROM t GROUP BY k;""");
        Assert.assertTrue(all(circuit, DBSPChainAggregateOperator.class).isEmpty());
        List<DBSPChainAggregateKernelOperator> kernels = all(circuit, DBSPChainAggregateKernelOperator.class);
        Assert.assertEquals(2, kernels.size());
        // One accumulator of the input and one of each output
        Assert.assertEquals(3, all(circuit, DBSPAccumulatorOperator.class).size());
        Assert.assertSame(kernels.get(0).left().node(), kernels.get(1).left().node());
        Assert.assertEquals(2, all(circuit, DBSPIntegralOutputOperator.class).size());
        for (DBSPIntegralInputOperator input : all(circuit, DBSPIntegralInputOperator.class))
            Assert.assertEquals(hash(input.output), hash(input));
        // As in dbsp, the integral of the output is named after the chain aggregate
        for (DBSPChainAggregateKernelOperator kernel : kernels)
            Assert.assertEquals(hash(kernel) + ".accintegral", hash(kernel.right().node()));
        Set<String> names = new HashSet<>();
        for (DBSPOperator operator : circuit.allOperators) {
            Assert.assertEquals(1, operator.annotations.get(CompactName.class).size());
            Assert.assertTrue(names.add(Objects.requireNonNull(CompactName.getCompactName(operator))));
        }
    }

    static void assertReads(OutputPort input, Class<? extends DBSPOperator> clazz, int port) {
        Assert.assertTrue(input.node().is(clazz));
        Assert.assertEquals(port, input.port());
    }

    /** Two joins that read the index of table a. */
    static final String JOINS = """
                CREATE TABLE a(k INT, x INT);
                CREATE TABLE b(k INT, y INT);
                CREATE TABLE c(k INT, z INT);
                CREATE VIEW ab AS SELECT a.k, x, y FROM a JOIN b ON a.k = b.k;
                CREATE VIEW ac AS SELECT a.k, x, z FROM a JOIN c ON a.k = c.k;""";

    /** Both joins read the index of table a, so CSE shares the accumulator and the integral of
     * that index: each table has one accumulator and the two halves of one integral. */
    @Test
    public void joinsShareIntegrals() {
        DBSPCircuit circuit = this.gen2Circuit(JOINS);
        Assert.assertTrue(all(circuit, DBSPJoinOperator.class).isEmpty());
        Assert.assertEquals(3, all(circuit, DBSPAccumulatorOperator.class).size());
        Assert.assertEquals(3, all(circuit, DBSPIntegralInputOperator.class).size());
        Assert.assertEquals(3, all(circuit, DBSPIntegralOutputOperator.class).size());
        List<DBSPJoinKernelOperator> kernels = all(circuit, DBSPJoinKernelOperator.class);
        Assert.assertEquals(4, kernels.size());
        for (DBSPJoinKernelOperator kernel : kernels) {
            if (hash(kernel).endsWith(".dl-r")) {
                // The changes of the left side, the right side after the step
                assertReads(kernel.left(), DBSPAccumulatorOperator.class, 1);
                assertReads(kernel.right(), DBSPIntegralInputOperator.class, 0);
            } else {
                // The left side before the step, the changes of the right side
                Assert.assertTrue(hash(kernel).endsWith(".l-dr"));
                assertReads(kernel.left(), DBSPIntegralOutputOperator.class, 0);
                assertReads(kernel.right(), DBSPAccumulatorOperator.class, 1);
            }
        }
    }

    /** A self-join reads one stream on both sides.  The two accumulators and the two integrals
     * have the same persistent ids, and CSE merges them. */
    @Test
    public void selfJoinSharesAccumulatorAndIntegral() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE a(k INT, x INT);
                CREATE VIEW aa AS SELECT a1.k, a1.x, a2.x AS y FROM a AS a1 JOIN a AS a2 ON a1.k = a2.k;""");
        DBSPAccumulatorOperator accumulator = single(circuit, DBSPAccumulatorOperator.class);
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        Assert.assertSame(integral.output, single(circuit, DBSPIntegralOutputOperator.class));
        List<DBSPJoinKernelOperator> kernels = all(circuit, DBSPJoinKernelOperator.class);
        Assert.assertEquals(2, kernels.size());
        for (DBSPJoinKernelOperator kernel : kernels)
            for (OutputPort input : kernel.inputs)
                Assert.assertTrue(input.node() == accumulator
                        || input.node() == integral || input.node() == integral.output);
    }

    /** A DISTINCT becomes an accumulator and the two halves of the integral of its input, and a
     * kernel that reads the changes of the input and the input before the step. */
    @Test
    public void distinctBecomesKernel() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(x INT);
                CREATE VIEW v AS SELECT DISTINCT x FROM t;""");
        Assert.assertTrue(all(circuit, DBSPDistinctOperator.class).isEmpty());
        DBSPDistinctKernelOperator kernel = single(circuit, DBSPDistinctKernelOperator.class);
        DBSPAccumulatorOperator accumulator = single(circuit, DBSPAccumulatorOperator.class);
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(accumulator.getOutput(1), kernel.left());
        Assert.assertEquals(integral.output.outputPort(), kernel.right());
        Assert.assertEquals(accumulator.getOutput(0), integral.input());
        // As in dbsp, the integral is named after the input of the distinct
        String input = hash(accumulator.inputs.get(0).node());
        Assert.assertEquals(input + ".shard_accintegral", hash(integral));
        Assert.assertEquals(input + ".shard_accintegral", hash(integral.output));
    }

    /** A non-linear aggregate becomes a kernel that reads the changes of the input, the integral
     * of the input after the step, and the integral of the output before the step.  An
     * accumulator feeds the output of the kernel to the integral of the output.  The kernel
     * keeps the list of aggregates of the aggregate. */
    @Test
    public void aggregateBecomesKernel() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW a AS SELECT k, ARRAY_AGG(v) FROM t GROUP BY k;""");
        Assert.assertTrue(all(circuit, DBSPAggregateOperator.class).isEmpty());
        DBSPAggregateKernelOperator kernel = single(circuit, DBSPAggregateKernelOperator.class);
        Assert.assertNotNull(kernel.aggregateList);
        OutputPort changes = kernel.inputs.get(0);
        OutputPort after = kernel.inputs.get(1);
        OutputPort before = kernel.inputs.get(2);
        assertReads(changes, DBSPAccumulatorOperator.class, 1);
        assertReads(after, DBSPIntegralInputOperator.class, 0);
        assertReads(before, DBSPIntegralOutputOperator.class, 0);
        DBSPIntegralInputOperator input = after.node().to(DBSPIntegralInputOperator.class);
        Assert.assertEquals(changes.node().getOutput(0), input.input());
        List<DBSPIntegralInputOperator> integrals = all(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(2, integrals.size());
        DBSPIntegralInputOperator output = Linq.where(integrals, integral -> integral.output == before.node()).get(0);
        assertReads(output.input(), DBSPAccumulatorOperator.class, 0);
        Assert.assertEquals(kernel.outputPort(), output.input().node().inputs.get(0));
        // As in dbsp, the integral of the input is named after the input, and the integral of
        // the output after the aggregate
        String source = hash(changes.node().inputs.get(0).node());
        Assert.assertEquals(source + ".shard_accintegral", hash(input));
        Assert.assertEquals(hash(kernel) + ".integral", hash(output));
        Assert.assertEquals(hash(kernel) + ".integral", hash(output.output));
    }

    /** An aggregate and a join that reads its output share the two halves of the integral of
     * that output: the kernel of the aggregate reads the output half, and a kernel of the join
     * reads the input half.  The kernel of a MAX has a function. */
    @Test
    public void aggregateAndJoinShareIntegral() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT NOT NULL, v INT NOT NULL);
                CREATE TABLE b(k INT NOT NULL, z INT NOT NULL);
                CREATE VIEW j AS SELECT a.k, a.m, b.z
                FROM b JOIN (SELECT k, MAX(v) AS m FROM t GROUP BY k) a ON a.k = b.k;""");
        DBSPAggregateKernelOperator aggregate = single(circuit, DBSPAggregateKernelOperator.class);
        Assert.assertNull(aggregate.aggregateList);
        DBSPOperator before = aggregate.inputs.get(2).node();
        // The integrals of the input of the aggregate, of its output, and of the table b
        List<DBSPIntegralInputOperator> integrals = all(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(3, integrals.size());
        List<DBSPIntegralInputOperator> shared = Linq.where(integrals, integral -> integral.output == before);
        Assert.assertEquals(1, shared.size());
        OutputPort after = shared.get(0).outputPort();
        List<DBSPJoinKernelOperator> kernels = all(circuit, DBSPJoinKernelOperator.class);
        Assert.assertEquals(1, Linq.where(kernels, kernel -> kernel.inputs.contains(after)).size());
        // As in dbsp, the shared integral keeps the name that the aggregate gives it
        Assert.assertEquals(hash(aggregate) + ".integral", hash(shared.get(0)));
    }

    /** A linear aggregate becomes a kernel that reads the changes of the input and the integral
     * of the sums before the step.  An accumulator feeds output 0 of the kernel to that
     * integral, the only integral of the circuit; the view reads output 1 of the kernel. */
    @Test
    public void linearAggregateBecomesKernel() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW s AS SELECT k, SUM(v), COUNT(*) FROM t GROUP BY k;""");
        Assert.assertTrue(all(circuit, DBSPAggregateLinearPostprocessOperator.class).isEmpty());
        DBSPLinearAggregateKernelOperator kernel = single(circuit, DBSPLinearAggregateKernelOperator.class);
        assertReads(kernel.inputs.get(0), DBSPAccumulatorOperator.class, 1);
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(integral.output.outputPort(), kernel.inputs.get(1));
        assertReads(integral.input(), DBSPAccumulatorOperator.class, 0);
        DBSPOperator sums = integral.input().node();
        Assert.assertEquals(kernel.getOutput(0), sums.inputs.get(0));
        int readers = 0;
        for (DBSPOperator operator : circuit.allOperators) {
            if (operator == sums)
                continue;
            Assert.assertFalse(operator.inputs.contains(kernel.getOutput(0)));
            if (operator.inputs.contains(kernel.getOutput(1)))
                readers++;
        }
        Assert.assertEquals(1, readers);
        // The integral is named after the stream of the sums
        Assert.assertEquals(hash(kernel) + "-weighted.shard_accintegral", hash(integral));
        Assert.assertEquals(hash(kernel) + "-weighted.shard_accintegral", hash(integral.output));
    }

    /** A circuit rewriter applies its transform to the list of aggregates of the kernel of an
     * aggregate, to the two functions of the kernel of a linear aggregate, and to the comparator
     * of a Reorder and the fields of the kernel of a top-k. */
    @Test
    public void rewriterTransformsKernels() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW a AS SELECT k, ARRAY_AGG(v) FROM t GROUP BY k;
                CREATE VIEW s AS SELECT k, SUM(v) FROM t GROUP BY k;
                CREATE VIEW o AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 3);""");
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(finalCircuit(compiler));
        // A transform that builds every expression again
        InnerRewriteVisitor rebuild = new InnerRewriteVisitor(compiler, true) {};
        DBSPCircuit rewritten = rebuild.circuitRewriter(false).apply(circuit);
        new ValidateStreamKinds(compiler).apply(rewritten);
        DBSPAggregateKernelOperator aggregate = single(circuit, DBSPAggregateKernelOperator.class);
        DBSPAggregateKernelOperator newAggregate = single(rewritten, DBSPAggregateKernelOperator.class);
        Assert.assertNotNull(aggregate.aggregateList);
        Assert.assertNotSame(aggregate.aggregateList, newAggregate.aggregateList);
        DBSPLinearAggregateKernelOperator linear = single(circuit, DBSPLinearAggregateKernelOperator.class);
        DBSPLinearAggregateKernelOperator newLinear = single(rewritten, DBSPLinearAggregateKernelOperator.class);
        Assert.assertNotSame(linear.function, newLinear.function);
        Assert.assertNotSame(linear.postProcess, newLinear.postProcess);
        DBSPReorderOperator reorder = single(circuit, DBSPReorderOperator.class);
        DBSPReorderOperator newReorder = single(rewritten, DBSPReorderOperator.class);
        Assert.assertNotSame(reorder.getFunction(), newReorder.getFunction());
        DBSPTopKKernelOperator topK = single(circuit, DBSPTopKKernelOperator.class);
        DBSPTopKKernelOperator newTopK = single(rewritten, DBSPTopKKernelOperator.class);
        Assert.assertNotSame(topK.outputProducer, newTopK.outputProducer);
    }

    /** The atomic sum of an aggregate without GROUP BY becomes a Sum of its three inputs, an
     * accumulator, and a consolidation that reads the changes of the accumulator. */
    @Test
    public void atomicSumBecomesConsolidate() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(v INT);
                CREATE VIEW g AS SELECT MAX(v) FROM t;""");
        Assert.assertTrue(all(circuit, DBSPAtomicSumOperator.class).isEmpty());
        DBSPConsolidateOperator consolidate = single(circuit, DBSPConsolidateOperator.class);
        assertReads(consolidate.input(), DBSPAccumulatorOperator.class, 1);
        DBSPOperator sum = consolidate.input().node().inputs.get(0).node();
        Assert.assertTrue(sum.is(DBSPSumOperator.class));
        Assert.assertEquals(3, sum.inputs.size());
    }

    /** The accumulator of 'circuit' that reads 'stream'. */
    static DBSPAccumulatorOperator accumulatorOf(DBSPCircuit circuit, OutputPort stream) {
        return Linq.where(all(circuit, DBSPAccumulatorOperator.class),
                accumulator -> accumulator.inputs.get(0).equals(stream)).get(0);
    }

    /** An antijoin becomes the keys of its right input, the primitives of a distinct of these
     * keys and of a join of the left input with them, a Negate, and the atomic sum of the left
     * input and the Negate: a Sum, an accumulator and a consolidation.  The lowering replaces
     * the antijoin with a distinct, a join and an atomic sum, and its next application replaces
     * these.  A LEFT JOIN with a condition on both sides has an antijoin. */
    @Test
    public void antijoinBecomesDistinctAndJoin() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT);
                CREATE TABLE u(k INT, w INT);
                CREATE VIEW lf AS SELECT t.k, t.v, u.w FROM t LEFT JOIN u ON t.k = u.k AND t.v > u.w;""");
        DBSPCircuit unlowered = finalCircuit(compiler);
        Assert.assertEquals(1, all(unlowered, DBSPAntiJoinOperator.class).size());
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(unlowered);
        new TestSerialize(compiler).apply(circuit);
        Assert.assertTrue(all(circuit, DBSPAntiJoinOperator.class).isEmpty());
        Assert.assertTrue(all(circuit, DBSPDistinctOperator.class).isEmpty());
        DBSPDistinctKernelOperator distinct = single(circuit, DBSPDistinctKernelOperator.class);
        // The region of the distinct is inside the region of the antijoin
        List<String> regions = Linq.map(distinct.annotations.get(RegionAnnotation.class), RegionAnnotation::getTag);
        Assert.assertEquals(List.of("antijoin", "distinct"), regions);
        // The distinct reads the keys of the right input
        Assert.assertTrue(distinct.left().node().inputs.get(0).node().is(DBSPMapIndexOperator.class));
        DBSPNegateOperator negate = single(circuit, DBSPNegateOperator.class);
        DBSPOperator matched = negate.input().node();
        Assert.assertTrue(matched.is(DBSPSumOperator.class));
        List<DBSPJoinKernelOperator> kernels = Linq.map(
                matched.inputs, input -> input.node().to(DBSPJoinKernelOperator.class));
        // One kernel of the join reads the changes of the distinct
        OutputPort keys = accumulatorOf(circuit, distinct.outputPort()).getOutput(1);
        Assert.assertEquals(1, Linq.where(kernels, kernel -> kernel.inputs.contains(keys)).size());
        // The output is the left input minus the rows that the join produces
        DBSPSumOperator difference = Linq.where(all(circuit, DBSPSumOperator.class),
                sum -> sum.inputs.contains(negate.outputPort())).get(0);
        Assert.assertEquals(negate.outputPort(), difference.inputs.get(1));
        OutputPort left = accumulatorOf(circuit, difference.inputs.get(0)).getOutput(1);
        Assert.assertEquals(1, Linq.where(kernels, kernel -> kernel.inputs.contains(left)).size());
        // Readers see the difference only after the accumulator gathers all of it
        DBSPAccumulatorOperator gathered = accumulatorOf(circuit, difference.outputPort());
        Assert.assertEquals(gathered.getOutput(1), single(circuit, DBSPConsolidateOperator.class).input());
    }

    /** The subtraction of an OFFSET becomes a Negate of the right input and the atomic sum of
     * the left input and the Negate: a Sum, an accumulator and a consolidation. */
    @Test
    public void subtractionBecomesAtomicSum() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW o AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 5 OFFSET 2);""");
        DBSPCircuit unlowered = finalCircuit(compiler);
        DBSPSubtractOperator subtract = single(unlowered, DBSPSubtractOperator.class);
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(unlowered);
        new TestSerialize(compiler).apply(circuit);
        Assert.assertTrue(all(circuit, DBSPSubtractOperator.class).isEmpty());
        DBSPNegateOperator negate = single(circuit, DBSPNegateOperator.class);
        DBSPSumOperator sum = Linq.where(all(circuit, DBSPSumOperator.class),
                s -> s.inputs.contains(negate.outputPort())).get(0);
        Assert.assertEquals(negate.outputPort(), sum.inputs.get(1));
        DBSPConsolidateOperator consolidate = single(circuit, DBSPConsolidateOperator.class);
        Assert.assertEquals(accumulatorOf(circuit, sum.outputPort()).getOutput(1), consolidate.input());
        // The output of the subtraction keeps the id of the subtraction
        Assert.assertEquals(hash(subtract), hash(consolidate));
    }

    /** A top-k becomes a Reorder of its input by the comparator of the top-k, an accumulator and
     * the two halves of the integral of the Reorder, and a kernel that reads the changes of the
     * Reorder and its integral before the step.  The kernel carries the fields of the top-k. */
    @Test
    public void topKBecomesKernel() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW o AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 3);""");
        DBSPCircuit unlowered = finalCircuit(compiler);
        DBSPIndexedTopKOperator topK = single(unlowered, DBSPIndexedTopKOperator.class);
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(unlowered);
        new TestSerialize(compiler).apply(circuit);
        Assert.assertTrue(all(circuit, DBSPIndexedTopKOperator.class).isEmpty());
        DBSPReorderOperator reorder = single(circuit, DBSPReorderOperator.class);
        DBSPTopKKernelOperator kernel = single(circuit, DBSPTopKKernelOperator.class);
        DBSPAccumulatorOperator accumulator = accumulatorOf(circuit, reorder.outputPort());
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(accumulator.getOutput(0), integral.input());
        Assert.assertEquals(accumulator.getOutput(1), kernel.left());
        Assert.assertEquals(integral.output.outputPort(), kernel.right());
        // The output of the top-k keeps the id of the top-k
        Assert.assertEquals(hash(topK), hash(kernel));
        Assert.assertTrue(EquivalenceContext.equiv(topK.getFunction(), reorder.getFunction()));
        Assert.assertEquals(topK.numbering, kernel.numbering);
        Assert.assertTrue(EquivalenceContext.equiv(topK.limit, kernel.limit));
        Assert.assertTrue(EquivalenceContext.equiv(topK.outputProducer, kernel.outputProducer));
    }

    /** Two top-ks of one stream with one comparator and different limits share the Reorder, its
     * accumulator and its integral, and each has a kernel. */
    @Test
    public void topKsShareReorder() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT, v INT);
                CREATE VIEW o3 AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 3);
                CREATE VIEW o5 AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 5);""");
        DBSPReorderOperator reorder = single(circuit, DBSPReorderOperator.class);
        DBSPAccumulatorOperator accumulator = accumulatorOf(circuit, reorder.outputPort());
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        List<DBSPTopKKernelOperator> kernels = all(circuit, DBSPTopKKernelOperator.class);
        Assert.assertEquals(2, kernels.size());
        for (DBSPTopKKernelOperator kernel : kernels) {
            Assert.assertEquals(accumulator.getOutput(1), kernel.left());
            Assert.assertEquals(integral.output.outputPort(), kernel.right());
        }
    }

    /** The output type of a Reorder has the order columns first, and the accumulator and the
     * integral after it have the same type.  The JSON for the Gen-2 engine also writes the input
     * column of each output column and the direction and place of NULL of each order column,
     * and no field of the top-k. */
    @Test
    public void reorderCollatesItsOutput() throws JsonProcessingException {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v VARCHAR, w DOUBLE);
                CREATE VIEW o AS SELECT * FROM (SELECT k, v, w FROM t ORDER BY v DESC, w ASC NULLS FIRST LIMIT 3);""");
        DBSPCircuit circuit = lowered(compiler);
        DBSPReorderOperator reorderOperator = single(circuit, DBSPReorderOperator.class);
        DBSPTypeTupleBase input = reorderOperator.input().getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        DBSPTypeTupleBase output = reorderOperator.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        Assert.assertTrue(output.sameType(input.project(List.of(1, 2, 0))));
        DBSPAccumulatorOperator accumulator = accumulatorOf(circuit, reorderOperator.outputPort());
        DBSPIntegralInputOperator integral = single(circuit, DBSPIntegralInputOperator.class);
        Assert.assertTrue(accumulator.outputType(0).sameType(reorderOperator.outputType()));
        Assert.assertTrue(integral.output.outputType().sameType(reorderOperator.outputType()));
        JsonNode json = gen2Json(compiler, circuit);
        List<JsonNode> reorders = new ArrayList<>();
        for (JsonNode operator: json.get("allOperators"))
            if (operator.get("class").asText().equals(DBSPReorderOperator.class.getSimpleName()))
                reorders.add(operator);
        Assert.assertEquals(1, reorders.size());
        JsonNode reorder = reorders.get(0);
        Assert.assertEquals("[1,2,0]", reorder.get("columns").toString());
        Assert.assertEquals("[{\"descending\":true,\"nullsFirst\":false},{\"descending\":false,\"nullsFirst\":true}]",
                reorder.get("order").toString());
        Assert.assertEquals(3, reorder.get("outputType").get("elementType").get("tupFields").size());
        for (String field : List.of("collates", "limit", "numbering", "outputProducer"))
            Assert.assertFalse(field, reorder.has(field));
    }

    /** A Reorder that makes a NOT NULL column nullable has the nullable column in its output
     * type, keeps it through a JSON round trip, and is not equivalent to a Reorder that keeps
     * the column NOT NULL. */
    @Test
    public void reorderMakesColumnsNullable() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(k INT, v INT NOT NULL);
                CREATE VIEW o AS SELECT * FROM (SELECT k, v FROM t ORDER BY v LIMIT 3);""");
        DBSPCircuit circuit = new CircuitCloneVisitor(compiler, false) {
            @Override
            public void postorder(DBSPReorderOperator operator) {
                super.postorder(operator);
                // A second Reorder of the same input, which nothing reads
                DBSPComparatorExpression comparator = operator.getFunction().to(DBSPComparatorExpression.class);
                OutputPort input = this.mapped(operator.input());
                this.addOperator(new DBSPReorderOperator(operator.getRelNode(), comparator, List.of(0), input));
            }
        }.apply(lowered(compiler));
        List<DBSPReorderOperator> reorders = all(circuit, DBSPReorderOperator.class);
        Assert.assertEquals(2, reorders.size());
        DBSPReorderOperator notNull = reorders.get(0).nullable.isEmpty() ? reorders.get(0) : reorders.get(1);
        DBSPReorderOperator nullable = reorders.get(0).nullable.isEmpty() ? reorders.get(1) : reorders.get(0);
        // v is value column 1 of the input and value column 0 of the output
        DBSPTypeTupleBase input = nullable.input().getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        DBSPTypeTupleBase output = nullable.getOutputIndexedZSetType().elementType.to(DBSPTypeTupleBase.class);
        Assert.assertFalse(input.getFieldType(1).mayBeNull);
        Assert.assertTrue(output.getFieldType(0).mayBeNull);
        Assert.assertFalse(nullable.equivalent(notNull));
        DBSPCircuit decoded = new TestSerialize(compiler).apply(circuit);
        List<List<Integer>> masks = Linq.map(all(decoded, DBSPReorderOperator.class), r -> r.nullable);
        Assert.assertTrue(masks.contains(List.of(0)));
        Assert.assertTrue(masks.contains(List.of()));
    }

    /** A left ASOF join becomes, for each input, a Reorder that puts the time first and its
     * collections, and a kernel that reads the changes of both inputs and both integrals before
     * the step.  A Reorder makes a NOT NULL time nullable. */
    @Test
    public void asofJoinBecomesKernel() {
        DBSPCompiler compiler = this.gen2Compiler("""
                CREATE TABLE t(id INT NOT NULL, x INT, ts TIMESTAMP NOT NULL);
                CREATE TABLE u(id INT NOT NULL, y INT, ts TIMESTAMP);
                CREATE VIEW v AS SELECT t.id, t.x, u.y FROM t
                    LEFT ASOF JOIN u MATCH_CONDITION (t.ts >= u.ts) ON t.id = u.id;""");
        DBSPCircuit unlowered = finalCircuit(compiler);
        Assert.assertTrue(all(unlowered, DBSPConcreteAsofJoinOperator.class).isEmpty());
        DBSPAsofJoinOperator join = single(unlowered, DBSPAsofJoinOperator.class);
        DBSPCircuit circuit = new Gen2Lowering(compiler).apply(unlowered);
        new TestSerialize(compiler).apply(circuit);
        Assert.assertTrue(all(circuit, DBSPAsofJoinOperator.class).isEmpty());
        Assert.assertEquals(2, all(circuit, DBSPReorderOperator.class).size());
        DBSPAsofJoinKernelOperator kernel = single(circuit, DBSPAsofJoinKernelOperator.class);
        int[] times = { join.leftTimestampIndex, join.rightTimestampIndex };
        // The left time is NOT NULL, the right time is nullable
        List<List<Integer>> nullable = List.of(List.of(0), List.of());
        for (int side = 0; side < 2; side++) {
            OutputPort changes = kernel.inputs.get(side);
            DBSPAccumulatorOperator accumulator = changes.node().to(DBSPAccumulatorOperator.class);
            Assert.assertEquals(accumulator.getOutput(1), changes);
            DBSPIntegralInputOperator integral = Linq.where(all(circuit, DBSPIntegralInputOperator.class),
                    i -> i.input().equals(accumulator.getOutput(0))).get(0);
            Assert.assertEquals(integral.output.outputPort(), kernel.inputs.get(side + 2));
            DBSPReorderOperator reorder = accumulator.inputs.get(0).node().to(DBSPReorderOperator.class);
            Assert.assertEquals(times[side], (int) reorder.columns().get(0));
            Assert.assertEquals(nullable.get(side), reorder.nullable);
        }
        // The output of the ASOF join keeps the id of the ASOF join
        Assert.assertEquals(hash(join), hash(kernel));
        Assert.assertTrue(kernel.leftTimestamp.getResultType().mayBeNull);
        // A transform that builds every expression again also builds the closures of the kernel
        InnerRewriteVisitor rebuild = new InnerRewriteVisitor(compiler, true) {};
        DBSPCircuit rewritten = rebuild.circuitRewriter(false).apply(circuit);
        DBSPAsofJoinKernelOperator newKernel = single(rewritten, DBSPAsofJoinKernelOperator.class);
        Assert.assertNotSame(kernel.leftTimestamp, newKernel.leftTimestamp);
        Assert.assertNotSame(kernel.rightTimestamp, newKernel.rightTimestamp);
        Assert.assertNotSame(kernel.comparator, newKernel.comparator);
    }

    /** An ASOF join whose inputs have LATENESS, and thus GC operators, compiles and is lowered. */
    @Test
    public void issue8459() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE l(id BIGINT NOT NULL, ts TIMESTAMP NOT NULL LATENESS INTERVAL 0 DAYS);
                CREATE TABLE r(id BIGINT NOT NULL, ts TIMESTAMP NOT NULL LATENESS INTERVAL 0 DAYS);
                CREATE VIEW v AS SELECT l.id, l.ts AS lts, r.ts AS rts
                FROM l LEFT ASOF JOIN r MATCH_CONDITION (r.ts <= l.ts) ON l.id = r.id;""");
        single(circuit, DBSPAsofJoinKernelOperator.class);
    }

    /** NOW() is a chain aggregate; a join reads its output. */
    static final String ISSUE_8088 = """
                CREATE TABLE t(k INT, d DATE);
                CREATE VIEW v AS SELECT k, d < CAST(NOW() AS DATE) AS expired FROM t;""";

    /** The chain aggregate and the join share the two halves of the integral of the output of
     * the chain aggregate: the kernel of the chain aggregate reads the output half, and a
     * kernel of the join reads the input half. */
    @Test
    public void issue8088() {
        DBSPCircuit circuit = this.gen2Circuit(ISSUE_8088);
        DBSPChainAggregateKernelOperator aggregate = single(circuit, DBSPChainAggregateKernelOperator.class);
        DBSPOperator before = aggregate.right().node();
        Assert.assertTrue(before.is(DBSPIntegralOutputOperator.class));
        // One integral of the output of the chain aggregate, and one of the table
        List<DBSPIntegralInputOperator> integrals = all(circuit, DBSPIntegralInputOperator.class);
        Assert.assertEquals(2, integrals.size());
        Assert.assertEquals(2, all(circuit, DBSPIntegralOutputOperator.class).size());
        List<DBSPIntegralInputOperator> shared = Linq.where(integrals, integral -> integral.output == before);
        Assert.assertEquals(1, shared.size());
        OutputPort after = shared.get(0).outputPort();
        List<DBSPJoinKernelOperator> kernels = all(circuit, DBSPJoinKernelOperator.class);
        Assert.assertEquals(2, kernels.size());
        Assert.assertEquals(1, Linq.where(kernels, kernel -> kernel.inputs.contains(after)).size());
    }

    /** The input half of an integral is not a node in the JSON for the Gen-2 engine.  The join
     * kernel that reads the input half reads output 1 of the node written for the two halves;
     * the kernel of the chain aggregate reads output 0 of the same node. */
    @Test
    public void gen2JsonJoinReadsIntegralAfterStep() throws JsonProcessingException {
        DBSPCompiler compiler = this.gen2Compiler(ISSUE_8088);
        JsonNode json = gen2Json(compiler, lowered(compiler));
        Map<Long, String> classes = new HashMap<>();
        for (JsonNode operator: json.get("allOperators"))
            classes.put(operator.get("id").asLong(), operator.get("class").asText());
        long integral = -1;
        for (JsonNode operator: json.get("allOperators")) {
            if (!operator.get("class").asText().equals(DBSPChainAggregateKernelOperator.class.getSimpleName()))
                continue;
            JsonNode previous = operator.get("inputs").get(1);
            integral = previous.get("operator").get("node").asLong();
            Assert.assertEquals(0, previous.get("outputNumber").asInt());
        }
        Assert.assertEquals(Gen2JsonVisitor.INTEGRAL, classes.get(integral));
        // The outputs of that node that the join kernels read
        List<Integer> outputsRead = new ArrayList<>();
        for (JsonNode operator: json.get("allOperators")) {
            if (!operator.get("class").asText().equals(DBSPJoinKernelOperator.class.getSimpleName()))
                continue;
            for (JsonNode input: operator.get("inputs")) {
                long node = input.get("operator").get("node").asLong();
                // Every edge reads a node of the JSON
                Assert.assertTrue(classes.containsKey(node));
                if (node == integral)
                    outputsRead.add(input.get("outputNumber").asInt());
            }
        }
        Assert.assertEquals(List.of(1), outputsRead);
    }

    static RegionAnnotation region(DBSPOperator operator) {
        List<RegionAnnotation> regions = operator.annotations.get(RegionAnnotation.class);
        Assert.assertEquals(1, regions.size());
        return regions.get(0);
    }

    /** The primitives that replace a join form a region tagged with the operation of the join.
     * An accumulator or a half of an integral that CSE shares keeps the region of one of the joins. */
    @Test
    public void joinPrimitivesFormRegions() {
        DBSPCircuit circuit = this.gen2Circuit(JOINS);
        List<DBSPSumOperator> sums = all(circuit, DBSPSumOperator.class);
        Assert.assertEquals(2, sums.size());
        Set<RegionAnnotation> regions = new HashSet<>();
        for (DBSPSumOperator sum : sums) {
            RegionAnnotation region = region(sum);
            Assert.assertTrue(region.getTag().startsWith("join"));
            Assert.assertTrue(regions.add(region));
            for (OutputPort input : sum.inputs)
                Assert.assertEquals(region, region(input.node()));
        }
        for (DBSPOperator operator : circuit.allOperators)
            if (operator.is(DBSPAccumulatorOperator.class) || operator.is(DBSPIntegralInputOperator.class)
                    || operator.is(DBSPIntegralOutputOperator.class))
                Assert.assertTrue(regions.contains(region(operator)));
    }

    /** The persistent ids of all operators of {@code circuit}, the nested ones included. */
    static Set<String> persistentIds(DBSPCircuit circuit) {
        Set<String> result = new HashSet<>();
        for (DBSPOperator operator : circuit.allOperators) {
            result.add(hash(operator));
            if (operator.is(DBSPNestedOperator.class))
                for (DBSPOperator inner : operator.to(DBSPNestedOperator.class).getAllOperators())
                    result.add(hash(inner));
        }
        return result;
    }

    /** The lowering keeps every persistent id of the circuit: as in dbsp, the sum of a join or
     * of an antijoin, the kernels of a chain aggregate, of a distinct, of an aggregate and of a
     * linear aggregate, and the consolidation of an atomic sum, have the id of the operator that
     * they replace. */
    @Test
    public void loweringKeepsPersistentIds() {
        DBSPCompiler compiler = this.gen2Compiler(JOINS + """
                CREATE TABLE t(k INT, v INT) WITH ('append_only' = 'true');
                CREATE VIEW mn AS SELECT k, MIN(v) FROM t GROUP BY k;
                CREATE VIEW d AS SELECT DISTINCT v FROM t;
                CREATE TABLE u(k INT, v INT);
                CREATE VIEW mx AS SELECT k, MAX(v) FROM u GROUP BY k;
                CREATE VIEW sm AS SELECT k, SUM(v) FROM u GROUP BY k;
                CREATE VIEW g AS SELECT MAX(v) FROM u;
                CREATE VIEW o AS SELECT * FROM (SELECT k, v FROM u ORDER BY v LIMIT 5 OFFSET 2);
                CREATE VIEW tk AS SELECT * FROM (SELECT k, v FROM u ORDER BY v DESC LIMIT 2);
                CREATE VIEW lf AS SELECT t.k, t.v, u.v AS w FROM t LEFT JOIN u ON t.k = u.k AND t.v > u.v;
                CREATE VIEW aj AS SELECT t.k, u.v FROM t LEFT ASOF JOIN u MATCH_CONDITION (t.v >= u.v) ON t.k = u.k;""");
        DBSPCircuit circuit = finalCircuit(compiler);
        Set<String> beforeLowering = persistentIds(circuit);
        Set<String> afterLowering = persistentIds(new Gen2Lowering(compiler).apply(circuit));
        Assert.assertFalse(beforeLowering.isEmpty());
        Assert.assertTrue(afterLowering.containsAll(beforeLowering));
    }

    /** The lowering copies the operator that garbage-collects the input of the aggregate of a
     * SESSION, and the copy keeps the persistent id that the lowering checks. */
    @Test
    public void loweringKeepsPersistentIdsOfTraceRetention() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(ts TIMESTAMP NOT NULL LATENESS INTERVAL 1 HOUR, k INT);
                CREATE VIEW v AS SELECT * FROM
                TABLE(SESSION(TABLE t, DESCRIPTOR(ts), DESCRIPTOR(k), INTERVAL 10 MINUTES));""");
        Assert.assertFalse(all(circuit, DBSPIntegrateTraceRetainNValuesOperator.class).isEmpty());
    }

    /** The name of the stream that 'operator', an operator of the circuit IR, computes. */
    static String streamName(JsonNode operator) {
        for (JsonNode annotation : operator.get("annotations"))
            if (annotation.get("class").asText().equals(CompactName.class.getSimpleName()))
                return annotation.get("name").asText();
        throw new AssertionError("No compact name: " + operator);
    }

    /** Under {@code --gen2} the compiler writes the dataflow of the lowered circuit: the engine
     * finds the source positions of a stream in the dataflow by the stream's name. */
    @Test
    public void gen2DataflowDescribesLoweredCircuit() throws IOException, SQLException {
        File script = createInputScript(JOINS + """
                CREATE VIEW s AS SELECT k, SUM(x) FROM a GROUP BY k;""");
        File ir = File.createTempFile("circuit", ".json", new File("."));
        ir.deleteOnExit();
        File dataflow = File.createTempFile("dataflow", ".json", new File("."));
        dataflow.deleteOnExit();
        CompilerMessages messages = CompilerMain.execute(
                "-i", "--gen2", "--dataflow", dataflow.getPath(), "-o", ir.getPath(), script.getPath());
        Assert.assertEquals(0, messages.exitCode);
        JsonNode mir = Utilities.deterministicObjectMapper().readTree(dataflow).get("mir");
        JsonNode operators = Utilities.deterministicObjectMapper().readTree(ir).get("allOperators");
        Set<String> classes = new HashSet<>();
        for (JsonNode operator : operators) {
            classes.add(operator.get("class").asText());
            String name = streamName(operator);
            Assert.assertTrue(name + " is not in the dataflow", mir.has(name));
        }
        Assert.assertTrue(classes.contains(Gen2JsonVisitor.INTEGRAL));
        // The kernel of the linear aggregate has two outputs
        Assert.assertTrue(classes.contains(DBSPLinearAggregateKernelOperator.class.getSimpleName()));
    }

    static Set<String> integralIds(DBSPCircuit circuit) {
        return new HashSet<>(Linq.map(all(circuit, DBSPIntegralInputOperator.class), PrimitivesTests::hash));
    }

    /** As in dbsp, the id of the integral of a stream does not depend on the joins that read
     * the stream: removing view ab keeps the ids of the integrals of view ac. */
    @Test
    public void sharedIntegralIdStableWhenViewRemoved() {
        String tables = """
                CREATE TABLE a(k INT, x INT);
                CREATE TABLE b(k INT, y INT);
                CREATE TABLE c(k INT, z INT);""";
        String ab = "CREATE VIEW ab AS SELECT a.k, x, y FROM a JOIN b ON a.k = b.k;";
        String ac = "CREATE VIEW ac AS SELECT a.k, x, z FROM a JOIN c ON a.k = c.k;";
        Set<String> both = integralIds(this.gen2Circuit(tables + ab + ac));
        Set<String> acOnly = integralIds(this.gen2Circuit(tables + ac));
        Assert.assertEquals(2, acOnly.size());
        Assert.assertTrue(both.containsAll(acOnly));
    }

    /** The join and the distinct of a recursive view become primitives inside the nested
     * circuit: each of the three inputs has an accumulator and the two halves of an integral. */
    @Test
    public void lowerInRecursiveCircuit() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE edges(src INT, dst INT);
                DECLARE RECURSIVE VIEW reach(src INT, dst INT);
                CREATE VIEW reach AS SELECT * FROM edges UNION
                SELECT reach.src, edges.dst FROM reach JOIN edges ON reach.dst = edges.src;""");
        List<DBSPNestedOperator> nested = all(circuit, DBSPNestedOperator.class);
        Assert.assertEquals(1, nested.size());
        List<DBSPOperator> inside = Linq.list(nested.get(0).getAllOperators());
        Assert.assertTrue(Linq.where(inside, o -> o.is(DBSPJoinBaseOperator.class)).isEmpty());
        Assert.assertTrue(Linq.where(inside, o -> o.is(DBSPDistinctOperator.class)).isEmpty());
        Assert.assertEquals(2, Linq.where(inside, o -> o.is(DBSPJoinKernelOperator.class)).size());
        Assert.assertEquals(1, Linq.where(inside, o -> o.is(DBSPDistinctKernelOperator.class)).size());
        Assert.assertEquals(3, Linq.where(inside, o -> o.is(DBSPAccumulatorOperator.class)).size());
        Assert.assertEquals(3, Linq.where(inside, o -> o.is(DBSPIntegralInputOperator.class)).size());
        Assert.assertEquals(3, Linq.where(inside, o -> o.is(DBSPIntegralOutputOperator.class)).size());
    }

    /** Dead-code elimination keeps the input half of the output integral of a chain aggregate,
     * which has no consumers, and the accumulator that feeds it. */
    @Test
    public void deadCodeKeepsInputHalves() {
        DBSPCircuit circuit = this.gen2Circuit("""
                CREATE TABLE t(k INT, v INT) WITH ('append_only' = 'true');
                CREATE VIEW mn AS SELECT k, MIN(v) FROM t GROUP BY k;""");
        DBSPCircuit result = new DeadCode(new DBSPCompiler(this.testOptions()), false).apply(circuit);
        Assert.assertEquals(1, all(result, DBSPIntegralInputOperator.class).size());
        Assert.assertEquals(2, all(result, DBSPAccumulatorOperator.class).size());
    }
}
